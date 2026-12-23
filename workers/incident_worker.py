import asyncio
import os

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from dotenv import load_dotenv
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError, OperationalError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from tenacity import (
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from core.observability import (
    extract_trace_context,
    get_kafka_client_kwargs,
    get_kafka_message_secret,
    log_event,
    now_monotonic,
    verify_kafka_signature,
)
from core.tracing import setup_tracing
from models import Incident, IncidentEvidence
from schemas.incident import IncidentSeverity
from schemas.telemetry import TelemetryEvent

SERVICE_NAME = "opspilot-incident-worker"
tracer = setup_tracing(SERVICE_NAME)

load_dotenv()
KAFKA_BROKER = os.environ.get("KAFKA_BROKER_URL", "")
ASYNC_DB_URL = os.environ.get("DATABASE_URL", "").replace(
    "postgresql://", "postgresql+asyncpg://"
)

MAX_EVIDENCE_PER_INCIDENT = 500
_TRANSIENT_DB_ERRORS = (OperationalError, TimeoutError, ConnectionError, OSError)

engine = (
    create_async_engine(ASYNC_DB_URL, pool_size=5, max_overflow=10, pool_pre_ping=True)
    if ASYNC_DB_URL
    else None
)
AsyncSessionLocal = (
    async_sessionmaker(engine, expire_on_commit=False) if engine else None
)


async def process_event(event: TelemetryEvent):
    """
    Aynı kiracı + fingerprint için tek açık Incident garanti eder.
    Eşzamanlı worker yarışında SAVEPOINT + IntegrityError yakalayarak mevcut açık olaya bağlar.
    Incident başına MAX_EVIDENCE_PER_INCIDENT üst sınırını uygular.
    """
    async with AsyncSessionLocal() as session, session.begin():
        open_stmt = select(Incident).where(
            Incident.org_id == event.tenant_id,
            Incident.fingerprint == event.fingerprint,
            Incident.status == "open",
        )
        incident = (await session.execute(open_stmt)).scalars().first()
        is_existing = incident is not None

        if not incident:
            try:
                async with session.begin_nested():
                    incident = Incident(
                        org_id=event.tenant_id,
                        fingerprint=event.fingerprint,
                        severity=IncidentSeverity.SEV_2
                        if event.type == "ERROR"
                        else IncidentSeverity.SEV_3,
                    )
                    session.add(incident)
                    await session.flush()
            except IntegrityError:
                incident = (await session.execute(open_stmt)).scalars().first()
                if incident is None:
                    raise
                is_existing = True

        if is_existing:
            existing_count = await session.scalar(
                select(func.count())
                .select_from(IncidentEvidence)
                .where(IncidentEvidence.incident_id == incident.id)
            )
            if existing_count is not None and existing_count >= MAX_EVIDENCE_PER_INCIDENT:
                log_event(
                    SERVICE_NAME,
                    "incident_evidence_cap_reached",
                    level="WARNING",
                    tenant_id=event.tenant_id,
                    incident_id=incident.id,
                    cap=MAX_EVIDENCE_PER_INCIDENT,
                )
                return

        evidence = IncidentEvidence(
            incident_id=incident.id,
            org_id=incident.org_id,
            source_type=event.type or "TELEMETRY",
            content=event.payload,
        )
        session.add(evidence)


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=1, min=1, max=8),
    retry=retry_if_exception_type(_TRANSIENT_DB_ERRORS),
    reraise=True,
)
async def process_event_with_retry(event: TelemetryEvent):
    await process_event(event)


async def handle_telemetry_message(
    raw_value: bytes,
    headers: list[tuple[str, bytes]] | None,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    offset: int | None = None,
) -> str:
    """High-Water Mark korumalı telemetri işleyicisi: kalıcı hatalar retry'sız telemetry_dlq'ya gider."""
    context = extract_trace_context(headers)
    start = now_monotonic()

    with tracer.start_as_current_span("process_kafka_message", context=context):
        if not verify_kafka_signature(raw_value, headers):
            log_event(
                SERVICE_NAME,
                "telemetry_invalid_signature",
                level="ERROR",
                offset=offset,
            )
            await producer.send_and_wait("telemetry_dlq", value=raw_value)
            await consumer.commit()
            return "dlq_invalid_sig"

        try:
            event = TelemetryEvent.model_validate_json(raw_value)
        except ValidationError as ve:
            log_event(
                SERVICE_NAME,
                "telemetry_poison_pill",
                level="ERROR",
                offset=offset,
                error=str(ve),
            )
            await producer.send_and_wait("telemetry_dlq", value=raw_value)
            await consumer.commit()
            return "dlq_poison"

        try:
            await process_event_with_retry(event)
            await consumer.commit()
            log_event(
                SERVICE_NAME,
                "telemetry_processed",
                tenant_id=event.tenant_id,
                fingerprint=event.fingerprint,
                offset=offset,
                duration_ms=round((now_monotonic() - start) * 1000, 2),
            )
            return "processed"
        except Exception as e:  # noqa: BLE001
            log_event(
                SERVICE_NAME,
                "telemetry_routed_to_dlq",
                level="ERROR",
                tenant_id=event.tenant_id,
                fingerprint=event.fingerprint,
                offset=offset,
                error=str(e),
            )
            await producer.send_and_wait("telemetry_dlq", value=raw_value)
            await consumer.commit()
            return "dlq_failed"


async def consume_telemetry():
    get_kafka_message_secret()
    kafka_kwargs = get_kafka_client_kwargs()
    consumer = AIOKafkaConsumer(
        "telemetry_events",
        bootstrap_servers=KAFKA_BROKER,
        group_id="incident-engine-group",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        **kafka_kwargs,
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER, **kafka_kwargs)

    await consumer.start()
    await producer.start()
    log_event(SERVICE_NAME, "worker_started", topic="telemetry_events")

    try:
        async for msg in consumer:
            await handle_telemetry_message(
                msg.value, msg.headers, producer, consumer, offset=msg.offset
            )
    finally:
        await consumer.stop()
        await producer.stop()


if __name__ == "__main__":
    asyncio.run(consume_telemetry())
