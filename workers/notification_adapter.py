import asyncio
import os
import uuid

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from dotenv import load_dotenv
from pydantic import ValidationError
from tenacity import (
    RetryError,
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
from schemas.events import AnalysisCompletedPayload, EventEnvelope

load_dotenv()

SERVICE_NAME = "opspilot-notification-adapter"
tracer = setup_tracing(SERVICE_NAME)

KAFKA_BROKER = os.environ.get("KAFKA_BROKER_URL", "")
N8N_WEBHOOK_URL = os.environ.get("N8N_WEBHOOK_URL", "")
N8N_WEBHOOK_SECRET = os.environ.get("N8N_WEBHOOK_SECRET", "").strip()


class N8nTransientError(Exception):
    """Geçici n8n ağ hataları (500, 429 vb.) için özel hata sınıfı."""


class WebhookAuthConfigError(Exception):
    """N8N_WEBHOOK_SECRET eksikse fail-closed fırlatılan kalıcı yapılandırma hatası."""


@retry(
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=2, min=2, max=32),
    retry=retry_if_exception_type(N8nTransientError),
    reraise=True,
)
async def send_to_n8n(
    payload: AnalysisCompletedPayload,
    client: httpx.AsyncClient,
    *,
    tenant_id: uuid.UUID,
    correlation_id: str | None = None,
):
    """
    n8n'e HTTP POST isteği atar. Fail-closed: N8N_WEBHOOK_SECRET tanımlı değilse
    kimliksiz istek atmaz. Giden gövde ve header'da tenant_id taşır.
    """
    if not N8N_WEBHOOK_SECRET:
        raise WebhookAuthConfigError(
            "N8N_WEBHOOK_SECRET tanımlı değil; kimliksiz webhook gönderimi reddedildi."
        )

    headers = {
        "X-Webhook-Secret": N8N_WEBHOOK_SECRET,
        "X-Tenant-Id": str(tenant_id),
    }
    if correlation_id:
        headers["X-Correlation-Id"] = correlation_id

    body = {
        **payload.model_dump(mode="json"),
        "tenant_id": str(tenant_id),
        "correlation_id": correlation_id,
    }

    try:
        response = await client.post(
            N8N_WEBHOOK_URL,
            json=body,
            headers=headers,
            timeout=10.0,
        )

        if response.status_code in [429, 500, 502, 503, 504]:
            log_event(
                SERVICE_NAME,
                "n8n_transient_error",
                level="WARNING",
                tenant_id=tenant_id,
                incident_id=payload.incident_id,
                status_code=response.status_code,
            )
            raise N8nTransientError(f"HTTP {response.status_code}")

        response.raise_for_status()

    except httpx.RequestError as e:
        log_event(
            SERVICE_NAME,
            "n8n_request_error",
            level="WARNING",
            tenant_id=tenant_id,
            incident_id=payload.incident_id,
            error=str(e),
        )
        raise N8nTransientError(f"Request Error: {e}") from e


async def handle_notification_message(
    raw_value: bytes,
    http_client: httpx.AsyncClient,
    producer: AIOKafkaProducer,
    consumer: AIOKafkaConsumer,
    offset: int | None = None,
    headers: list[tuple[str, bytes]] | None = None,
) -> str:
    """Tek bir Kafka bildirim mesajını işler; kalıcı/tükenmiş hataları DLQ'ya atıp commit eder."""
    context = extract_trace_context(headers)
    start = now_monotonic()

    with tracer.start_as_current_span("deliver_notification", context=context):
        if not verify_kafka_signature(raw_value, headers):
            log_event(
                SERVICE_NAME,
                "notification_invalid_signature",
                level="ERROR",
                offset=offset,
            )
            await producer.send_and_wait("notification_dlq", raw_value)
            await consumer.commit()
            return "dlq_invalid_sig"

        try:
            envelope = EventEnvelope[AnalysisCompletedPayload].model_validate_json(
                raw_value
            )
        except ValidationError as ve:
            log_event(
                SERVICE_NAME,
                "notification_poison_pill",
                level="ERROR",
                offset=offset,
                error=str(ve),
            )
            await producer.send_and_wait("notification_dlq", raw_value)
            await consumer.commit()
            return "dlq_poison"

        try:
            await send_to_n8n(
                envelope.payload,
                http_client,
                tenant_id=envelope.tenant_id,
                correlation_id=envelope.correlation_id,
            )
            await consumer.commit()
            log_event(
                SERVICE_NAME,
                "notification_delivered",
                correlation_id=envelope.correlation_id,
                tenant_id=envelope.tenant_id,
                incident_id=envelope.payload.incident_id,
                offset=offset,
                duration_ms=round((now_monotonic() - start) * 1000, 2),
            )
            return "delivered"

        except (RetryError, N8nTransientError) as re:
            log_event(
                SERVICE_NAME,
                "notification_dlq_retry_exhausted",
                level="ERROR",
                correlation_id=envelope.correlation_id,
                tenant_id=envelope.tenant_id,
                incident_id=envelope.payload.incident_id,
                offset=offset,
                error=str(re),
            )
            await producer.send_and_wait("notification_dlq", raw_value)
            await consumer.commit()
            return "dlq_retry_exhausted"

        except Exception as e:  # noqa: BLE001
            log_event(
                SERVICE_NAME,
                "notification_dlq_permanent",
                level="ERROR",
                correlation_id=envelope.correlation_id,
                tenant_id=envelope.tenant_id,
                incident_id=envelope.payload.incident_id,
                offset=offset,
                error=str(e),
            )
            await producer.send_and_wait("notification_dlq", raw_value)
            await consumer.commit()
            return "dlq_permanent"


async def consume_notifications():
    """
    Kafka'dan ai_analysis_completed topic'ini dinler, mesajları n8n'e aktarır.
    Hatalı mesajlar notification_dlq'ya atılıp manuel commit edilir.
    """
    get_kafka_message_secret()
    kafka_kwargs = get_kafka_client_kwargs()
    consumer = AIOKafkaConsumer(
        "ai_analysis_completed",
        bootstrap_servers=KAFKA_BROKER,
        group_id="notification-adapter-group",
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        **kafka_kwargs,
    )
    producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER, **kafka_kwargs)

    await consumer.start()
    await producer.start()
    log_event(SERVICE_NAME, "worker_started", topic="ai_analysis_completed")

    async with httpx.AsyncClient() as http_client:
        try:
            async for msg in consumer:
                await handle_notification_message(
                    msg.value,
                    http_client,
                    producer,
                    consumer,
                    offset=msg.offset,
                    headers=msg.headers,
                )
        finally:
            await consumer.stop()
            await producer.stop()


if __name__ == "__main__":
    asyncio.run(consume_notifications())
