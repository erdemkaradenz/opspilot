"""
Faz 5 — Tekrarlanabilir Chaos & Güvenilirlik Testleri (5 Hata Senaryosu).

Tüm testler deterministiktir, harici ağ/bulut bağımlılığı olmadan CI'da <3 sn içinde koşar:
1. Duplicate event burst -> tek açık Incident + N Evidence (0 duplicate, 0 kayıp)
2. Redis outage -> HTTP 500 yok, in-memory fallback rate limiter + /health/ready degraded
3. n8n 429/500 & ağ kesintisi -> 5x retry + notification_dlq (0 mesaj kaybı)
4. LLM timeout -> 3x retry + ai_analysis_dlq, mevcut Incident erişilebilir kalır
5. Worker mid-flight crash/kill -> commit edilmez (at-least-once), yeniden başlayınca idempotent kurtarır
"""

import asyncio
import types
import uuid

import httpx
import pytest
from sqlalchemy.exc import IntegrityError
from tenacity import wait_none

import api.ingestion as ingestion_api
import main
from core.auth import create_access_token
from core.observability import build_kafka_headers
from db.session import get_db
from schemas.ai import RootCauseAnalysis
from schemas.events import AnalysisCompletedPayload, EventEnvelope, RCARequestedPayload
from schemas.telemetry import TelemetryEvent
from workers import ai_worker, incident_worker, notification_adapter


class _RecordingProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, bytes]] = []

    async def send_and_wait(self, topic: str, value: bytes, headers=None) -> None:
        self.sent.append((topic, value))


class _RecordingConsumer:
    def __init__(self) -> None:
        self.commits = 0

    async def commit(self) -> None:
        self.commits += 1


# =====================================================================
# SENARYO 1: Duplicate Event Burst (20 eşzamanlı yarışan telemetri olayı)
# =====================================================================
def test_chaos_1_duplicate_event_burst_creates_single_incident_with_all_evidences(
    monkeypatch,
):
    tenant_id = uuid.uuid4()
    service_id = uuid.uuid4()
    fingerprint = "db-pool-exhausted-burst"

    # Paylaşılan sahte DB: Postgres partial unique index (org_id, fingerprint, status='open') simülasyonu
    open_incidents: dict[tuple[uuid.UUID, str], object] = {}
    evidences: list[object] = []

    class _NoopTx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class _BurstSession:
        def __init__(self) -> None:
            self._pending_incident = None
            self._pending_evidence = None

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            if self._pending_evidence is not None:
                evidences.append(self._pending_evidence)
            return False

        def begin(self):
            return _NoopTx()

        def begin_nested(self):
            return _NoopTx()

        async def execute(self, _stmt):
            # İlk sorgu yarışı tetiklemek için event-loop'a yield eder
            await asyncio.sleep(0)
            existing = open_incidents.get((tenant_id, fingerprint))
            return types.SimpleNamespace(
                scalars=lambda: types.SimpleNamespace(first=lambda: existing)
            )

        def add(self, obj):
            if hasattr(obj, "fingerprint"):
                if getattr(obj, "id", None) is None:
                    obj.id = uuid.uuid4()
                self._pending_incident = obj
            elif hasattr(obj, "incident_id"):
                self._pending_evidence = obj

        async def flush(self):
            inc = self._pending_incident
            key = (inc.org_id, inc.fingerprint)
            if key in open_incidents:
                raise IntegrityError(
                    "INSERT", {}, Exception("uq_incidents_open_tenant_fingerprint")
                )
            open_incidents[key] = inc

        async def scalar(self, _stmt):
            return len(evidences)

    monkeypatch.setattr(incident_worker, "AsyncSessionLocal", lambda: _BurstSession())

    async def _run_burst():
        events = [
            TelemetryEvent(
                tenant_id=tenant_id,
                service_id=service_id,
                type="ERROR",
                fingerprint=fingerprint,
                payload={"seq": i, "err": "pool exhausted"},
            )
            for i in range(20)
        ]
        await asyncio.gather(*(incident_worker.process_event(ev) for ev in events))

    asyncio.run(_run_burst())

    assert len(open_incidents) == 1
    sole_incident = next(iter(open_incidents.values()))
    assert len(evidences) == 20
    assert all(ev.incident_id == sole_incident.id for ev in evidences)
    assert all(ev.org_id == tenant_id for ev in evidences)


# =====================================================================
# SENARYO 2: Redis Kesintisi -> Kontrollü Degrade + Fallback Rate Limiter
# =====================================================================
def test_chaos_2_redis_outage_degrades_gracefully_without_500(monkeypatch):
    org_id = uuid.uuid4()
    token = create_access_token(uuid.uuid4(), org_id, "Engineer", "ops@acme.io")
    headers = {"Authorization": f"Bearer {token}"}

    class _DeadRedis:
        async def eval(self, *_args, **_kwargs):
            raise ConnectionError("redis TCP reset")

        async def ping(self):
            raise ConnectionError("redis TCP reset")

    class _OkDB:
        async def execute(self, _stmt):
            return 1

    async def _db():
        yield _OkDB()

    producer = _RecordingProducer()
    main.app.state.redis = _DeadRedis()
    monkeypatch.setattr(ingestion_api, "kafka_producer", producer)

    body = {
        "tenant_id": str(org_id),
        "service_id": str(uuid.uuid4()),
        "type": "ERROR",
        "fingerprint": "redis-outage-check",
        "payload": {"k": "v"},
    }

    async def _run():
        main.app.dependency_overrides[get_db] = _db
        try:
            transport = httpx.ASGITransport(app=main.app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                ready = await client.get("/health/ready")
                statuses = [
                    (
                        await client.post(
                            "/telemetry/events", headers=headers, json=body
                        )
                    ).status_code
                    for _ in range(ingestion_api.RATE_LIMIT_MAX_REQUESTS + 1)
                ]
                return ready, statuses
        finally:
            main.app.dependency_overrides.pop(get_db, None)

    ready, statuses = asyncio.run(_run())

    # Redis çökmüş olsa bile API 500 vermez; /health/ready degraded raporlar
    assert ready.status_code == 200
    assert ready.json()["checks"]["redis"] == "degraded"
    assert ready.json()["checks"]["database"] == "ok"
    # In-memory yedek limiter devreye girer: ilk 5 istek 202, 6. istek 429
    assert statuses[:-1] == [202] * ingestion_api.RATE_LIMIT_MAX_REQUESTS
    assert statuses[-1] == 429
    assert len(producer.sent) == ingestion_api.RATE_LIMIT_MAX_REQUESTS


# =====================================================================
# SENARYO 3: n8n 429/500 & Bağlantı Kopması -> 5x Retry + notification_dlq
# =====================================================================
def test_chaos_3_n8n_outage_exhausts_retries_and_preserves_message_in_dlq(monkeypatch):
    monkeypatch.setattr(
        notification_adapter, "N8N_WEBHOOK_URL", "https://n8n.internal/webhook/incident-alert"
    )
    monkeypatch.setattr(notification_adapter, "N8N_WEBHOOK_SECRET", "chaos-secret")
    monkeypatch.setattr(notification_adapter.send_to_n8n.retry, "wait", wait_none())

    attempts = 0
    responses = iter([429, 502, 503, 500, 504])

    def _flailing_n8n(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(next(responses))

    envelope = EventEnvelope[AnalysisCompletedPayload](
        event_type="AnalysisCompleted",
        tenant_id=uuid.uuid4(),
        correlation_id="chaos-n8n-outage",
        payload=AnalysisCompletedPayload(
            incident_id=uuid.uuid4(),
            job_id="job-chaos-3",
            severity="SEV-1",
            rca_result=RootCauseAnalysis(
                kök_neden="Connection pool saturation",
                çözüm_adımları=["Scale pool"],
                güven_skoru=0.88,
                referans_olay_idleri=[],
            ),
        ),
    )
    raw = envelope.model_dump_json().encode("utf-8")
    producer = _RecordingProducer()
    consumer = _RecordingConsumer()

    async def _run():
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(_flailing_n8n)
        ) as client:
            return await notification_adapter.handle_notification_message(
                raw,
                client,
                producer,
                consumer,
                offset=42,
                headers=build_kafka_headers(raw),
            )

    outcome = asyncio.run(_run())
    assert outcome == "dlq_retry_exhausted"
    assert attempts == 5
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1


# =====================================================================
# SENARYO 4: LLM Timeout -> ai_analysis_dlq + Incident Erişilebilir Kalır
# =====================================================================
def test_chaos_4_llm_timeout_routes_to_dlq_while_incident_remains_accessible(monkeypatch):
    monkeypatch.setattr(
        ai_worker.process_ai_analysis_with_retry.retry, "wait", wait_none()
    )
    org_id = uuid.uuid4()
    incident_id = uuid.uuid4()
    llm_attempts = 0

    async def _llm_timeout(*_args, **_kwargs):
        nonlocal llm_attempts
        llm_attempts += 1
        raise TimeoutError("Gemini API read timeout")

    monkeypatch.setattr(ai_worker, "process_ai_analysis", _llm_timeout)

    raw = (
        EventEnvelope[RCARequestedPayload](
            event_type="RCARequested",
            tenant_id=org_id,
            correlation_id="chaos-llm-timeout",
            payload=RCARequestedPayload(incident_id=incident_id, job_id="job-chaos-4"),
        )
        .model_dump_json()
        .encode("utf-8")
    )
    producer = _RecordingProducer()
    consumer = _RecordingConsumer()

    outcome = asyncio.run(
        ai_worker.handle_ai_message(
            raw, build_kafka_headers(raw), producer, consumer, offset=100
        )
    )
    assert outcome == "dlq_failed"
    assert llm_attempts == 3
    assert producer.sent == [("ai_analysis_dlq", raw)]
    assert consumer.commits == 1

    # LLM çökmüş olsa bile mevcut incident API'den hatasız (200) okunabilmeli
    from datetime import datetime, timezone

    incident_row = types.SimpleNamespace(
        id=incident_id,
        org_id=org_id,
        service_id=None,
        fingerprint="checkout-timeout",
        severity="SEV-1",
        status="open",
        started_at=datetime.now(timezone.utc),
        resolved_at=None,
        ai_rca_summary=None,
    )

    class _IncidentReadDB:
        async def get(self, _model, pk):
            return incident_row if pk == incident_id else None

        async def execute(self, _stmt):
            return types.SimpleNamespace(
                scalars=lambda: types.SimpleNamespace(all=list)
            )

    async def _db():
        yield _IncidentReadDB()

    async def _fetch_incident():
        main.app.dependency_overrides[get_db] = _db
        try:
            token = create_access_token(uuid.uuid4(), org_id, "Viewer", "v@acme.io")
            transport = httpx.ASGITransport(app=main.app)
            async with httpx.AsyncClient(
                transport=transport, base_url="http://test"
            ) as client:
                return await client.get(
                    f"/incidents/{incident_id}",
                    headers={"Authorization": f"Bearer {token}"},
                )
        finally:
            main.app.dependency_overrides.pop(get_db, None)

    resp = asyncio.run(_fetch_incident())
    assert resp.status_code == 200
    assert resp.json()["id"] == str(incident_id)
    assert resp.json()["ai_rca_summary"] is None


# =====================================================================
# SENARYO 5: Worker Kill / Mid-Flight Crash -> At-Least-Once Kurtarma
# =====================================================================
def test_chaos_5_worker_mid_flight_kill_does_not_commit_and_recovers_on_restart(
    monkeypatch,
):
    monkeypatch.setattr(
        incident_worker.process_event_with_retry.retry, "wait", wait_none()
    )
    tenant_id = uuid.uuid4()
    raw = (
        TelemetryEvent(
            tenant_id=tenant_id,
            service_id=uuid.uuid4(),
            type="ERROR",
            fingerprint="worker-kill-recovery",
            payload={"attempt": 1},
        )
        .model_dump_json()
        .encode("utf-8")
    )
    headers = build_kafka_headers(raw)

    # 1. İlk worker işlemi yarıdayken SIGKILL/CancelledError ile ölür -> commit = 0, DLQ = 0
    async def _killed_mid_flight(_event):
        raise asyncio.CancelledError("simulated SIGKILL mid-transaction")

    monkeypatch.setattr(incident_worker, "process_event", _killed_mid_flight)
    producer_1 = _RecordingProducer()
    consumer_1 = _RecordingConsumer()

    with pytest.raises(asyncio.CancelledError):
        asyncio.run(
            incident_worker.handle_telemetry_message(
                raw, headers, producer_1, consumer_1, offset=55
            )
        )

    assert consumer_1.commits == 0
    assert producer_1.sent == []

    # 2. Yeni worker ayağa kalkar, commit edilmeyen aynı offset=55 mesajını tekrar işler ve commit eder
    processed: list[str] = []

    async def _recovered_process(event: TelemetryEvent):
        processed.append(event.fingerprint)

    monkeypatch.setattr(incident_worker, "process_event", _recovered_process)
    producer_2 = _RecordingProducer()
    consumer_2 = _RecordingConsumer()

    outcome = asyncio.run(
        incident_worker.handle_telemetry_message(
            raw, headers, producer_2, consumer_2, offset=55
        )
    )
    assert outcome == "processed"
    assert processed == ["worker-kill-recovery"]
    assert consumer_2.commits == 1
    assert producer_2.sent == []
