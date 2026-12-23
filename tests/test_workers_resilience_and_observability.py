import asyncio
import json
import logging
import types
import uuid

import httpx
from sqlalchemy.exc import IntegrityError
from tenacity import wait_none

import main
from core.observability import build_kafka_headers, log_event
from schemas.events import EventEnvelope, RCARequestedPayload
from schemas.telemetry import TelemetryEvent
from workers import ai_worker, incident_worker, notification_adapter


class _FakeProducer:
    def __init__(self):
        self.sent: list[tuple[str, bytes, object]] = []

    async def send_and_wait(self, topic: str, value: bytes, headers=None):
        self.sent.append((topic, value, headers))


class _FakeConsumer:
    def __init__(self):
        self.commits = 0

    async def commit(self):
        self.commits += 1


def _sample_ai_task_bytes() -> bytes:
    env = EventEnvelope[RCARequestedPayload](
        event_type="RCARequested",
        tenant_id=uuid.uuid4(),
        correlation_id="corr-ai-dlq",
        payload=RCARequestedPayload(incident_id=uuid.uuid4(), job_id="job-1"),
    )
    return env.model_dump_json().encode("utf-8")


def test_ai_worker_poison_pill_routes_to_dlq_and_commits():
    producer = _FakeProducer()
    consumer = _FakeConsumer()
    raw = b"{corrupt-json"

    outcome = asyncio.run(
        ai_worker.handle_ai_message(
            raw, build_kafka_headers(raw), producer, consumer, offset=1
        )
    )
    assert outcome == "dlq_poison"
    assert len(producer.sent) == 1
    assert producer.sent[0][:2] == ("ai_analysis_dlq", raw)
    assert consumer.commits == 1


def test_ai_worker_rejects_unsigned_kafka_message(monkeypatch):
    called = False

    async def _should_not_run(*_args, **_kwargs):
        nonlocal called
        called = True

    monkeypatch.setattr(ai_worker, "process_ai_analysis", _should_not_run)
    producer = _FakeProducer()
    consumer = _FakeConsumer()
    raw = _sample_ai_task_bytes()

    outcome = asyncio.run(
        ai_worker.handle_ai_message(raw, None, producer, consumer, offset=99)
    )
    assert outcome == "dlq_invalid_sig"
    assert called is False
    assert producer.sent[0][:2] == ("ai_analysis_dlq", raw)
    assert consumer.commits == 1


def test_ai_worker_retries_transient_error_then_succeeds(monkeypatch):
    monkeypatch.setattr(ai_worker.process_ai_analysis_with_retry.retry, "wait", wait_none())
    attempts = 0

    async def _flaky(*_args, **_kwargs):
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise TimeoutError("gemini timeout")

    monkeypatch.setattr(ai_worker, "process_ai_analysis", _flaky)
    producer = _FakeProducer()
    consumer = _FakeConsumer()
    raw = _sample_ai_task_bytes()

    outcome = asyncio.run(
        ai_worker.handle_ai_message(
            raw, build_kafka_headers(raw), producer, consumer, offset=2
        )
    )
    assert outcome == "completed"
    assert attempts == 3
    assert producer.sent == []
    assert consumer.commits == 1


def test_ai_worker_exhausted_retries_routes_to_dlq_and_commits(monkeypatch):
    monkeypatch.setattr(ai_worker.process_ai_analysis_with_retry.retry, "wait", wait_none())
    attempts = 0

    async def _always_fail(*_args, **_kwargs):
        nonlocal attempts
        attempts += 1
        raise TimeoutError("llm timeout")

    monkeypatch.setattr(ai_worker, "process_ai_analysis", _always_fail)
    producer = _FakeProducer()
    consumer = _FakeConsumer()
    raw = _sample_ai_task_bytes()

    outcome = asyncio.run(
        ai_worker.handle_ai_message(
            raw, build_kafka_headers(raw), producer, consumer, offset=3
        )
    )
    assert outcome == "dlq_failed"
    assert attempts == 3
    assert len(producer.sent) == 1
    assert producer.sent[0][:2] == ("ai_analysis_dlq", raw)
    assert consumer.commits == 1


def test_ai_worker_permanent_error_skips_retry_and_routes_to_dlq(monkeypatch):
    monkeypatch.setattr(ai_worker.process_ai_analysis_with_retry.retry, "wait", wait_none())
    attempts = 0

    async def _permanent_refusal(*_args, **_kwargs):
        nonlocal attempts
        attempts += 1
        raise ai_worker.PermanentAIError("refused")

    monkeypatch.setattr(ai_worker, "process_ai_analysis", _permanent_refusal)
    producer = _FakeProducer()
    consumer = _FakeConsumer()
    raw = _sample_ai_task_bytes()

    outcome = asyncio.run(
        ai_worker.handle_ai_message(
            raw, build_kafka_headers(raw), producer, consumer, offset=4
        )
    )
    assert outcome == "dlq_failed"
    assert attempts == 1
    assert producer.sent[0][:2] == ("ai_analysis_dlq", raw)
    assert consumer.commits == 1


def test_incident_worker_poison_pill_and_dlq_on_db_failure(monkeypatch):
    monkeypatch.setattr(
        incident_worker.process_event_with_retry.retry, "wait", wait_none()
    )
    producer = _FakeProducer()
    consumer = _FakeConsumer()

    # 0. İmzasız/sahte Kafka mesajı -> telemetry_dlq + commit (DB/parser'a değmeden)
    forged_raw = b'{"fake":"event"}'
    assert (
        asyncio.run(
            incident_worker.handle_telemetry_message(
                forged_raw, None, producer, consumer, offset=9
            )
        )
        == "dlq_invalid_sig"
    )
    assert producer.sent[-1][:2] == ("telemetry_dlq", forged_raw)
    assert consumer.commits == 1

    # 1. Poison pill -> telemetry_dlq + commit
    bad_raw = b'{"tenant_id":"not-a-uuid"}'
    assert (
        asyncio.run(
            incident_worker.handle_telemetry_message(
                bad_raw, build_kafka_headers(bad_raw), producer, consumer, offset=10
            )
        )
        == "dlq_poison"
    )
    assert producer.sent[-1][:2] == ("telemetry_dlq", bad_raw)
    assert consumer.commits == 2

    # 2. Persistent transient DB failure -> 3 retries -> telemetry_dlq + commit
    attempts = 0

    async def _db_down(_event):
        nonlocal attempts
        attempts += 1
        raise ConnectionError("postgres unreachable")

    monkeypatch.setattr(incident_worker, "process_event", _db_down)
    valid_raw = (
        TelemetryEvent(
            tenant_id=uuid.uuid4(),
            service_id=uuid.uuid4(),
            type="ERROR",
            fingerprint="db_down",
            payload={"err": "conn refused"},
        )
        .model_dump_json()
        .encode("utf-8")
    )
    assert (
        asyncio.run(
            incident_worker.handle_telemetry_message(
                valid_raw, build_kafka_headers(valid_raw), producer, consumer, offset=11
            )
        )
        == "dlq_failed"
    )
    assert attempts == 3
    assert producer.sent[-1][:2] == ("telemetry_dlq", valid_raw)
    assert consumer.commits == 3

    # 3. Permanent DB DataError -> NO retry (1 attempt) -> telemetry_dlq + commit
    perm_attempts = 0

    async def _perm_err(_event):
        nonlocal perm_attempts
        perm_attempts += 1
        raise ValueError("permanent data error")

    monkeypatch.setattr(incident_worker, "process_event", _perm_err)
    assert (
        asyncio.run(
            incident_worker.handle_telemetry_message(
                valid_raw, build_kafka_headers(valid_raw), producer, consumer, offset=12
            )
        )
        == "dlq_failed"
    )
    assert perm_attempts == 1
    assert consumer.commits == 4


def test_incident_worker_recovers_from_concurrent_duplicate_integrity_error(monkeypatch):
    tenant_id = uuid.uuid4()
    winning_incident = types.SimpleNamespace(id=uuid.uuid4(), org_id=tenant_id)
    added_objects = []
    select_calls = 0

    class _NoopCtx:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

    class _Result:
        def __init__(self, item):
            self._item = item

        def scalars(self):
            return self

        def first(self):
            return self._item

    class _RaceSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return False

        def begin(self):
            return _NoopCtx()

        def begin_nested(self):
            return _NoopCtx()

        async def execute(self, _stmt):
            nonlocal select_calls
            select_calls += 1
            # İlk SELECT boş döner (yarış anı), IntegrityError sonrası 2. SELECT kazanan incident'ı bulur
            return _Result(None if select_calls == 1 else winning_incident)

        def add(self, obj):
            added_objects.append(obj)

        async def flush(self):
            raise IntegrityError("INSERT", {}, Exception("uq_incidents_open_tenant_fingerprint"))

        async def scalar(self, _stmt):
            return 1

    monkeypatch.setattr(incident_worker, "AsyncSessionLocal", lambda: _RaceSession())

    ev = TelemetryEvent(
        tenant_id=tenant_id,
        service_id=uuid.uuid4(),
        type="ERROR",
        fingerprint="checkout_500",
        payload={"msg": "pool timeout"},
    )
    asyncio.run(incident_worker.process_event(ev))

    assert select_calls == 2
    evidences = [obj for obj in added_objects if getattr(obj, "incident_id", None) == winning_incident.id]
    assert len(evidences) == 1
    assert evidences[0].org_id == tenant_id


def test_notification_adapter_sends_webhook_secret_header_when_configured(monkeypatch):
    captured_headers = {}

    def handler(request: httpx.Request) -> httpx.Response:
        captured_headers.update(dict(request.headers))
        return httpx.Response(200)

    monkeypatch.setattr(
        notification_adapter, "N8N_WEBHOOK_URL", "https://n8n.test/webhook/alert"
    )
    monkeypatch.setattr(notification_adapter, "N8N_WEBHOOK_SECRET", "top-secret-header")
    monkeypatch.setattr(notification_adapter.send_to_n8n.retry, "wait", wait_none())

    from schemas.ai import RootCauseAnalysis
    from schemas.events import AnalysisCompletedPayload

    payload = AnalysisCompletedPayload(
        incident_id=uuid.uuid4(),
        job_id="j1",
        severity="SEV-1",
        rca_result=RootCauseAnalysis(
            kök_neden="x", çözüm_adımları=["y"], güven_skoru=0.9, referans_olay_idleri=[]
        ),
    )

    async def _run():
        transport = httpx.MockTransport(handler)
        async with httpx.AsyncClient(transport=transport) as client:
            await notification_adapter.send_to_n8n(
                payload, client, tenant_id=uuid.uuid4(), correlation_id="corr-1"
            )

    asyncio.run(_run())
    assert captured_headers.get("x-webhook-secret") == "top-secret-header"
    assert captured_headers.get("x-tenant-id")


def test_prometheus_metrics_endpoint_auth_and_normalization(monkeypatch):
    monkeypatch.setenv("METRICS_BEARER_TOKEN", "scrape-secret-token")

    async def _run():
        transport = httpx.ASGITransport(app=main.app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (await client.get("/health/live")).status_code == 200
            raw_uuid = str(uuid.uuid4())
            assert (await client.get(f"/incidents/{raw_uuid}")).status_code == 401
            # Custom HTTP method must collapse into OTHER
            await client.request("CUSTOMSCANMETHOD", "/health/live")
            # Unauthenticated /metrics rejected
            assert (await client.get("/metrics")).status_code == 401
            # Authenticated with scrape token succeeds
            metrics_resp = await client.get(
                "/metrics", headers={"Authorization": "Bearer scrape-secret-token"}
            )
            return raw_uuid, metrics_resp

    raw_uuid, metrics_resp = asyncio.run(_run())
    assert metrics_resp.status_code == 200
    assert "text/plain" in metrics_resp.headers["content-type"]
    body = metrics_resp.text
    assert 'opspilot_http_requests_total{method="GET",path="/health/live",status="200"}' in body
    assert 'path="/incidents/{incident_id}"' in body
    assert raw_uuid not in body
    assert "CUSTOMSCANMETHOD" not in body
    assert 'method="OTHER"' in body
    assert "opspilot_http_request_duration_seconds_bucket" in body


def test_structured_json_logger_outputs_single_line_json(caplog):
    logger = logging.getLogger("opspilot")
    caplog.set_level(logging.INFO, logger="opspilot")
    logger.propagate = True
    try:
        record = log_event(
            "opspilot-test",
            "unit_check",
            correlation_id="corr-99",
            tenant_id=uuid.uuid4(),
            duration_ms=12.5,
        )
    finally:
        logger.propagate = False

    assert record["service"] == "opspilot-test"
    assert record["correlation_id"] == "corr-99"
    parsed = json.loads(caplog.records[-1].message)
    assert parsed["event"] == "unit_check"
    assert parsed["duration_ms"] == 12.5
