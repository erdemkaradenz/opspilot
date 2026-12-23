import asyncio
import uuid

import httpx
from tenacity import wait_none

from core.observability import build_kafka_headers
from schemas.ai import RootCauseAnalysis
from schemas.events import AnalysisCompletedPayload, EventEnvelope
from workers import notification_adapter


def _sample_envelope_bytes() -> bytes:
    env = EventEnvelope[AnalysisCompletedPayload](
        event_type="AnalysisCompleted",
        tenant_id=uuid.uuid4(),
        correlation_id="corr-notif-1",
        payload=AnalysisCompletedPayload(
            incident_id=uuid.uuid4(),
            job_id="job-99",
            severity="SEV-1",
            rca_result=RootCauseAnalysis(
                kök_neden="Redis timeout",
                çözüm_adımları=["Check network"],
                güven_skoru=0.91,
                referans_olay_idleri=[],
            ),
        ),
    )
    return env.model_dump_json().encode("utf-8")


class FakeProducer:
    def __init__(self):
        self.sent: list[tuple[str, bytes]] = []

    async def send_and_wait(self, topic: str, value: bytes):
        self.sent.append((topic, value))


class FakeConsumer:
    def __init__(self):
        self.commits = 0

    async def commit(self):
        self.commits += 1


def _run_adapter(
    monkeypatch,
    handler,
    raw_bytes: bytes,
    *,
    secret: str = "test-webhook-secret",
    signed: bool = True,
):
    monkeypatch.setattr(
        notification_adapter, "N8N_WEBHOOK_URL", "https://n8n.test/webhook/incident-alert"
    )
    monkeypatch.setattr(notification_adapter, "N8N_WEBHOOK_SECRET", secret)
    monkeypatch.setattr(notification_adapter.send_to_n8n.retry, "wait", wait_none())

    producer = FakeProducer()
    consumer = FakeConsumer()
    transport = httpx.MockTransport(handler)
    headers = build_kafka_headers(raw_bytes) if signed else None

    async def _exec():
        async with httpx.AsyncClient(transport=transport) as client:
            return await notification_adapter.handle_notification_message(
                raw_bytes, client, producer, consumer, offset=7, headers=headers
            )

    outcome = asyncio.run(_exec())
    return outcome, producer, consumer


def test_notification_delivered_on_200_commits_without_dlq(monkeypatch):
    calls = 0
    captured = {}

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        assert request.url == httpx.URL("https://n8n.test/webhook/incident-alert")
        captured["headers"] = dict(request.headers)
        captured["body"] = request.read().decode("utf-8")
        return httpx.Response(200, json={"ok": True})

    outcome, producer, consumer = _run_adapter(
        monkeypatch, handler, _sample_envelope_bytes()
    )
    assert outcome == "delivered"
    assert calls == 1
    assert captured["headers"].get("x-webhook-secret") == "test-webhook-secret"
    assert captured["headers"].get("x-tenant-id")
    assert '"tenant_id"' in captured["body"]
    assert producer.sent == []
    assert consumer.commits == 1


def test_notification_fails_closed_when_webhook_secret_missing(monkeypatch):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200)

    raw = _sample_envelope_bytes()
    outcome, producer, consumer = _run_adapter(monkeypatch, handler, raw, secret="")
    assert outcome == "dlq_permanent"
    assert calls == 0
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1


def test_notification_retries_transient_429_and_500_then_succeeds(monkeypatch):
    statuses = iter([429, 500, 200])
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(next(statuses))

    outcome, producer, consumer = _run_adapter(
        monkeypatch, handler, _sample_envelope_bytes()
    )
    assert outcome == "delivered"
    assert calls == 3
    assert producer.sent == []
    assert consumer.commits == 1


def test_notification_503_exhausts_5_retries_and_routes_to_dlq(monkeypatch):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503)

    raw = _sample_envelope_bytes()
    outcome, producer, consumer = _run_adapter(monkeypatch, handler, raw)
    assert outcome == "dlq_retry_exhausted"
    assert calls == 5
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1


def test_notification_network_error_retries_5_times_then_dlq(monkeypatch):
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("connection refused", request=request)

    raw = _sample_envelope_bytes()
    outcome, producer, consumer = _run_adapter(monkeypatch, handler, raw)
    assert outcome == "dlq_retry_exhausted"
    assert calls == 5
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1


def test_notification_permanent_400_skips_retry_and_routes_to_dlq(monkeypatch):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(400, text="bad payload")

    raw = _sample_envelope_bytes()
    outcome, producer, consumer = _run_adapter(monkeypatch, handler, raw)
    assert outcome == "dlq_permanent"
    assert calls == 1
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1


def test_notification_poison_pill_skips_http_and_routes_to_dlq(monkeypatch):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200)

    raw = b"{not-valid-json"
    outcome, producer, consumer = _run_adapter(monkeypatch, handler, raw)
    assert outcome == "dlq_poison"
    assert calls == 0
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1


def test_notification_rejects_forged_kafka_signature(monkeypatch):
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(200)

    raw = _sample_envelope_bytes()
    outcome, producer, consumer = _run_adapter(monkeypatch, handler, raw, signed=False)
    assert outcome == "dlq_invalid_sig"
    assert calls == 0
    assert producer.sent == [("notification_dlq", raw)]
    assert consumer.commits == 1
