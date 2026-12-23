import asyncio
import types
import uuid

from schemas.ai import RootCauseAnalysis
from schemas.events import AnalysisCompletedPayload, EventEnvelope, RCARequestedPayload
from schemas.incident import IncidentSeverity
from workers import ai_worker


class _FakeScalarResult:
    def __init__(self, items):
        self._items = items

    def scalars(self):
        return self

    def all(self):
        return self._items


class _FakeSession:
    def __init__(self, incident, evidences=None, similar=None, runbook_chunks=None):
        self._incident = incident
        self._evidences = evidences or []
        self._similar = similar or []
        self._runbook_chunks = runbook_chunks or []
        self._exec_calls = 0
        self.committed = False

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return False

    async def get(self, _model, _pk):
        return self._incident

    async def execute(self, _stmt):
        self._exec_calls += 1
        if self._exec_calls == 1:
            return _FakeScalarResult(self._evidences)
        if self._exec_calls == 2:
            return _FakeScalarResult(self._similar)
        return _FakeScalarResult(self._runbook_chunks)

    async def commit(self):
        self.committed = True


class _FakeProducer:
    def __init__(self):
        self.sent: list[tuple[str, bytes]] = []

    async def send_and_wait(self, topic: str, value: bytes, headers=None):
        self.sent.append((topic, value))


def test_ai_worker_model_default_and_timeout():
    assert ai_worker.GEMINI_MODEL != "gemini-3.6-flash"
    assert ai_worker.client.timeout == 30.0


def test_ai_worker_rejects_tenant_mismatch_without_calling_llm(monkeypatch):
    tenant_a = uuid.uuid4()
    tenant_b = uuid.uuid4()
    incident_id = uuid.uuid4()

    incident_of_a = types.SimpleNamespace(
        id=incident_id,
        org_id=tenant_a,
        severity=IncidentSeverity.SEV_1,
        ai_rca_summary=None,
        embedding=None,
    )
    session = _FakeSession(incident_of_a, evidences=[types.SimpleNamespace(content={"x": 1})])
    producer = _FakeProducer()

    llm_called = False

    async def _fail_if_called(*_args, **_kwargs):
        nonlocal llm_called
        llm_called = True
        raise AssertionError("LLM should never be called on cross-tenant mismatch")

    monkeypatch.setattr(ai_worker, "AsyncSessionLocal", lambda: session)
    monkeypatch.setattr(ai_worker, "generate_embedding", _fail_if_called)

    payload = RCARequestedPayload(incident_id=incident_id, job_id="job-leak")
    asyncio.run(ai_worker.process_ai_analysis(payload, tenant_b, producer))

    assert llm_called is False
    assert session.committed is False
    assert producer.sent == []


def test_ai_worker_skips_when_no_evidences(monkeypatch):
    tenant_id = uuid.uuid4()
    incident_id = uuid.uuid4()
    incident = types.SimpleNamespace(
        id=incident_id,
        org_id=tenant_id,
        severity=IncidentSeverity.SEV_2,
        ai_rca_summary=None,
        embedding=None,
    )
    session = _FakeSession(incident, evidences=[])
    producer = _FakeProducer()

    async def _fail_if_called(*_args, **_kwargs):
        raise AssertionError("Embedding should not run when evidences are empty")

    monkeypatch.setattr(ai_worker, "AsyncSessionLocal", lambda: session)
    monkeypatch.setattr(ai_worker, "generate_embedding", _fail_if_called)

    payload = RCARequestedPayload(incident_id=incident_id, job_id="job-empty")
    asyncio.run(ai_worker.process_ai_analysis(payload, tenant_id, producer))

    assert session.committed is False
    assert producer.sent == []


def test_ai_worker_happy_path_persists_rca_and_forwards_correlation_id(monkeypatch):
    tenant_id = uuid.uuid4()
    incident_id = uuid.uuid4()
    expected_corr = "corr-ai-happy"

    incident = types.SimpleNamespace(
        id=incident_id,
        org_id=tenant_id,
        severity=IncidentSeverity.SEV_1,
        ai_rca_summary=None,
        embedding=None,
    )
    evidence = types.SimpleNamespace(content={"error": "db connection pool exhausted"})
    fake_rca = RootCauseAnalysis(
        kök_neden="DB pool exhausted",
        çözüm_adımları=["Increase pool_size", "Audit slow queries"],
        güven_skoru=0.93,
        referans_olay_idleri=[],
    )

    session = _FakeSession(incident, evidences=[evidence], similar=[])
    producer = _FakeProducer()

    async def fake_embed(_text: str):
        return [0.25] * 768

    async def fake_parse(**kwargs):
        assert kwargs["model"] == ai_worker.GEMINI_MODEL
        msg = types.SimpleNamespace(parsed=fake_rca)
        return types.SimpleNamespace(choices=[types.SimpleNamespace(message=msg)])

    monkeypatch.setattr(ai_worker, "AsyncSessionLocal", lambda: session)
    monkeypatch.setattr(ai_worker, "generate_embedding", fake_embed)
    monkeypatch.setattr(ai_worker.client.beta.chat.completions, "parse", fake_parse)

    payload = RCARequestedPayload(incident_id=incident_id, job_id="job-1")
    asyncio.run(
        ai_worker.process_ai_analysis(
            payload, tenant_id, producer, correlation_id=expected_corr
        )
    )

    assert session.committed is True
    assert len(incident.embedding) == 768
    assert len(producer.sent) == 1
    topic, raw = producer.sent[0]
    assert topic == "ai_analysis_completed"
    envelope = EventEnvelope[AnalysisCompletedPayload].model_validate_json(raw)
    assert envelope.correlation_id == expected_corr
    assert envelope.tenant_id == tenant_id
    assert envelope.payload.severity == "SEV-1"
    assert envelope.payload.rca_result.güven_skoru == 0.93
