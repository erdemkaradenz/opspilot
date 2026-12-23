import uuid

import pytest
from pydantic import ValidationError

from schemas.ai import RootCauseAnalysis
from schemas.events import AnalysisCompletedPayload, EventEnvelope, RCARequestedPayload
from schemas.incident import (
    ALLOWED_STATUS_TRANSITIONS,
    EvidenceCreate,
    IncidentCreate,
    IncidentSeverity,
    IncidentStatus,
)
from schemas.telemetry import TelemetryEvent


def test_event_envelope_rca_requested_roundtrip():
    tenant_id = uuid.uuid4()
    incident_id = uuid.uuid4()
    env = EventEnvelope[RCARequestedPayload](
        event_type="RCARequested",
        tenant_id=tenant_id,
        correlation_id="corr-123",
        payload=RCARequestedPayload(
            incident_id=incident_id, job_id="job-1", force_reanalyze=True
        ),
    )

    raw = env.model_dump_json()
    restored = EventEnvelope[RCARequestedPayload].model_validate_json(raw)
    assert restored.tenant_id == tenant_id
    assert restored.correlation_id == "corr-123"
    assert restored.payload.incident_id == incident_id
    assert restored.payload.force_reanalyze is True
    assert restored.event_id is not None
    assert restored.occurred_at.tzinfo is not None


def test_event_envelope_analysis_completed_contract():
    rca = RootCauseAnalysis(
        kök_neden="PostgreSQL connection pool tükendi.",
        çözüm_adımları=["Pool boyutunu artır", "Uzun sorguları sonlandır"],
        güven_skoru=0.88,
        referans_olay_idleri=[str(uuid.uuid4())],
    )
    payload = AnalysisCompletedPayload(
        incident_id=uuid.uuid4(),
        job_id="job-42",
        severity="SEV-1",
        rca_result=rca,
    )
    env = EventEnvelope[AnalysisCompletedPayload](
        event_type="AnalysisCompleted",
        tenant_id=uuid.uuid4(),
        correlation_id="corr-xyz",
        payload=payload,
    )

    restored = EventEnvelope[AnalysisCompletedPayload].model_validate_json(
        env.model_dump_json()
    )
    assert restored.payload.severity == "SEV-1"
    assert restored.payload.rca_result.güven_skoru == 0.88


def test_event_envelope_rejects_missing_tenant_or_bad_uuid():
    with pytest.raises(ValidationError):
        EventEnvelope[RCARequestedPayload].model_validate_json(
            '{"event_type":"RCARequested","payload":{"incident_id":"not-a-uuid","job_id":"1"}}'
        )


def test_incident_create_with_nested_evidences_and_defaults():
    inc = IncidentCreate(
        fingerprint="db_pool_exhausted",
        evidences=[EvidenceCreate(source_type="LOG", content={"code": 500})],
    )
    assert inc.severity == IncidentSeverity.SEV_3
    assert len(inc.evidences) == 1

    with pytest.raises(ValidationError):
        IncidentCreate(fingerprint="", severity="INVALID")


def test_incident_status_transitions_cover_all_enum_states():
    for status in IncidentStatus:
        assert status.value in ALLOWED_STATUS_TRANSITIONS
    assert ALLOWED_STATUS_TRANSITIONS["closed"] == frozenset()


def test_telemetry_event_validation():
    ev = TelemetryEvent(
        tenant_id=uuid.uuid4(),
        service_id=uuid.uuid4(),
        type="ERROR",
        fingerprint="redis_timeout",
        payload={"latency_ms": 5020},
    )
    assert ev.type == "ERROR"

    with pytest.raises(ValidationError):
        TelemetryEvent(
            tenant_id="bad-uuid",
            service_id=uuid.uuid4(),
            type="ERROR",
            fingerprint="x",
            payload={},
        )
