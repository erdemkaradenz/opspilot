import asyncio
import types
import uuid
from datetime import datetime, timezone

import httpx
import pytest
from fastapi import HTTPException
from fastapi.security import HTTPAuthorizationCredentials
from opentelemetry import trace
from redis.exceptions import ConnectionError as RedisConnectionError
from sqlalchemy.exc import IntegrityError, SQLAlchemyError

import api.ingestion as ingestion_api
import main
from core.auth import (
    AuthUser,
    create_access_token,
    decode_access_token,
    get_current_user,
    hash_password,
    require_roles,
    verify_password,
)
from core.tracing import setup_tracing
from database import current_tenant_id
from db.session import get_db
from schemas.events import EventEnvelope, RCARequestedPayload
from schemas.incident import IncidentSeverity


def _auth_header(org_id: uuid.UUID, role: str = "Engineer") -> dict[str, str]:
    token = create_access_token(uuid.uuid4(), org_id, role, f"{role.lower()}@acme.io")
    return {"Authorization": f"Bearer {token}"}


def _http_request(method: str, path: str, *, db_override=None, **kwargs) -> httpx.Response:
    async def _run():
        if db_override is not None:
            main.app.dependency_overrides[get_db] = db_override
        try:
            transport = httpx.ASGITransport(app=main.app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                return await client.request(method, path, **kwargs)
        finally:
            main.app.dependency_overrides.pop(get_db, None)

    return asyncio.run(_run())


def test_password_hash_and_verify():
    pw = "dummy-unit-test-only"
    hashed = hash_password(pw)
    assert hashed.startswith("scrypt$")
    assert verify_password(pw, hashed) is True
    assert verify_password("wrong", hashed) is False
    assert verify_password(pw, None) is False


def test_jwt_create_decode_tamper_and_expiry():
    uid, oid = uuid.uuid4(), uuid.uuid4()
    token = create_access_token(uid, oid, "Engineer", "eng@acme.io", expires_in=60)
    assert decode_access_token(token) == AuthUser(uid, oid, "Engineer", "eng@acme.io")

    tampered = token[:-4] + ("AAAA" if token[-4:] != "AAAA" else "BBBB")
    with pytest.raises(HTTPException) as exc:
        decode_access_token(tampered)
    assert exc.value.status_code == 401

    expired = create_access_token(uid, oid, "Engineer", "eng@acme.io", expires_in=-5)
    with pytest.raises(HTTPException) as exc:
        decode_access_token(expired)
    assert exc.value.status_code == 401


def test_get_current_user_sets_and_resets_tenant_context():
    uid, oid = uuid.uuid4(), uuid.uuid4()
    creds = HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials=create_access_token(uid, oid, "Admin", "admin@acme.io"),
    )

    async def _run():
        assert current_tenant_id.get() is None
        gen = get_current_user(creds)
        user = await gen.__anext__()
        assert user.org_id == oid
        assert current_tenant_id.get() == oid
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()
        assert current_tenant_id.get() is None

    asyncio.run(_run())


def test_rbac_blocks_viewer_and_unauthenticated_http_requests():
    guard = require_roles("Owner", "Admin", "Engineer")
    viewer = AuthUser(uuid.uuid4(), uuid.uuid4(), "Viewer", "v@acme.io")
    with pytest.raises(HTTPException) as exc:
        asyncio.run(guard(viewer))
    assert exc.value.status_code == 403

    # HTTP level: missing token -> 401, Viewer on POST /incidents -> 403
    assert _http_request("GET", "/incidents").status_code == 401
    resp = _http_request(
        "POST",
        "/incidents",
        headers=_auth_header(uuid.uuid4(), role="Viewer"),
        json={"fingerprint": "viewer-attempt"},
    )
    assert resp.status_code == 403


def test_health_live_and_ready_db_down_503(monkeypatch):
    assert _http_request("GET", "/health/live").status_code == 200

    class BrokenDB:
        async def execute(self, _stmt):
            raise SQLAlchemyError("db offline")

    async def _broken_db():
        yield BrokenDB()

    main.app.state.redis = None
    monkeypatch.setattr(ingestion_api, "kafka_producer", None)
    resp = _http_request("GET", "/health/ready", db_override=_broken_db)
    assert resp.status_code == 503
    assert resp.json()["checks"]["database"] == "unavailable"


def test_telemetry_rate_limit_429_redis_fail_open_and_kafka_503(monkeypatch):
    org_id = uuid.uuid4()
    body = {
        "tenant_id": str(org_id),
        "service_id": str(uuid.uuid4()),
        "type": "ERROR",
        "fingerprint": "db_timeout",
        "payload": {"code": 500},
    }

    # 1. Cross-tenant spoofing -> 403
    main.app.state.redis = None
    monkeypatch.setattr(ingestion_api, "kafka_producer", object())
    spoof = _http_request(
        "POST", "/telemetry/events", headers=_auth_header(uuid.uuid4()), json=body
    )
    assert spoof.status_code == 403

    # 2. Redis broken (fail-open) + Kafka None -> 503
    class BrokenRedis:
        async def eval(self, *_args):
            raise RedisConnectionError("redis down")

    main.app.state.redis = BrokenRedis()
    monkeypatch.setattr(ingestion_api, "kafka_producer", None)
    down = _http_request(
        "POST", "/telemetry/events", headers=_auth_header(org_id), json=body
    )
    assert down.status_code == 503

    # 3. Atomic Redis Lua rate limiter blocks 6th request with 429
    class FakeRedis:
        def __init__(self):
            self.counts = {}

        async def eval(self, script, numkeys, key, ttl):
            assert numkeys == 1 and ttl == ingestion_api.RATE_LIMIT_WINDOW_SECONDS
            assert "EXPIRE" in script
            self.counts[key] = self.counts.get(key, 0) + 1
            return self.counts[key]

    class FakeProducer:
        def __init__(self):
            self.sent = []

        async def send_and_wait(self, topic, value=None, headers=None):
            self.sent.append((topic, value, headers))

    main.app.state.redis = FakeRedis()
    fake_prod = FakeProducer()
    monkeypatch.setattr(ingestion_api, "kafka_producer", fake_prod)

    headers = _auth_header(org_id)
    for _ in range(ingestion_api.RATE_LIMIT_MAX_REQUESTS):
        ok = _http_request("POST", "/telemetry/events", headers=headers, json=body)
        assert ok.status_code == 202

    blocked = _http_request("POST", "/telemetry/events", headers=headers, json=body)
    assert blocked.status_code == 429
    assert len(fake_prod.sent) == ingestion_api.RATE_LIMIT_MAX_REQUESTS


def test_incident_duplicate_409_and_cross_tenant_isolation_and_lifecycle():
    org_a, org_b = uuid.uuid4(), uuid.uuid4()
    inc_id = uuid.uuid4()
    inc = types.SimpleNamespace(
        id=inc_id,
        org_id=org_a,
        service_id=None,
        fingerprint="fp-dup",
        severity=IncidentSeverity.SEV_2,
        status="open",
        started_at=datetime.now(timezone.utc).replace(tzinfo=None),
        resolved_at=None,
        ai_rca_summary=None,
    )

    class StoreDB:
        def __init__(self, fail_dup: bool = False):
            self.fail_dup = fail_dup

        def add(self, _obj):
            pass

        async def flush(self):
            if self.fail_dup:
                raise IntegrityError("INSERT", {}, Exception("duplicate key"))

        async def rollback(self):
            pass

        async def get(self, _model, pk):
            return inc if pk == inc_id else None

        async def commit(self):
            pass

        async def refresh(self, _obj):
            pass

    async def _dup_db():
        yield StoreDB(fail_dup=True)

    # Duplicate open incident -> 409
    dup = _http_request(
        "POST",
        "/incidents",
        headers=_auth_header(org_a),
        json={"fingerprint": "fp-dup"},
        db_override=_dup_db,
    )
    assert dup.status_code == 409

    async def _store_db():
        yield StoreDB(fail_dup=False)

    # Cross-tenant GET & PATCH -> 404 (hide existence)
    assert (
        _http_request(
            "GET",
            f"/incidents/{inc_id}",
            headers=_auth_header(org_b),
            db_override=_store_db,
        ).status_code
        == 404
    )
    assert (
        _http_request(
            "PATCH",
            f"/incidents/{inc_id}",
            headers=_auth_header(org_b),
            json={"status": "resolved"},
            db_override=_store_db,
        ).status_code
        == 404
    )

    # Valid lifecycle transitions & invalid closed -> open -> 400
    r_res = _http_request(
        "PATCH",
        f"/incidents/{inc_id}",
        headers=_auth_header(org_a),
        json={"status": "resolved"},
        db_override=_store_db,
    )
    assert r_res.status_code == 200 and r_res.json()["resolved_at"] is not None

    r_cls = _http_request(
        "PATCH",
        f"/incidents/{inc_id}",
        headers=_auth_header(org_a),
        json={"status": "closed"},
        db_override=_store_db,
    )
    assert r_cls.status_code == 200

    r_bad = _http_request(
        "PATCH",
        f"/incidents/{inc_id}",
        headers=_auth_header(org_a),
        json={"status": "open"},
        db_override=_store_db,
    )
    assert r_bad.status_code == 400


def test_analyze_endpoint_gates_404_400_409_and_emits_202(monkeypatch):
    org_a, org_b = uuid.uuid4(), uuid.uuid4()
    inc_id = uuid.uuid4()

    class FakeProducer:
        def __init__(self):
            self.sent = []

        async def send_and_wait(self, topic, value, headers=None):
            self.sent.append((topic, value))

    producer = FakeProducer()
    monkeypatch.setattr(ingestion_api, "kafka_producer", producer)

    state = {"evidence_count": 0, "ai_rca_summary": None}

    class AnalyzeDB:
        async def get(self, _model, pk):
            if pk != inc_id:
                return None
            return types.SimpleNamespace(
                id=inc_id,
                org_id=org_a,
                ai_rca_summary=state["ai_rca_summary"],
            )

        async def scalar(self, _stmt):
            return state["evidence_count"]

    async def _db():
        yield AnalyzeDB()

    # Cross-tenant -> 404
    assert (
        _http_request(
            "POST",
            f"/incidents/{inc_id}/analyze",
            headers=_auth_header(org_b),
            db_override=_db,
        ).status_code
        == 404
    )

    # No evidences -> 400
    assert (
        _http_request(
            "POST",
            f"/incidents/{inc_id}/analyze",
            headers=_auth_header(org_a),
            db_override=_db,
        ).status_code
        == 400
    )

    # Already analyzed without force -> 409
    state["evidence_count"] = 2
    state["ai_rca_summary"] = '{"kök_neden":"already done"}'
    assert (
        _http_request(
            "POST",
            f"/incidents/{inc_id}/analyze",
            headers=_auth_header(org_a),
            db_override=_db,
        ).status_code
        == 409
    )

    # With force=true -> 202 and publishes valid EventEnvelope[RCARequestedPayload]
    ok = _http_request(
        "POST",
        f"/incidents/{inc_id}/analyze?force=true",
        headers=_auth_header(org_a),
        db_override=_db,
    )
    assert ok.status_code == 202
    assert len(producer.sent) == 1
    topic, raw = producer.sent[0]
    assert topic == "ai_analysis_tasks"
    env = EventEnvelope[RCARequestedPayload].model_validate_json(raw)
    assert env.tenant_id == org_a
    assert env.payload.incident_id == inc_id
    assert env.payload.force_reanalyze is True
    assert env.correlation_id == ok.json()["correlation_id"]


def test_setup_tracing_noop_without_otlp_endpoint(monkeypatch):
    monkeypatch.delenv("OTLP_ENDPOINT", raising=False)
    monkeypatch.setattr(
        trace, "get_tracer_provider", lambda: trace.ProxyTracerProvider()
    )
    assert setup_tracing("ci-test") is not None
