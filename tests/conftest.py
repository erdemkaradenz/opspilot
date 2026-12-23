import pytest

import main
from core.rate_limit import fallback_limiter


@pytest.fixture(autouse=True)
def _security_test_defaults(monkeypatch):
    """Tüm testlere 32+ baytlık test-only imza anahtarlarını verir ve ortak state'i sıfırlar."""
    monkeypatch.setenv("JWT_SECRET_KEY", "test-only-jwt-signing-key-32-bytes-minimum!!")
    monkeypatch.setenv("KAFKA_MESSAGE_SECRET", "test-only-kafka-hmac-secret-32-bytes-minimum!!")
    main.app.state.redis = None
    fallback_limiter.clear()
    yield
    main.app.state.redis = None
    fallback_limiter.clear()
