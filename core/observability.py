# core/observability.py
import base64
import hashlib
import hmac
import json
import logging
import os
import ssl
import threading
import time
from datetime import datetime, timezone
from typing import Any

from opentelemetry.propagate import extract, inject

KAFKA_SIG_HEADER = "x-opspilot-sig"
MIN_KAFKA_SECRET_BYTES = 32
_ALLOWED_KAFKA_PROTOCOLS = frozenset({"PLAINTEXT", "SSL", "SASL_SSL"})
_LOOPBACK_HOSTS = frozenset({"localhost", "127.0.0.1", "::1", "[::1]"})


def _is_loopback_broker(broker_url: str) -> bool:
    """Tüm bootstrap broker adresleri loopback (yerel geliştirme) ise True döner."""
    entries = [part.strip() for part in broker_url.split(",") if part.strip()]
    if not entries:
        return True
    for entry in entries:
        host = entry.rsplit(":", 1)[0].strip().lower() if ":" in entry else entry.lower()
        if host not in _LOOPBACK_HOSTS:
            return False
    return True


def _normalize_ca_pem(raw_ca: str) -> str:
    """Ham PEM, '\\n' kaçışlı PEM veya base64 kodlu PEM sertifikayı normalize eder."""
    text = raw_ca.strip()
    if "-----BEGIN" in text:
        return text.replace("\\n", "\n")
    try:
        decoded = base64.b64decode(text, validate=True).decode("utf-8")
    except Exception as exc:
        raise RuntimeError("KAFKA_SSL_CA_CERT geçerli bir PEM veya base64 PEM değil.") from exc
    if "-----BEGIN" not in decoded:
        raise RuntimeError("KAFKA_SSL_CA_CERT içinde PEM sertifika başlığı bulunamadı.")
    return decoded


def get_kafka_client_kwargs() -> dict[str, Any]:
    """
    AIOKafkaProducer / AIOKafkaConsumer için TLS 1.2+ ve SASL/SCRAM yapılandırması üretir.
    Varsayılan yerel geliştirme için PLAINTEXT; Azure üretiminde SASL_SSL (fail-closed).
    """
    protocol = os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT").strip().upper()
    if protocol not in _ALLOWED_KAFKA_PROTOCOLS:
        raise RuntimeError(f"Desteklenmeyen KAFKA_SECURITY_PROTOCOL: {protocol}")

    if protocol == "PLAINTEXT":
        broker_url = os.environ.get("KAFKA_BROKER_URL", "").strip()
        if broker_url and not _is_loopback_broker(broker_url):
            raise RuntimeError(
                "Loopback dışı Kafka broker için PLAINTEXT yasaktır; KAFKA_SECURITY_PROTOCOL=SASL_SSL kullanın."
            )
        return {}

    kwargs: dict[str, Any] = {"security_protocol": protocol}

    if "SSL" in protocol:
        raw_ca = os.environ.get("KAFKA_SSL_CA_CERT", "").strip()
        ctx = (
            ssl.create_default_context(cadata=_normalize_ca_pem(raw_ca))
            if raw_ca
            else ssl.create_default_context()
        )
        ctx.minimum_version = ssl.TLSVersion.TLSv1_2
        ctx.check_hostname = True
        ctx.verify_mode = ssl.CERT_REQUIRED
        kwargs["ssl_context"] = ctx

    if protocol.startswith("SASL_"):
        username = os.environ.get("KAFKA_SASL_USERNAME", "").strip()
        password = os.environ.get("KAFKA_SASL_PASSWORD", "").strip()
        mechanism = os.environ.get("KAFKA_SASL_MECHANISM", "SCRAM-SHA-256").strip()
        if not username or not password:
            raise RuntimeError(
                "SASL aktifken KAFKA_SASL_USERNAME ve KAFKA_SASL_PASSWORD zorunludur."
            )
        kwargs["sasl_mechanism"] = mechanism
        kwargs["sasl_plain_username"] = username
        kwargs["sasl_plain_password"] = password

    return kwargs


def get_redis_client_kwargs(redis_url: str) -> dict[str, Any]:
    """
    redis.asyncio.from_url için TLS 1.2+ yapılandırması üretir.
    rediss:// kullanıldığında sertifika + hostname doğrulamasını zorunlu kılar.
    """
    if not redis_url.strip().lower().startswith("rediss://"):
        return {}

    kwargs: dict[str, Any] = {
        "ssl_cert_reqs": "required",
        "ssl_check_hostname": True,
        "ssl_min_version": ssl.TLSVersion.TLSv1_2,
    }
    raw_ca = os.environ.get("REDIS_SSL_CA_CERT", "").strip()
    if raw_ca:
        kwargs["ssl_ca_data"] = _normalize_ca_pem(raw_ca)
    return kwargs


def get_kafka_message_secret() -> bytes:
    """Fail-closed Kafka mesaj HMAC anahtarı (en az 32 bayt)."""
    secret = os.environ.get("KAFKA_MESSAGE_SECRET", "").strip().encode("utf-8")
    if len(secret) < MIN_KAFKA_SECRET_BYTES:
        raise RuntimeError(
            f"KAFKA_MESSAGE_SECRET çevre değişkeni tanımlı ve en az {MIN_KAFKA_SECRET_BYTES} bayt olmalıdır."
        )
    return secret


def build_kafka_headers(payload_bytes: bytes) -> list[tuple[str, bytes]]:
    """OpenTelemetry trace header'ları + HMAC-SHA256 mesaj imzasını birlikte üretir."""
    headers = inject_trace_headers()
    sig = hmac.new(
        get_kafka_message_secret(), payload_bytes, hashlib.sha256
    ).hexdigest()
    headers.append((KAFKA_SIG_HEADER, sig.encode("ascii")))
    return headers


def verify_kafka_signature(
    payload_bytes: bytes, headers: list[tuple[str, bytes]] | None
) -> bool:
    """Gelen Kafka mesajının HMAC-SHA256 imzasını sabit zamanlı doğrular."""
    secret = get_kafka_message_secret()
    received = None
    for k, v in headers or []:
        if k.lower() == KAFKA_SIG_HEADER:
            received = v.decode("ascii", errors="ignore") if isinstance(v, bytes) else str(v)
            break
    if not received:
        return False
    expected = hmac.new(secret, payload_bytes, hashlib.sha256).hexdigest()
    return hmac.compare_digest(received, expected)

_LOGGER = logging.getLogger("opspilot")
if not _LOGGER.handlers:
    _handler = logging.StreamHandler()
    _handler.setFormatter(logging.Formatter("%(message)s"))
    _LOGGER.addHandler(_handler)
    _LOGGER.setLevel(logging.INFO)
    _LOGGER.propagate = False


def log_event(
    service: str,
    event: str,
    *,
    level: str = "INFO",
    correlation_id: str | None = None,
    tenant_id: Any = None,
    **fields: Any,
) -> dict[str, Any]:
    """Tek satırlık yapısal JSON log yazar (Azure Log Analytics / Loki uyumlu)."""
    record: dict[str, Any] = {
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "level": level.upper(),
        "service": service,
        "event": event,
    }
    if correlation_id is not None:
        record["correlation_id"] = str(correlation_id)
    if tenant_id is not None:
        record["tenant_id"] = str(tenant_id)
    for k, v in fields.items():
        if v is not None:
            record[k] = str(v) if not isinstance(v, (int, float, bool, str)) else v

    line = json.dumps(record, ensure_ascii=False, separators=(",", ":"))
    log_fn = getattr(_LOGGER, level.lower(), _LOGGER.info)
    log_fn(line)
    return record


def inject_trace_headers() -> list[tuple[str, bytes]]:
    """Mevcut OpenTelemetry trace context'ini Kafka headers formatına çevirir."""
    carrier: dict[str, str] = {}
    inject(carrier)
    return [(k, v.encode("utf-8")) for k, v in carrier.items()]


def extract_trace_context(headers: list[tuple[str, bytes]] | None):
    """Kafka headers içinden üst servisin OpenTelemetry trace context'ini çıkarır."""
    carrier = {
        k: (v.decode("utf-8", errors="ignore") if isinstance(v, bytes) else str(v))
        for k, v in (headers or [])
    }
    return extract(carrier)


_LATENCY_BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0)
_ALLOWED_HTTP_METHODS = frozenset(
    {"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"}
)
_MAX_METRIC_SERIES = 1_000


def _escape_label(val: str) -> str:
    return val.replace("\\", "\\\\").replace('"', '\\"').replace("\n", "\\n")


class MetricsRegistry:
    """Bağımlılıksız, thread-safe ve kardinalite-sınırlı Prometheus 0.0.4 metrik toplayıcısı."""

    def __init__(self, max_series: int = _MAX_METRIC_SERIES) -> None:
        self._lock = threading.Lock()
        self._max_series = max_series
        self._requests: dict[tuple[str, str, str], int] = {}
        self._errors: dict[tuple[str, str, str], int] = {}
        self._duration_buckets: dict[float, int] = dict.fromkeys(_LATENCY_BUCKETS, 0)
        self._duration_count = 0
        self._duration_sum = 0.0

    def observe_http(self, method: str, path: str, status_code: int, duration_s: float) -> None:
        norm_method = method.upper()
        if norm_method not in _ALLOWED_HTTP_METHODS:
            norm_method = "OTHER"
        key = (norm_method, path, str(status_code))
        with self._lock:
            if key in self._requests or len(self._requests) < self._max_series:
                self._requests[key] = self._requests.get(key, 0) + 1
            if status_code >= 500 and (
                key in self._errors or len(self._errors) < self._max_series
            ):
                self._errors[key] = self._errors.get(key, 0) + 1
            for bound in _LATENCY_BUCKETS:
                if duration_s <= bound:
                    self._duration_buckets[bound] += 1
            self._duration_count += 1
            self._duration_sum += duration_s

    def render_prometheus(self) -> str:
        lines = [
            "# HELP opspilot_http_requests_total Total HTTP requests processed.",
            "# TYPE opspilot_http_requests_total counter",
        ]
        with self._lock:
            for (method, path, status), count in sorted(self._requests.items()):
                lines.append(
                    f'opspilot_http_requests_total{{method="{_escape_label(method)}",'
                    f'path="{_escape_label(path)}",status="{status}"}} {count}'
                )
            lines.extend(
                [
                    "# HELP opspilot_http_errors_total Total HTTP 5xx server errors.",
                    "# TYPE opspilot_http_errors_total counter",
                ]
            )
            for (method, path, status), count in sorted(self._errors.items()):
                lines.append(
                    f'opspilot_http_errors_total{{method="{_escape_label(method)}",'
                    f'path="{_escape_label(path)}",status="{status}"}} {count}'
                )
            lines.extend(
                [
                    "# HELP opspilot_http_request_duration_seconds HTTP request latency histogram.",
                    "# TYPE opspilot_http_request_duration_seconds histogram",
                ]
            )
            for bound in _LATENCY_BUCKETS:
                lines.append(
                    f'opspilot_http_request_duration_seconds_bucket{{le="{bound}"}} '
                    f"{self._duration_buckets[bound]}"
                )
            lines.append(
                f'opspilot_http_request_duration_seconds_bucket{{le="+Inf"}} {self._duration_count}'
            )
            lines.append(
                f"opspilot_http_request_duration_seconds_sum {self._duration_sum:.6f}"
            )
            lines.append(
                f"opspilot_http_request_duration_seconds_count {self._duration_count}"
            )
        return "\n".join(lines) + "\n"


metrics = MetricsRegistry()


def now_monotonic() -> float:
    return time.perf_counter()
