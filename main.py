# main.py
import hmac
import os
from contextlib import asynccontextmanager
from pathlib import Path

from aiokafka import AIOKafkaProducer
from dotenv import load_dotenv
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.sqlalchemy import SQLAlchemyInstrumentor
from redis import asyncio as aioredis

import api.analysis as analysis_api
import api.auth as auth_api
import api.health as health_api
import api.incidents as incidents_api
import api.ingestion as ingestion_api
import api.organizations as organizations_api
import api.runbooks as runbooks_api
import api.services as services_api
from core.auth import ADMIN_ROLES, decode_access_token, get_jwt_secret
from core.observability import (
    get_kafka_client_kwargs,
    get_kafka_message_secret,
    get_redis_client_kwargs,
    log_event,
    metrics,
    now_monotonic,
)
from core.tracing import setup_tracing

load_dotenv()

REDIS_URL = os.environ.get("REDIS_URL", "").strip()
KAFKA_BROKER = os.environ.get("KAFKA_BROKER_URL", "").strip()
MAX_REQUEST_BODY_BYTES = 1_048_576  # 1 MiB kimlik doğrulama öncesi gövde sınırı

# Tracing'i başlat
tracer = setup_tracing("opspilot-ingestion-gateway")
SQLAlchemyInstrumentor().instrument()  # Veritabanı sorgularının sürelerini otomatik ölçer


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Fail-closed güvenlik kapısı: geçerli JWT_SECRET_KEY, KAFKA_MESSAGE_SECRET ve Kafka TLS/SASL olmadan API açılmaz
    get_jwt_secret()
    get_kafka_message_secret()
    kafka_kwargs = get_kafka_client_kwargs()

    # Redis bağlantısı (Hatalara Dayanıklı — rediss:// ise TLS 1.2+ zorunlu; kopuksa in-memory fallback devrede)
    app.state.redis = None
    if REDIS_URL:
        redis_client = None
        try:
            redis_client = aioredis.from_url(
                REDIS_URL,
                encoding="utf8",
                decode_responses=True,
                socket_connect_timeout=2,
                socket_timeout=2,
                **get_redis_client_kwargs(REDIS_URL),
            )
            await redis_client.ping()
            app.state.redis = redis_client
            print("✅ Redis aktif ve state'e eklendi.")
        except Exception as e:  # noqa: BLE001
            print(f"⚠️ Redis bağlantı hatası (Bellek-içi yedek limiter devrede): {e}")
            if redis_client is not None:
                await redis_client.aclose()

    # Kafka Producer (Hatalara Dayanıklı — üretimde SASL_SSL + TLS 1.2+)
    ingestion_api.kafka_producer = None
    if KAFKA_BROKER:
        producer = AIOKafkaProducer(bootstrap_servers=KAFKA_BROKER, **kafka_kwargs)
        try:
            await producer.start()
            ingestion_api.kafka_producer = producer
            print("✅ Kafka Producer aktif.")
        except Exception as e:  # noqa: BLE001
            print(f"⚠️ Kafka bağlantı hatası (Atlanıyor): {e}")
            await producer.stop()

    yield

    # Kapanışta kaynakları sızdırmadan (memory leak) temizle
    if getattr(app.state, "redis", None):
        await app.state.redis.aclose()

    if getattr(ingestion_api, "kafka_producer", None):
        await ingestion_api.kafka_producer.stop()

    print("Bağlantılar güvenli bir şekilde kapatıldı.")


class _BodySizeLimitMiddleware:
    """Kimlik doğrulama ve JSON ayrıştırmadan önce 1 MiB üstü gövdeleri HTTP 413 ile keser."""

    def __init__(self, asgi_app, max_bytes: int = MAX_REQUEST_BODY_BYTES):
        self.app = asgi_app
        self.max_bytes = max_bytes

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        for key, value in scope.get("headers", []):
            if key.lower() == b"content-length":
                try:
                    if int(value) > self.max_bytes:
                        resp = JSONResponse(
                            status_code=413,
                            content={"detail": "Request body too large"},
                        )
                        await resp(scope, receive, send)
                        return
                except ValueError:
                    pass

        received = 0
        too_large = False

        async def limited_receive():
            nonlocal received, too_large
            message = await receive()
            if message["type"] == "http.request":
                received += len(message.get("body", b""))
                if received > self.max_bytes:
                    too_large = True
                    raise _PayloadTooLargeError
            return message

        try:
            await self.app(scope, limited_receive, send)
        except _PayloadTooLargeError:
            resp = JSONResponse(
                status_code=413, content={"detail": "Request body too large"}
            )
            await resp(scope, receive, send)


class _PayloadTooLargeError(Exception):
    pass


_ENABLE_OPENAPI_DOCS = os.environ.get("ENABLE_OPENAPI_DOCS", "").strip().lower() in {
    "1",
    "true",
    "yes",
}

app = FastAPI(
    title="OpsPilot Ingestion Gateway",
    lifespan=lifespan,
    docs_url="/docs" if _ENABLE_OPENAPI_DOCS else None,
    redoc_url="/redoc" if _ENABLE_OPENAPI_DOCS else None,
    openapi_url="/openapi.json" if _ENABLE_OPENAPI_DOCS else None,
)
FastAPIInstrumentor.instrument_app(app)
app.add_middleware(_BodySizeLimitMiddleware, max_bytes=MAX_REQUEST_BODY_BYTES)


@app.middleware("http")
async def metrics_and_logging_middleware(request: Request, call_next):
    if request.url.path == "/metrics":
        return await call_next(request)

    start = now_monotonic()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        duration_s = now_monotonic() - start
        route = request.scope.get("route")
        path_label = getattr(route, "path", "unmatched")
        metrics.observe_http(request.method, path_label, status_code, duration_s)
        log_event(
            "opspilot-api",
            "http_request",
            method=request.method,
            path=path_label,
            status_code=status_code,
            duration_ms=round(duration_s * 1000, 2),
        )


@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics(request: Request):
    """
    Prometheus metrik ucu: METRICS_BEARER_TOKEN tanımlıysa o token'ı,
    aksi halde Owner/Admin JWT'sini zorunlu tutar (internete açık kimliksiz scrape yasak).
    """
    auth_header = request.headers.get("authorization", "")
    if not auth_header.lower().startswith("bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = auth_header[7:].strip()

    scrape_token = os.environ.get("METRICS_BEARER_TOKEN", "").strip()
    if scrape_token and hmac.compare_digest(token, scrape_token):
        return Response(
            content=metrics.render_prometheus(),
            media_type="text/plain; version=0.0.4; charset=utf-8",
        )

    user = decode_access_token(token)
    if user.role not in ADMIN_ROLES:
        raise HTTPException(status_code=403, detail="Admin role required for metrics")

    return Response(
        content=metrics.render_prometheus(),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


_STATIC_DIR = Path(__file__).resolve().parent / "static"
_UI_HTML_PATH = _STATIC_DIR / "index.html"
_UI_CSS_PATH = _STATIC_DIR / "styles.css"
_UI_JS_PATH = _STATIC_DIR / "app.js"
_UI_SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self'; style-src 'self'; "
        "img-src 'self' data:; connect-src 'self'; object-src 'none'; "
        "base-uri 'none'; frame-ancestors 'none'; form-action 'self'"
    ),
}
_ASSET_SECURITY_HEADERS = {
    "X-Content-Type-Options": "nosniff",
    "Cache-Control": "no-cache",
}


@app.get("/", include_in_schema=False)
async def root_redirect():
    return RedirectResponse(url="/ui", status_code=307)


@app.get("/ui", include_in_schema=False)
async def operational_ui():
    """Sıfır build/npm bağımlılıklı operasyonel yönetim arayüzünü sıkı CSP ile sunar."""
    if not _UI_HTML_PATH.is_file():
        raise HTTPException(status_code=404, detail="UI asset not found")
    return HTMLResponse(
        content=_UI_HTML_PATH.read_text(encoding="utf-8"),
        headers=_UI_SECURITY_HEADERS,
    )


@app.get("/ui/styles.css", include_in_schema=False)
async def operational_ui_css():
    if not _UI_CSS_PATH.is_file():
        raise HTTPException(status_code=404, detail="UI stylesheet not found")
    return Response(
        content=_UI_CSS_PATH.read_text(encoding="utf-8"),
        media_type="text/css; charset=utf-8",
        headers=_ASSET_SECURITY_HEADERS,
    )


@app.get("/ui/app.js", include_in_schema=False)
async def operational_ui_js():
    if not _UI_JS_PATH.is_file():
        raise HTTPException(status_code=404, detail="UI script not found")
    return Response(
        content=_UI_JS_PATH.read_text(encoding="utf-8"),
        media_type="application/javascript; charset=utf-8",
        headers=_ASSET_SECURITY_HEADERS,
    )


# Rotaları uygulamaya dahil et
app.include_router(health_api.router)
app.include_router(auth_api.router)
app.include_router(services_api.router)
app.include_router(ingestion_api.router)
app.include_router(analysis_api.router)
app.include_router(incidents_api.router)
app.include_router(runbooks_api.router)
app.include_router(organizations_api.router)
