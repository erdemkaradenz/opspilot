# core/tracing.py
import os

from dotenv import load_dotenv
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

load_dotenv()


def setup_tracing(service_name: str):
    # Eğer zaten bir provider varsa tekrar kurma (Worker ve API çakışmasın)
    if isinstance(trace.get_tracer_provider(), TracerProvider):
        return trace.get_tracer(__name__)

    jaeger_endpoint = os.environ.get("OTLP_ENDPOINT", "").strip()
    if not jaeger_endpoint:
        # OTLP collector yapılandırılmamışsa (CI / minimal ortam) sessiz no-op dön
        return trace.get_tracer(__name__)

    resource = Resource(attributes={"service.name": service_name})
    provider = TracerProvider(resource=resource)

    # TLS varsayılan olarak şemaya göre seçilir (https:// -> TLS, http:// -> insecure)
    insecure_override = os.environ.get("OTLP_INSECURE", "").strip().lower()
    if insecure_override in {"true", "1", "yes"}:
        insecure = True
    elif insecure_override in {"false", "0", "no"}:
        insecure = False
    else:
        insecure = jaeger_endpoint.startswith("http://")

    exporter = OTLPSpanExporter(endpoint=jaeger_endpoint, insecure=insecure)

    # Asenkron ve batch (toplu) gönderim (Sistemi yavaşlatmaz)
    processor = BatchSpanProcessor(exporter)
    provider.add_span_processor(processor)

    trace.set_tracer_provider(provider)
    return trace.get_tracer(__name__)
