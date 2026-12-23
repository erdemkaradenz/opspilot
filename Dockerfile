# ==========================================
# AŞAMA 1: BUILDER (Derleme ve Hazırlık)
# ==========================================
FROM python:3.10-slim AS builder

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VERSION=2.4.3

WORKDIR /app

# Sadece Builder aşamasında Poetry'yi kuruyoruz
RUN pip install --no-cache-dir "poetry==$POETRY_VERSION" poetry-plugin-export

# Sadece bağımlılık dosyalarını kopyala (Layer Caching için)
COPY pyproject.toml poetry.lock ./

# Commit edilmiş poetry.lock dosyasının pyproject.toml ile tutarlı olduğunu doğrula (yeniden çözme!)
RUN poetry check --lock

# Mimarın Hamlesi: Poetry'den SHA-256 hash'leriyle birlikte kilitli requirements.txt üret
RUN poetry export -f requirements.txt --output requirements.txt

# C derleyicilerini kur ve hash doğrulamasıyla wheel'ları derle
RUN apt-get update && apt-get install -y --no-install-recommends gcc build-essential libpq-dev \
    && pip wheel --no-cache-dir --no-deps --require-hashes --wheel-dir /usr/src/app/wheels -r requirements.txt

# ==========================================
# AŞAMA 2: RUNNER (Üretim İmajı - Poetry'siz ve Hafif)
# ==========================================
FROM python:3.10-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

# Güvenlik Kilidi: Yetkisiz kullanıcı
RUN addgroup --system opsgroup && adduser --system --group opsuser

# Sadece çalışmak için gereken PostgreSQL kütüphanesi
RUN apt-get update && apt-get install -y --no-install-recommends libpq5 \
    && rm -rf /var/lib/apt/lists/*

# Builder aşamasından SADECE derlenmiş paketleri (wheels) ve requirements.txt'yi al
# DİKKAT: Poetry burada yok!
COPY --from=builder /usr/src/app/wheels /wheels
COPY --from=builder /app/requirements.txt .

# Paketleri kur ve wheel klasörünü silerek imajı minimum boyuta indir
RUN pip install --no-cache /wheels/* \
    && rm -rf /wheels requirements.txt

# Uygulama kodlarını içeri al
COPY . .

# Dosya sahipliğini yetkisiz kullanıcıya devret
RUN chown -R opsuser:opsgroup /app

USER opsuser
EXPOSE 8000

# DİKKAT: Migration ve seed burada ÇALIŞMAZ!
# Birden fazla replika aynı anda `alembic upgrade head` koşarsa DB lock/deadlock yaşanır.
# Şema güncellemesi CI/CD sırasında tek seferlik Container Apps Job (caj-opspilot-migrate) ile yapılır.
CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]