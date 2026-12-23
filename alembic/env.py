import asyncio
import os
import sys
from logging.config import fileConfig
from os.path import abspath, dirname

# Projenin kök dizinini Python yollarına ekliyoruz (Model Import hatasını ve tablo oluşmama riskini önlemek için)
sys.path.insert(0, dirname(dirname(abspath(__file__))))

from dotenv import load_dotenv
from sqlalchemy import pool
from sqlalchemy.engine import Connection
from sqlalchemy.ext.asyncio import async_engine_from_config

from alembic import context

# Şimdi models modülü KESİN olarak bulunacak ve tablolar başarıyla oluşturulacak
from models import Base

load_dotenv()

config = context.config

if config.config_file_name is not None:
    fileConfig(config.config_file_name)

target_metadata = Base.metadata


def get_url():
    """Çevre değişkeninden URL'i alır ve asenkron formata zorlar."""
    url = os.environ.get("DATABASE_URL", "")
    if url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    return url


# URL'i alembic config'ine bas (URL-encoded '%' karakterleri configparser için kaçırılır)
config.set_main_option("sqlalchemy.url", get_url().replace("%", "%%"))


def do_run_migrations(connection: Connection) -> None:
    """Senkron migration koşucusu."""
    context.configure(connection=connection, target_metadata=target_metadata)
    with context.begin_transaction():
        context.run_migrations()


async def run_async_migrations() -> None:
    """Asenkron motor üzerinden senkron migration'ları çalıştırır."""
    connectable = async_engine_from_config(
        config.get_section(config.config_ini_section, {}),
        prefix="sqlalchemy.",
        poolclass=pool.NullPool,
    )

    async with connectable.connect() as connection:
        await connection.run_sync(do_run_migrations)

    await connectable.dispose()


def run_migrations_offline() -> None:
    """Offline mod (SQL scriptleri üretmek için)."""
    url = get_url()
    context.configure(
        url=url,
        target_metadata=target_metadata,
        literal_binds=True,
        dialect_opts={"paramstyle": "named"},
    )
    with context.begin_transaction():
        context.run_migrations()


def run_migrations_online() -> None:
    """Online mod: Asenkron köprüyü başlatır."""
    asyncio.run(run_async_migrations())


if context.is_offline_mode():
    run_migrations_offline()
else:
    run_migrations_online()
