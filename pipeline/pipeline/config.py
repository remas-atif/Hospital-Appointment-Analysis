"""All configuration comes from environment variables (nothing is hard-coded).
See .env.example for the full list and default values."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path


def _env(name: str, default: str) -> str:
    return os.getenv(name, default)


@dataclass(frozen=True)
class Settings:
    # Database
    pg_host: str = field(default_factory=lambda: _env("POSTGRES_HOST", "localhost"))
    pg_port: int = field(default_factory=lambda: int(_env("POSTGRES_PORT", "5432")))
    pg_db: str = field(default_factory=lambda: _env("POSTGRES_DB", "hospital"))
    pg_user: str = field(default_factory=lambda: _env("POSTGRES_USER", "hospital"))
    pg_password: str = field(default_factory=lambda: _env("POSTGRES_PASSWORD", "hospital"))

    # Stream source
    producer_url: str = field(default_factory=lambda: _env("PRODUCER_URL", "ws://localhost:8765"))
    channels: tuple[str, ...] = field(
        default_factory=lambda: tuple(c.strip() for c in _env("STREAM_CHANNELS", "clinic,kaggle").split(",")))
    batch_limit: int = field(default_factory=lambda: int(_env("BATCH_LIMIT", "2000")))
    flush_every: int = field(default_factory=lambda: int(_env("FLUSH_EVERY", "500")))
    ws_open_timeout: float = field(default_factory=lambda: float(_env("WS_OPEN_TIMEOUT", "10")))
    ws_recv_timeout: float = field(default_factory=lambda: float(_env("WS_RECV_TIMEOUT", "30")))

    # Orchestration
    schedule_cron: str = field(default_factory=lambda: _env("SCHEDULE_CRON", "*/15 * * * *"))
    task_retries: int = field(default_factory=lambda: int(_env("TASK_RETRIES", "3")))
    retry_delays: tuple[int, ...] = field(
        default_factory=lambda: tuple(int(x) for x in _env("RETRY_DELAYS", "10,30,60").split(",")))

    # Data quality
    max_invalid_ratio: float = field(default_factory=lambda: float(_env("MAX_INVALID_RATIO", "0.05")))
    transform_chunk: int = field(default_factory=lambda: int(_env("TRANSFORM_CHUNK", "50000")))

    sql_dir: Path = field(default_factory=lambda: Path(_env("SQL_DIR", str(Path(__file__).resolve().parents[2] / "sql"))))

    @property
    def dsn(self) -> str:
        return (f"host={self.pg_host} port={self.pg_port} dbname={self.pg_db} "
                f"user={self.pg_user} password={self.pg_password}")


settings = Settings()
