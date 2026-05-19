"""Database engine, session factory, and lightweight migrations.

The engine is configured once at import time from :pyfunc:`app.config.get_settings`.
For SQLite we attach a ``connect`` event listener that applies WAL, busy_timeout,
foreign_keys and synchronous PRAGMAs to every new connection — these are
required for sensible concurrent read+write behaviour. For non-SQLite
backends we wire pool sizing and pre-ping instead.

A small bag of idempotent ``ALTER TABLE ADD COLUMN`` statements (see
``_LIGHTWEIGHT_MIGRATIONS``) is run on startup so adding a column to an
existing model never requires a manual DB rebuild.
"""
from __future__ import annotations

from collections.abc import Iterator
from typing import Any

from sqlalchemy import event, inspect, text
from sqlmodel import Session, SQLModel, create_engine

from app.config import get_settings

settings = get_settings()


def _build_engine() -> Any:
    """Construct a SQLAlchemy engine with backend-appropriate tuning."""
    is_sqlite = settings.database_url.startswith("sqlite")

    engine_kwargs: dict[str, Any] = {"echo": settings.db_echo}
    if is_sqlite:
        # FastAPI runs request handlers in a threadpool, so we disable SQLite's
        # per-thread connection guard. WAL (set via PRAGMA below) makes
        # concurrent readers + a single writer safe.
        engine_kwargs["connect_args"] = {"check_same_thread": False}
    else:
        engine_kwargs.update(
            pool_size=settings.db_pool_size,
            max_overflow=settings.db_max_overflow,
            pool_recycle=settings.db_pool_recycle_seconds,
            pool_pre_ping=settings.db_pool_pre_ping,
        )

    eng = create_engine(settings.database_url, **engine_kwargs)

    if is_sqlite:
        @event.listens_for(eng, "connect")
        def _apply_sqlite_pragmas(dbapi_conn, _record):  # noqa: ANN001 - sqlalchemy callback
            cur = dbapi_conn.cursor()
            try:
                cur.execute(f"PRAGMA journal_mode={settings.sqlite_journal_mode}")
                cur.execute(f"PRAGMA synchronous={settings.sqlite_synchronous}")
                cur.execute(f"PRAGMA busy_timeout={settings.sqlite_busy_timeout_ms}")
                cur.execute(
                    f"PRAGMA foreign_keys={'ON' if settings.sqlite_foreign_keys else 'OFF'}"
                )
            finally:
                cur.close()

    return eng


engine = _build_engine()


# Idempotent column additions for tables that already exist. Add entries here
# whenever you introduce a non-nullable-with-default column on an existing
# model so users don't have to delete their database.
_LIGHTWEIGHT_MIGRATIONS: dict[str, dict[str, str]] = {
    "deployments": {
        "was_upgrade": "ALTER TABLE deployments ADD COLUMN was_upgrade BOOLEAN NOT NULL DEFAULT 0",
        "previous_version": "ALTER TABLE deployments ADD COLUMN previous_version INTEGER",
        "batch_id": "ALTER TABLE deployments ADD COLUMN batch_id VARCHAR(64)",
        "batch_size": "ALTER TABLE deployments ADD COLUMN batch_size INTEGER NOT NULL DEFAULT 1",
        "batch_index": "ALTER TABLE deployments ADD COLUMN batch_index INTEGER NOT NULL DEFAULT 0",
    },
}


def _apply_lightweight_migrations() -> None:
    """Apply each ``ALTER TABLE ADD COLUMN`` that isn't already on disk."""
    inspector = inspect(engine)
    existing_tables = set(inspector.get_table_names())
    with engine.begin() as conn:
        for table, columns in _LIGHTWEIGHT_MIGRATIONS.items():
            if table not in existing_tables:
                continue
            present = {c["name"] for c in inspector.get_columns(table)}
            for column, ddl in columns.items():
                if column not in present:
                    conn.execute(text(ddl))


def init_db() -> None:
    """Create tables on first run, then apply lightweight migrations.

    Safe to call repeatedly — both stages are idempotent.
    """
    from app import models  # noqa: F401  populate SQLModel metadata

    SQLModel.metadata.create_all(engine)
    _apply_lightweight_migrations()


def get_session() -> Iterator[Session]:
    """FastAPI dependency that yields a short-lived transactional session."""
    with Session(engine) as session:
        yield session
