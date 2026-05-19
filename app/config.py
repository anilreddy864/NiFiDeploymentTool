"""Application settings loaded from environment / .env file.

All runtime behaviour is configurable from a single place; defaults are tuned
for a local SQLite-backed development setup but every value can be overridden
via environment variables (or an ``.env`` file in the project root).

Convention: keep one logical group per section, comment what each knob does,
and keep defaults safe-for-dev. Production deploys should explicitly tune the
``database_*``, ``http_*``, ``retry_*`` and ``deploy_*`` blocks.
"""
from __future__ import annotations

from functools import lru_cache
from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict


BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data"
DATA_DIR.mkdir(exist_ok=True)


class Settings(BaseSettings):
    """Strongly-typed application settings.

    Field names map directly to environment variables (case-insensitive); e.g.
    ``http_connect_timeout`` is read from ``HTTP_CONNECT_TIMEOUT``.
    """

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # ------------------------------------------------------------- branding
    app_name: str = "NiFi Flow Deployment Tool"
    secret_key: str = "dev-secret-please-change"

    # ----------------------------------------------------------------- web
    host: str = "0.0.0.0"
    port: int = 8000

    # ----------------------------------------------------------- persistence
    # Standard SQLAlchemy URL. SQLite is the default; switch to
    # ``postgresql+psycopg://user:pass@host/db`` (or similar) for multi-user
    # deployments. The ``sqlite_*`` knobs below only apply when SQLite is in use.
    database_url: str = f"sqlite:///{DATA_DIR / 'nifi_manager.db'}"
    db_echo: bool = False               # log every SQL statement (very noisy)
    db_pool_size: int = 10              # ignored for SQLite
    db_max_overflow: int = 20           # ignored for SQLite
    db_pool_recycle_seconds: int = 1800 # ignored for SQLite
    db_pool_pre_ping: bool = True       # ignored for SQLite

    # SQLite-specific PRAGMAs applied on every new connection. WAL gives
    # readers + a single writer concurrent access — strongly recommended.
    sqlite_journal_mode: str = "WAL"          # WAL / DELETE / TRUNCATE / MEMORY / OFF
    sqlite_synchronous: str = "NORMAL"        # OFF / NORMAL / FULL
    sqlite_busy_timeout_ms: int = 5000        # how long writers wait on locks
    sqlite_foreign_keys: bool = True          # enforce FK constraints

    # ---------------------------------------------------------- HTTP defaults
    # Shared by both the NiFi and the NiFi Registry async clients. ``http_timeout``
    # is the legacy single-value timeout; the more granular connect/read knobs
    # take precedence when set explicitly.
    http_timeout: float = 30.0
    http_connect_timeout: float = 10.0
    http_read_timeout: float = 60.0
    http_max_connections: int = 50            # global cap on simultaneous sockets
    http_max_keepalive_connections: int = 10  # idle pool size
    verify_ssl: bool = False                  # default for *new* envs created via API

    # -------------------------------------------- retry policy (idempotent reads)
    # Reads (GET) automatically retry transient connect/read errors with
    # exponential backoff. Writes are NEVER retried (would risk duplicates).
    retry_max_attempts: int = 3
    retry_backoff_seconds: float = 0.5        # base; doubled each subsequent attempt

    # ----------------------------------------------------- deploy orchestrator
    deploy_update_timeout: float = 180.0       # max seconds to wait for a NiFi update request
    deploy_update_poll_interval: float = 1.0   # how often we poll for completion
    deploy_canvas_walk_cap: int = 5000         # safety bound on BFS canvas traversal

    # Comment marker used to recognise a version that *this tool* pushed for a
    # given source version — enables idempotent re-deployments and revert-on-canvas
    # without spawning duplicate target-registry versions. The template is what
    # gets written; the regex is what gets matched (``{version}`` is substituted
    # at runtime in both cases).
    deploy_marker_template: str = "Deployed by NiFi Flow Deployment Tool (src v{version})"
    deploy_marker_regex: str = r"src\s+v{version}\b"

    # -------------------------------------------------------- UI list caps
    dashboard_recent_limit: int = 8
    history_page_limit: int = 200


@lru_cache
def get_settings() -> Settings:
    """Return a cached ``Settings`` singleton. Safe to call from anywhere."""
    return Settings()
