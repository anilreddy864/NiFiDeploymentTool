"""Deployment + log models capturing every deployment run."""
from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Optional

from sqlmodel import Field, SQLModel


class DeploymentStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    DRY_RUN = "DRY_RUN"
    ROLLED_BACK = "ROLLED_BACK"


class Deployment(SQLModel, table=True):
    """A single deployment attempt from one environment to another."""

    __tablename__ = "deployments"

    id: Optional[int] = Field(default=None, primary_key=True)
    source_env_id: int = Field(foreign_key="environments.id")
    target_env_id: int = Field(foreign_key="environments.id")
    source_env_name: str = Field(max_length=64)
    target_env_name: str = Field(max_length=64)

    bucket_id: str = Field(max_length=128)
    bucket_name: str = Field(max_length=256)
    flow_id: str = Field(max_length=128)
    flow_name: str = Field(max_length=256)
    source_version: int = Field()
    target_version: Optional[int] = Field(default=None)

    target_bucket_id: Optional[str] = Field(default=None, max_length=128)
    target_flow_id: Optional[str] = Field(default=None, max_length=128)

    process_group_id: Optional[str] = Field(default=None, max_length=128)
    parent_pg_id: Optional[str] = Field(default=None, max_length=128)

    status: DeploymentStatus = Field(default=DeploymentStatus.PENDING)
    dry_run: bool = Field(default=False)
    start_after_deploy: bool = Field(default=False)
    # Set when the canvas deploy upgraded an existing version-controlled PG
    # in-place instead of importing a fresh one. ``previous_version`` stores
    # the version we replaced, so rollback can restore it.
    was_upgrade: bool = Field(default=False)
    previous_version: Optional[int] = Field(default=None)

    # Batch grouping — when the user deploys N flows at once from the wizard
    # we create N Deployment rows that share a ``batch_id`` (a uuid4) so
    # history / result views can group them. Stand-alone (legacy) rows have
    # batch_id=None, batch_size=1, batch_index=0.
    batch_id: Optional[str] = Field(default=None, max_length=64, index=True)
    batch_size: int = Field(default=1)
    batch_index: int = Field(default=0)

    started_at: datetime = Field(default_factory=datetime.utcnow)
    finished_at: Optional[datetime] = Field(default=None)
    triggered_by: str = Field(default="system", max_length=128)
    error_message: Optional[str] = Field(default=None, max_length=2048)


class DeploymentLog(SQLModel, table=True):
    """A timestamped log line attached to a deployment."""

    __tablename__ = "deployment_logs"

    id: Optional[int] = Field(default=None, primary_key=True)
    deployment_id: int = Field(foreign_key="deployments.id", index=True)
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    level: str = Field(default="INFO", max_length=16)
    message: str = Field(max_length=2048)
