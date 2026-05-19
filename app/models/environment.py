"""Environment model — represents a NiFi + Registry pair (DEV/QA/STAGE/PROD)."""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from sqlmodel import Field, SQLModel


class Environment(SQLModel, table=True):
    """A managed NiFi environment.

    Credentials are stored encrypted at rest via the crypto service.
    """

    __tablename__ = "environments"

    id: Optional[int] = Field(default=None, primary_key=True)
    name: str = Field(index=True, unique=True, max_length=64)
    tier: str = Field(default="DEV", max_length=16)  # DEV/QA/STAGE/PROD/CUSTOM
    nifi_url: str = Field(max_length=512)
    registry_url: str = Field(max_length=512)
    username: Optional[str] = Field(default=None, max_length=128)
    encrypted_password: Optional[str] = Field(default=None, max_length=1024)
    verify_ssl: bool = Field(default=False)
    description: Optional[str] = Field(default=None, max_length=512)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)
