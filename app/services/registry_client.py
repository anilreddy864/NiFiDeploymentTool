"""Async client for the NiFi Registry REST API.

Covers the endpoints needed for browsing buckets, flows, and versions, plus
importing a flow version into another registry. HTTP plumbing (timeouts,
pool limits, retry on transient errors) is shared with the NiFi client via
:pymod:`app.services.http_client`.

NiFi Registry base path is ``/nifi-registry-api``.
"""
from __future__ import annotations

from typing import Any, Optional

import httpx

from app.config import get_settings
from app.models.environment import Environment
from app.services.crypto import decrypt
from app.services.http_client import build_async_client, call_with_retry, coerce_int

REGISTRY_API = "/nifi-registry-api"


class RegistryError(Exception):
    """Raised when the registry returns an error response or is unreachable."""


def sort_versions_desc(versions: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return a copy of ``versions`` sorted newest-first, tolerant to mixed types."""
    return sorted(versions, key=lambda v: coerce_int(v.get("version", 0)), reverse=True)


class RegistryClient:
    """Thin async wrapper around the NiFi Registry REST API."""

    def __init__(self, env: Environment):
        self.env = env
        self.base_url = env.registry_url.rstrip("/")
        self._token: Optional[str] = None
        self._client = build_async_client(env)

    async def __aenter__(self) -> "RegistryClient":
        await self._authenticate()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self._client.aclose()

    # ------------------------------------------------------------------ auth

    async def _authenticate(self) -> None:
        """Acquire a bearer token if credentials are configured.

        Best-effort: anonymous registries and TLS handshake failures simply
        leave ``self._token`` unset; callers proceed without an ``Authorization``
        header. The actual API call surfaces a clean ``RegistryError`` then.
        """
        password = decrypt(self.env.encrypted_password)
        if not (self.env.username and password):
            return
        url = f"{self.base_url}{REGISTRY_API}/access/token/login"
        try:
            resp = await self._client.post(
                url,
                data={"username": self.env.username, "password": password},
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            if resp.status_code == 200:
                self._token = resp.text.strip()
        except httpx.HTTPError:
            self._token = None

    def _headers(self) -> dict[str, str]:
        h = {"Accept": "application/json"}
        if self._token:
            h["Authorization"] = f"Bearer {self._token}"
        return h

    # --------------------------------------------------------------- transport

    async def _get(self, path: str) -> Any:
        """GET ``path`` with retry-on-transient and uniform error wrapping."""
        async def _do() -> httpx.Response:
            return await self._client.get(f"{self.base_url}{path}", headers=self._headers())
        try:
            resp = await call_with_retry(_do)
        except httpx.HTTPError as exc:
            raise RegistryError(f"Cannot reach registry ({self.base_url}): {exc}") from exc
        if resp.status_code >= 400:
            raise RegistryError(f"GET {path} failed: {resp.status_code} {resp.text[:200]}")
        return resp.json() if resp.content else {}

    async def _post(self, path: str, json: dict[str, Any]) -> Any:
        """POST ``path`` — no retry; writes must not be replayed silently."""
        try:
            resp = await self._client.post(
                f"{self.base_url}{path}",
                headers={**self._headers(), "Content-Type": "application/json"},
                json=json,
            )
        except httpx.HTTPError as exc:
            raise RegistryError(f"Cannot reach registry ({self.base_url}): {exc}") from exc
        if resp.status_code >= 400:
            raise RegistryError(f"POST {path} failed: {resp.status_code} {resp.text[:200]}")
        return resp.json() if resp.content else {}

    # ----------------------------------------------------------------- queries

    async def ping(self) -> bool:
        """Lightweight connectivity check — true if the API responds at all."""
        try:
            resp = await self._client.get(
                f"{self.base_url}{REGISTRY_API}/about", headers=self._headers()
            )
            return resp.status_code < 500
        except httpx.HTTPError:
            return False

    async def list_buckets(self) -> list[dict[str, Any]]:
        return await self._get(f"{REGISTRY_API}/buckets") or []

    async def list_flows(self, bucket_id: str) -> list[dict[str, Any]]:
        return await self._get(f"{REGISTRY_API}/buckets/{bucket_id}/flows") or []

    async def list_versions(self, bucket_id: str, flow_id: str) -> list[dict[str, Any]]:
        path = f"{REGISTRY_API}/buckets/{bucket_id}/flows/{flow_id}/versions"
        return await self._get(path) or []

    async def get_snapshot(self, bucket_id: str, flow_id: str, version: int) -> dict[str, Any]:
        return await self._get(
            f"{REGISTRY_API}/buckets/{bucket_id}/flows/{flow_id}/versions/{version}"
        )

    async def get_flow(self, bucket_id: str, flow_id: str) -> dict[str, Any]:
        return await self._get(f"{REGISTRY_API}/buckets/{bucket_id}/flows/{flow_id}")

    # ------------------------------------------------------------------ writes

    async def create_flow(self, bucket_id: str, name: str, description: str = "") -> dict[str, Any]:
        return await self._post(
            f"{REGISTRY_API}/buckets/{bucket_id}/flows",
            {
                "name": name,
                "description": description,
                "bucketIdentifier": bucket_id,
            },
        )

    async def create_version(
        self, bucket_id: str, flow_id: str, snapshot: dict[str, Any]
    ) -> dict[str, Any]:
        """Push a snapshot (as returned by ``get_snapshot``) as a new version.

        The Registry expects a ``VersionedFlowSnapshot`` payload that
        re-identifies the flow we're writing into. The ``comments`` field is
        stamped with the configurable marker so future runs can recognise
        previously-deployed versions and avoid pushing duplicates.
        """
        s = get_settings()
        existing_versions = await self.list_versions(bucket_id, flow_id)
        next_version = (
            max((coerce_int(v.get("version", 0)) for v in existing_versions), default=0) + 1
        )

        original_metadata = snapshot.get("snapshotMetadata", {}) or {}
        source_version = coerce_int(original_metadata.get("version"), default=0) or "?"
        marker_comment = s.deploy_marker_template.format(version=source_version)

        payload = {
            "flow": {
                **(snapshot.get("flow", {}) or {}),
                "identifier": flow_id,
                "bucketIdentifier": bucket_id,
            },
            "snapshotMetadata": {
                "version": next_version,
                "bucketIdentifier": bucket_id,
                "flowIdentifier": flow_id,
                "author": original_metadata.get("author", "deployment-tool"),
                "comments": marker_comment,
            },
            "flowContents": snapshot.get("flowContents", {}),
            "parameterContexts": snapshot.get("parameterContexts", {}),
            "externalControllerServices": snapshot.get("externalControllerServices", {}),
        }
        return await self._post(
            f"{REGISTRY_API}/buckets/{bucket_id}/flows/{flow_id}/versions",
            payload,
        )
