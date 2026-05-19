"""Async client for the NiFi REST API.

Covers connectivity, finding the registry-client wiring on the target NiFi,
creating a process group from a registry flow, starting/stopping it, and
upgrading an existing version-controlled process group in place.

HTTP plumbing (timeouts, pool limits, retry on transient errors) is shared
with the Registry client via :pymod:`app.services.http_client`.

NiFi REST base path is ``/nifi-api``.
"""
from __future__ import annotations

import asyncio
from collections import deque
from typing import Any, Optional

import httpx

from app.config import get_settings
from app.models.environment import Environment
from app.services.crypto import decrypt
from app.services.http_client import build_async_client, call_with_retry

NIFI_API = "/nifi-api"


class NiFiError(Exception):
    """Raised when NiFi returns an error response or cannot be reached."""


class NiFiClient:
    """Async wrapper around the NiFi REST API."""

    def __init__(self, env: Environment):
        self.env = env
        self.base_url = env.nifi_url.rstrip("/")
        self._token: Optional[str] = None
        self._client = build_async_client(env)

    async def __aenter__(self) -> "NiFiClient":
        await self._authenticate()
        return self

    async def __aexit__(self, *exc: Any) -> None:
        await self._client.aclose()

    # ------------------------------------------------------------------ auth

    async def _authenticate(self) -> None:
        """Trade configured user/pass for a JWT; anonymous NiFi just no-ops."""
        password = decrypt(self.env.encrypted_password)
        if not (self.env.username and password):
            return
        url = f"{self.base_url}{NIFI_API}/access/token"
        try:
            resp = await self._client.post(
                url,
                data={"username": self.env.username, "password": password},
                headers={"Content-Type": "application/x-www-form-urlencoded"},
            )
            if resp.status_code == 201:
                self._token = resp.text.strip()
        except httpx.HTTPError:
            self._token = None

    def _headers(self, json: bool = False) -> dict[str, str]:
        h = {"Accept": "application/json"}
        if json:
            h["Content-Type"] = "application/json"
        if self._token:
            h["Authorization"] = f"Bearer {self._token}"
        return h

    # --------------------------------------------------------------- transport

    async def _request(self, method: str, path: str, **kwargs: Any) -> Any:
        """Issue a single HTTP request and normalise transport/HTTP errors.

        Idempotent verbs (GET / HEAD / OPTIONS) automatically retry transient
        network failures via :func:`call_with_retry`; all other verbs go
        through once so we never re-execute a write.
        """
        url = f"{self.base_url}{path}"

        async def _do() -> httpx.Response:
            return await self._client.request(method, url, **kwargs)

        try:
            if method.upper() in {"GET", "HEAD", "OPTIONS"}:
                resp = await call_with_retry(_do)
            else:
                resp = await _do()
        except httpx.HTTPError as exc:
            raise NiFiError(f"Cannot reach NiFi ({self.base_url}): {exc}") from exc

        if resp.status_code >= 400:
            raise NiFiError(f"{method} {path} → {resp.status_code} {resp.text[:200]}")
        return resp.json() if resp.content else {}

    # ----------------------------------------------------------------- queries

    async def ping(self) -> bool:
        """Return True if the NiFi API answers at all (any <500)."""
        try:
            resp = await self._client.get(
                f"{self.base_url}{NIFI_API}/flow/about", headers=self._headers()
            )
            return resp.status_code < 500
        except httpx.HTTPError:
            return False

    async def about(self) -> dict[str, Any]:
        return await self._request("GET", f"{NIFI_API}/flow/about", headers=self._headers())

    async def root_process_group_id(self) -> str:
        data = await self._request(
            "GET", f"{NIFI_API}/flow/process-groups/root", headers=self._headers()
        )
        return data.get("processGroupFlow", {}).get("id", "root")

    async def list_registry_clients(self) -> list[dict[str, Any]]:
        data = await self._request(
            "GET", f"{NIFI_API}/controller/registry-clients", headers=self._headers()
        )
        return data.get("registries", [])

    async def find_registry_client_for_url(self, registry_url: str) -> Optional[str]:
        """Return the NiFi-side registry-client id whose URL matches the target.

        NiFi stores the registry URL on either ``component.properties.url`` (newer
        versions) or ``component.uri`` (older), so we check both. Match is
        tolerant of trailing slashes and case.
        """
        clean = registry_url.rstrip("/").lower()
        for entry in await self.list_registry_clients():
            component = entry.get("component", {}) or {}
            properties = component.get("properties", {}) or {}
            url = (properties.get("url") or component.get("uri") or "").rstrip("/").lower()
            if url and (url == clean or clean.startswith(url) or url.startswith(clean)):
                return component.get("id")
        return None

    # ------------------------------------------------------------------ writes

    async def import_versioned_pg(
        self,
        parent_pg_id: str,
        registry_client_id: str,
        bucket_id: str,
        flow_id: str,
        version: int,
        position_x: float = 100.0,
        position_y: float = 100.0,
    ) -> dict[str, Any]:
        """Create a process group on the canvas from a registry flow version."""
        payload = {
            "revision": {"version": 0},
            "component": {
                "position": {"x": position_x, "y": position_y},
                "versionControlInformation": {
                    "registryId": registry_client_id,
                    "bucketId": bucket_id,
                    "flowId": flow_id,
                    "version": version,
                },
            },
        }
        return await self._request(
            "POST",
            f"{NIFI_API}/process-groups/{parent_pg_id}/process-groups",
            headers=self._headers(json=True),
            json=payload,
        )

    async def set_process_group_state(self, pg_id: str, state: str) -> dict[str, Any]:
        """Start or stop every component in a process group.

        ``state`` is one of ``RUNNING`` or ``STOPPED``.
        """
        payload = {"id": pg_id, "state": state, "disconnectedNodeAcknowledged": False}
        return await self._request(
            "PUT",
            f"{NIFI_API}/flow/process-groups/{pg_id}",
            headers=self._headers(json=True),
            json=payload,
        )

    async def delete_process_group(self, pg_id: str, version: int = 0) -> None:
        await self._request(
            "DELETE",
            f"{NIFI_API}/process-groups/{pg_id}?version={version}",
            headers=self._headers(),
        )

    # ------------------------------------------------------- upgrade helpers

    async def find_versioned_pg(
        self, bucket_id: str, flow_id: str
    ) -> Optional[dict[str, Any]]:
        """BFS-walk the canvas and return the first process group whose
        version-control wiring matches the given ``(bucket_id, flow_id)``.

        Returns ``None`` if no matching PG exists, else a flat dict::

            {
              "id":               "<pg id>",
              "parent_id":        "<parent pg id>",
              "revision_version": <int — used as concurrency token>,
              "current_version":  <int — registry version currently deployed>,
              "registry_id":      "<NiFi registry-client id>",
              "name":             "<pg name>",
            }

        The walk is bounded by ``settings.deploy_canvas_walk_cap`` to stop
        misconfigured canvases from running away.
        """
        s = get_settings()
        cap = max(1, s.deploy_canvas_walk_cap)
        root = await self.root_process_group_id()
        queue: deque[str] = deque([root])
        seen: set[str] = set()
        visited = 0

        while queue and visited < cap:
            pg_id = queue.popleft()
            if pg_id in seen:
                continue
            seen.add(pg_id)
            visited += 1

            try:
                data = await self._request(
                    "GET",
                    f"{NIFI_API}/flow/process-groups/{pg_id}",
                    headers=self._headers(),
                )
            except NiFiError:
                # An individual sub-group might 404 if it was deleted mid-walk;
                # keep traversing the rest of the canvas rather than aborting.
                continue

            flow = (data.get("processGroupFlow", {}) or {}).get("flow", {}) or {}
            for child in flow.get("processGroups", []) or []:
                component = child.get("component", {}) or {}
                vci = component.get("versionControlInformation") or {}
                child_id = component.get("id")
                if vci.get("bucketId") == bucket_id and vci.get("flowId") == flow_id:
                    return {
                        "id": child_id,
                        "parent_id": pg_id,
                        "revision_version": (child.get("revision") or {}).get("version", 0),
                        "current_version": vci.get("version"),
                        "registry_id": vci.get("registryId"),
                        "name": component.get("name") or "",
                    }
                if child_id:
                    queue.append(child_id)

        return None

    async def submit_update_request(
        self,
        pg_id: str,
        pg_revision_version: int,
        registry_id: str,
        bucket_id: str,
        flow_id: str,
        new_version: int,
    ) -> dict[str, Any]:
        """Ask NiFi to switch a version-controlled PG to ``new_version``.

        The PG must be **stopped** before this call — NiFi rejects updates on
        running components. Returns the async request envelope; poll its
        completion with :py:meth:`wait_for_update_request`.
        """
        payload = {
            "processGroupRevision": {"version": pg_revision_version},
            "versionControlInformation": {
                "groupId": pg_id,
                "registryId": registry_id,
                "bucketId": bucket_id,
                "flowId": flow_id,
                "version": new_version,
            },
            "disconnectedNodeAcknowledged": False,
        }
        return await self._request(
            "POST",
            f"{NIFI_API}/versions/update-requests/process-groups/{pg_id}",
            headers=self._headers(json=True),
            json=payload,
        )

    async def get_update_request(self, request_id: str) -> dict[str, Any]:
        return await self._request(
            "GET",
            f"{NIFI_API}/versions/update-requests/{request_id}",
            headers=self._headers(),
        )

    async def delete_update_request(self, request_id: str) -> None:
        """Best-effort cleanup; NiFi auto-reaps these, so failures are non-fatal."""
        try:
            await self._request(
                "DELETE",
                f"{NIFI_API}/versions/update-requests/{request_id}",
                headers=self._headers(),
            )
        except NiFiError:
            pass

    async def wait_for_update_request(
        self,
        request_id: str,
        timeout: Optional[float] = None,
        poll_interval: Optional[float] = None,
    ) -> dict[str, Any]:
        """Block until the update request completes or ``timeout`` elapses.

        When ``timeout`` / ``poll_interval`` are ``None`` (the default) the
        values come from :class:`Settings` (``deploy_update_timeout`` and
        ``deploy_update_poll_interval``), so operators can tune them per-deploy
        without touching code.
        """
        s = get_settings()
        budget = float(timeout if timeout is not None else s.deploy_update_timeout)
        every = float(poll_interval if poll_interval is not None else s.deploy_update_poll_interval)

        loop = asyncio.get_event_loop()
        deadline = loop.time() + budget
        while True:
            envelope = await self.get_update_request(request_id)
            req = envelope.get("request") or {}
            if req.get("complete"):
                if req.get("failureReason"):
                    raise NiFiError(f"Update failed: {req['failureReason']}")
                return req
            if loop.time() >= deadline:
                raise NiFiError(
                    f"Timed out after {budget:.0f}s waiting for update request {request_id}"
                )
            await asyncio.sleep(every)
