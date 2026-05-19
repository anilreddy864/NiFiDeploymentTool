"""Deployment orchestrator: deploy a flow version from one env to another.

The orchestrator is the heart of the application. A single ``deploy()`` call:

1. Pulls a flow snapshot from the **source** registry.
2. Resolves the target registry. Three outcomes:
   * **Same registry as source** — skip the upload entirely and reuse the
     source bucket/flow/version when pointing the target canvas.
   * **Reuse path** — a previous run already pushed this source version into
     the target registry (recognised via the configurable marker comment);
     reuse that existing target version.
   * **Push path** — push the snapshot as a brand-new version in the target
     registry.
3. Optionally updates the **target** NiFi canvas — either by upgrading an
   existing version-controlled process group **in place** or by importing a
   brand-new one.
4. Optionally starts the resulting process group.

Every step is captured as a row in ``deployment_logs`` so the UI can show a
full audit trail, and the ``Deployment`` row records enough state to perform
a precise rollback later (delete-the-PG vs revert-to-previous-version).

Performance / correctness notes
-------------------------------
* All numeric fields coming from NiFi/Registry are coerced via
  :func:`app.services.http_client.coerce_int` — those APIs are inconsistent
  about whether ``version`` is a JSON number or string.
* Log lines are queued and flushed in small batches; one ``commit()`` per
  log line was a measurable hot-spot on SQLite under WAL.
* ``find_registry_client_for_url`` is cached per-orchestrator-run so a batch
  deployment of N flows only hits NiFi's controller endpoint once.
"""
from __future__ import annotations

import re
import uuid
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Optional

from sqlmodel import Session, select

from app.config import get_settings
from app.models.deployment import Deployment, DeploymentLog, DeploymentStatus
from app.models.environment import Environment
from app.services.http_client import coerce_int
from app.services.nifi_client import NiFiClient, NiFiError
from app.services.registry_client import RegistryClient, RegistryError


@dataclass(frozen=True)
class FlowSpec:
    """One flow to include in a batched deployment."""

    flow_id: str
    version: int
    flow_name: Optional[str] = None  # surface name for the UI before resolve


class DeploymentOrchestrator:
    """Run a deployment start-to-finish and persist logs.

    A single ``DeploymentOrchestrator`` owns one DB session and may run one
    or many deployments (sequentially); some inexpensive lookups are cached
    on the instance for the duration of a batch.
    """

    def __init__(self, session: Session) -> None:
        self.session = session
        # Cache: registry_url → NiFi-side registry-client id. Reused across the
        # flows of a batch so we don't re-walk /controller/registry-clients for
        # every flow. Reset to {} when a fresh orchestrator is constructed.
        self._reg_client_cache: dict[str, Optional[str]] = {}
        # Pending log lines flushed in batches; see :py:meth:`_log` / ``_flush_logs``.
        self._pending_logs: list[DeploymentLog] = []
        self._log_flush_threshold = 4

    # ------------------------------------------------------------ logging

    def _log(self, deployment: Deployment, level: str, msg: str) -> None:
        """Queue a log entry; flushed in batches for write efficiency."""
        self._pending_logs.append(
            DeploymentLog(deployment_id=deployment.id or 0, level=level, message=msg)
        )
        if level == "ERROR" or len(self._pending_logs) >= self._log_flush_threshold:
            self._flush_logs()

    def _flush_logs(self) -> None:
        if not self._pending_logs:
            return
        self.session.add_all(self._pending_logs)
        self.session.commit()
        self._pending_logs.clear()

    # --------------------------------------------------------- target lookup

    async def _ensure_target_bucket(
        self,
        registry: RegistryClient,
        target_bucket_name: str,
    ) -> dict[str, Any]:
        """Find a bucket by name on the target registry. Does NOT create one;
        users explicitly pick a bucket in the wizard and we want bad input to
        surface clearly rather than auto-create empty buckets.
        """
        buckets = await registry.list_buckets()
        for b in buckets:
            if b.get("name", "").lower() == target_bucket_name.lower():
                return b
        raise RegistryError(
            f"Target bucket '{target_bucket_name}' not found in target registry. "
            "Create it first or pick an existing bucket."
        )

    async def _find_target_flow(
        self,
        registry: RegistryClient,
        bucket_id: str,
        flow_name: str,
    ) -> Optional[dict[str, Any]]:
        """Look up a flow in the target bucket by name — does NOT create it."""
        flows = await registry.list_flows(bucket_id)
        needle = flow_name.lower()
        for f in flows:
            if f.get("name", "").lower() == needle:
                return f
        return None

    async def _ensure_target_flow(
        self,
        registry: RegistryClient,
        bucket_id: str,
        flow_name: str,
        description: str,
    ) -> dict[str, Any]:
        existing = await self._find_target_flow(registry, bucket_id, flow_name)
        if existing:
            return existing
        return await registry.create_flow(bucket_id, flow_name, description)

    async def _find_matching_target_version(
        self,
        registry: RegistryClient,
        bucket_id: str,
        flow_id: str,
        source_version: int,
    ) -> Optional[int]:
        """Return the highest target-registry version whose ``comments`` field
        identifies it as a previous deployment of ``source_version``.

        Recognition uses the configurable marker regex
        (``settings.deploy_marker_regex``, with ``{version}`` substituted at
        runtime). Returns ``None`` when no match exists; callers should then
        fall back to pushing a fresh registry version.
        """
        settings = get_settings()
        try:
            pattern = settings.deploy_marker_regex.format(version=source_version)
        except (KeyError, IndexError):
            # Operator-supplied regex without a {version} placeholder; treat
            # the configured string as a literal so we still recognise it.
            pattern = re.escape(settings.deploy_marker_regex)
        marker = re.compile(pattern, re.IGNORECASE)

        matches: list[int] = []
        for v in await registry.list_versions(bucket_id, flow_id):
            if not marker.search(v.get("comments") or ""):
                continue
            vn = coerce_int(v.get("version"), default=-1)
            if vn >= 0:
                matches.append(vn)
        return max(matches) if matches else None

    # ---------------------------------------------------- environment helpers

    @staticmethod
    def _normalise_registry_url(url: str) -> str:
        """Canonical form used to decide whether two envs share a registry."""
        return (url or "").strip().rstrip("/").lower()

    @classmethod
    def _same_registry(cls, source: Environment, target: Environment) -> bool:
        """True if ``source`` and ``target`` point at the same NiFi Registry.

        Comparison is tolerant of trailing slashes and case. Different
        credentials on the same URL still count as the same registry — the
        deployment only needs read access to the source bucket/flow, which we
        already have via the source env.
        """
        return (
            cls._normalise_registry_url(source.registry_url)
            == cls._normalise_registry_url(target.registry_url)
            and bool(cls._normalise_registry_url(source.registry_url))
        )

    # ---------------------------------------------------- NiFi lookups (cached)

    async def _registry_client_id(self, nifi: NiFiClient, registry_url: str) -> Optional[str]:
        """Cached wrapper around :py:meth:`NiFiClient.find_registry_client_for_url`.

        Cached per orchestrator so a batch deployment only resolves the
        NiFi-side registry client once.
        """
        if registry_url in self._reg_client_cache:
            return self._reg_client_cache[registry_url]
        value = await nifi.find_registry_client_for_url(registry_url)
        self._reg_client_cache[registry_url] = value
        return value

    # ----------------------------------------------------------------- run

    async def deploy(
        self,
        source_env: Environment,
        target_env: Environment,
        bucket_id: str,
        flow_id: str,
        version: int,
        target_bucket_name: str,
        target_flow_name: Optional[str] = None,
        dry_run: bool = False,
        deploy_to_canvas: bool = False,
        start_after_deploy: bool = False,
        triggered_by: str = "ui",
        batch_id: Optional[str] = None,
        batch_size: int = 1,
        batch_index: int = 0,
    ) -> Deployment:
        """Deploy a single flow version. See module docstring for the high-level flow."""
        deployment = Deployment(
            source_env_id=source_env.id or 0,
            target_env_id=target_env.id or 0,
            source_env_name=source_env.name,
            target_env_name=target_env.name,
            bucket_id=bucket_id,
            bucket_name="",
            flow_id=flow_id,
            flow_name=target_flow_name or "",
            source_version=version,
            status=DeploymentStatus.DRY_RUN if dry_run else DeploymentStatus.RUNNING,
            dry_run=dry_run,
            start_after_deploy=start_after_deploy,
            triggered_by=triggered_by,
            batch_id=batch_id,
            batch_size=batch_size,
            batch_index=batch_index,
        )
        self.session.add(deployment)
        self.session.commit()
        self.session.refresh(deployment)

        self._log(deployment, "INFO", f"Deployment started ({source_env.name} → {target_env.name})")

        try:
            # ---- source snapshot ---------------------------------------------
            async with RegistryClient(source_env) as src_reg:
                src_flow = await src_reg.get_flow(bucket_id, flow_id)
                deployment.flow_name = src_flow.get("name", flow_id)
                deployment.bucket_name = src_flow.get("bucketName", "")
                self.session.add(deployment)
                self.session.commit()

                self._log(
                    deployment, "INFO",
                    f"Fetching snapshot for '{deployment.flow_name}' v{version}",
                )
                snapshot = await src_reg.get_snapshot(bucket_id, flow_id, version)

            if dry_run:
                self._log(deployment, "INFO", "Dry-run mode — skipping writes")
                deployment.status = DeploymentStatus.DRY_RUN
                deployment.finished_at = datetime.utcnow()
                self.session.add(deployment)
                self._flush_logs()
                self.session.commit()
                return deployment

            # ---- target registry write (or skip & reuse) ---------------------
            #
            # If the source and target environments share the same NiFi
            # Registry, the flow snapshot is *already* there — uploading it
            # under a new version (or even into a different bucket name) would
            # just duplicate content on the same backend. In that case we
            # point the deployment row at the source bucket/flow/version
            # directly and skip straight to the canvas step.
            if self._same_registry(source_env, target_env):
                if target_bucket_name and target_bucket_name.lower() != (
                    deployment.bucket_name or ""
                ).lower():
                    self._log(
                        deployment, "INFO",
                        f"Source and target share registry "
                        f"({source_env.registry_url}) — ignoring target bucket "
                        f"'{target_bucket_name}' and reusing source bucket "
                        f"'{deployment.bucket_name}'.",
                    )
                else:
                    self._log(
                        deployment, "INFO",
                        f"Source and target share registry "
                        f"({source_env.registry_url}) — skipping registry write; "
                        f"canvas will sync directly to source v{version}.",
                    )
                deployment.target_bucket_id = bucket_id
                deployment.target_flow_id = flow_id
                deployment.target_version = version
                self.session.add(deployment)
                self.session.commit()
                new_version = version
            else:
                new_version = await self._push_to_target_registry(
                    deployment=deployment,
                    target_env=target_env,
                    snapshot=snapshot,
                    src_flow=src_flow,
                    source_version=version,
                    target_bucket_name=target_bucket_name,
                    target_flow_name=target_flow_name,
                )

            # ---- optional canvas deploy --------------------------------------
            if deploy_to_canvas:
                await self._deploy_to_canvas(
                    deployment=deployment,
                    target_env=target_env,
                    new_version=new_version,
                    fallback_version=version,
                    start_after_deploy=start_after_deploy,
                )

            deployment.status = DeploymentStatus.SUCCESS
            deployment.finished_at = datetime.utcnow()
            self.session.add(deployment)
            self.session.commit()
            self._log(deployment, "SUCCESS", "Deployment completed")
            self._flush_logs()
            return deployment

        except (RegistryError, NiFiError) as exc:
            self._fail(deployment, str(exc))
            return deployment
        except Exception as exc:  # pragma: no cover - defensive
            self._fail(deployment, f"Unexpected error: {exc}")
            return deployment

    def _fail(self, deployment: Deployment, message: str) -> None:
        deployment.status = DeploymentStatus.FAILED
        deployment.error_message = message
        deployment.finished_at = datetime.utcnow()
        self.session.add(deployment)
        self._log(deployment, "ERROR", message)  # ERROR forces a flush
        self.session.commit()

    # ---- target registry phase ----------------------------------------------

    async def _push_to_target_registry(
        self,
        deployment: Deployment,
        target_env: Environment,
        snapshot: dict[str, Any],
        src_flow: dict[str, Any],
        source_version: int,
        target_bucket_name: str,
        target_flow_name: Optional[str],
    ) -> int:
        """Resolve the target bucket/flow, then either reuse an existing
        marker-stamped version or push a fresh one. Returns the target-side
        version number the canvas step should sync to.
        """
        target_flow_name_final = target_flow_name or deployment.flow_name
        async with RegistryClient(target_env) as tgt_reg:
            target_bucket = await self._ensure_target_bucket(tgt_reg, target_bucket_name)
            t_bucket_id = target_bucket["identifier"]
            self._log(
                deployment, "INFO",
                f"Target bucket resolved: {target_bucket.get('name')} ({t_bucket_id})",
            )

            # Look up the target flow without creating it yet; existence is
            # what unlocks the reuse path below.
            target_flow = await self._find_target_flow(
                tgt_reg, t_bucket_id, target_flow_name_final
            )
            reuse_target_version: Optional[int] = None
            if target_flow is not None:
                reuse_target_version = await self._find_matching_target_version(
                    tgt_reg, t_bucket_id, target_flow["identifier"], source_version
                )

            if reuse_target_version is not None and target_flow is not None:
                t_flow_id = target_flow["identifier"]
                self._log(
                    deployment, "INFO",
                    f"Target flow resolved: {target_flow.get('name')} ({t_flow_id})",
                )
                self._log(
                    deployment, "INFO",
                    f"Found existing target registry version v{reuse_target_version} "
                    f"previously deployed from source v{source_version} — skipping "
                    f"registry write, will sync canvas to v{reuse_target_version}",
                )
                new_version: int = reuse_target_version
            else:
                if target_flow is None:
                    target_flow = await tgt_reg.create_flow(
                        t_bucket_id,
                        target_flow_name_final,
                        src_flow.get("description", ""),
                    )
                t_flow_id = target_flow["identifier"]
                self._log(
                    deployment, "INFO",
                    f"Target flow resolved: {target_flow.get('name')} ({t_flow_id})",
                )

                new_version_meta = await tgt_reg.create_version(
                    t_bucket_id, t_flow_id, snapshot
                )
                raw_new = (
                    new_version_meta.get("snapshotMetadata", {}).get("version")
                    or new_version_meta.get("version")
                )
                new_version = coerce_int(raw_new, default=source_version)
                self._log(
                    deployment, "SUCCESS",
                    f"Imported as version {new_version} on target registry",
                )

            deployment.target_bucket_id = t_bucket_id
            deployment.target_flow_id = t_flow_id
            deployment.target_version = new_version
            self.session.add(deployment)
            self.session.commit()
            return new_version

    # ---- canvas phase --------------------------------------------------------

    async def _deploy_to_canvas(
        self,
        deployment: Deployment,
        target_env: Environment,
        new_version: int,
        fallback_version: int,
        start_after_deploy: bool,
    ) -> None:
        """Either upgrade an existing version-controlled PG in place, or import
        a fresh one onto the root PG. Records ``was_upgrade`` + ``previous_version``
        on the deployment so rollback can take the right path later.
        """
        async with NiFiClient(target_env) as nifi:
            self._log(deployment, "INFO", "Resolving target NiFi registry client…")
            reg_client_id = await self._registry_client_id(nifi, target_env.registry_url)
            if not reg_client_id:
                raise NiFiError(
                    "No NiFi registry-client points at the target registry. "
                    "Configure one in NiFi → Controller Settings → Registry Clients."
                )

            target_bucket_id = deployment.target_bucket_id or ""
            target_flow_id = deployment.target_flow_id or ""
            desired_version = coerce_int(new_version, default=fallback_version)

            self._log(deployment, "INFO", "Searching canvas for an existing version-controlled PG…")
            existing = await nifi.find_versioned_pg(
                bucket_id=target_bucket_id, flow_id=target_flow_id,
            )

            if existing:
                await self._upgrade_existing_pg(
                    nifi=nifi,
                    deployment=deployment,
                    existing=existing,
                    desired_version=desired_version,
                    reg_client_id=reg_client_id,
                    target_bucket_id=target_bucket_id,
                    target_flow_id=target_flow_id,
                    start_after_deploy=start_after_deploy,
                )
            else:
                await self._import_fresh_pg(
                    nifi=nifi,
                    deployment=deployment,
                    reg_client_id=reg_client_id,
                    target_bucket_id=target_bucket_id,
                    target_flow_id=target_flow_id,
                    desired_version=desired_version,
                    start_after_deploy=start_after_deploy,
                )

    async def _upgrade_existing_pg(
        self,
        nifi: NiFiClient,
        deployment: Deployment,
        existing: dict[str, Any],
        desired_version: int,
        reg_client_id: str,
        target_bucket_id: str,
        target_flow_id: str,
        start_after_deploy: bool,
    ) -> None:
        pg_id = existing["id"]
        previous_version = coerce_int(existing.get("current_version"), default=-1)
        previous_version = previous_version if previous_version >= 0 else None

        deployment.process_group_id = pg_id
        deployment.parent_pg_id = existing.get("parent_id")
        deployment.was_upgrade = True
        deployment.previous_version = previous_version
        self.session.add(deployment)
        self.session.commit()

        self._log(
            deployment, "INFO",
            f"Found existing PG '{existing.get('name') or pg_id}' "
            f"(currently v{previous_version}); syncing to v{desired_version}",
        )

        if previous_version == desired_version:
            self._log(
                deployment, "INFO",
                "Existing PG is already at the requested version — no change needed.",
            )
        else:
            # PG must be stopped before NiFi accepts a version change.
            self._log(deployment, "INFO", "Stopping process group before update…")
            try:
                await nifi.set_process_group_state(pg_id, "STOPPED")
            except NiFiError as stop_err:
                self._log(
                    deployment, "INFO",
                    f"Stop returned {stop_err} — continuing (may already be stopped).",
                )

            update_envelope = await nifi.submit_update_request(
                pg_id=pg_id,
                pg_revision_version=existing["revision_version"],
                registry_id=existing.get("registry_id") or reg_client_id,
                bucket_id=target_bucket_id,
                flow_id=target_flow_id,
                new_version=desired_version,
            )
            request_id = (update_envelope.get("request") or {}).get("requestId")
            if not request_id:
                raise NiFiError("NiFi did not return an update-request id")

            self._log(
                deployment, "INFO",
                f"Update request {request_id} submitted; waiting for completion…",
            )
            try:
                await nifi.wait_for_update_request(request_id)
                direction = (
                    "reverted"
                    if previous_version is not None and desired_version < previous_version
                    else "upgraded"
                )
                self._log(
                    deployment, "SUCCESS",
                    f"Process group {direction} from v{previous_version} → v{desired_version}",
                )
            finally:
                await nifi.delete_update_request(request_id)

        if start_after_deploy:
            self._log(deployment, "INFO", "Starting process group…")
            await nifi.set_process_group_state(pg_id, "RUNNING")
            self._log(deployment, "SUCCESS", "Process group started")

    async def _import_fresh_pg(
        self,
        nifi: NiFiClient,
        deployment: Deployment,
        reg_client_id: str,
        target_bucket_id: str,
        target_flow_id: str,
        desired_version: int,
        start_after_deploy: bool,
    ) -> None:
        parent_pg = await nifi.root_process_group_id()
        deployment.parent_pg_id = parent_pg
        self._log(
            deployment, "INFO",
            f"No existing PG found — deploying fresh onto root PG {parent_pg}",
        )

        result = await nifi.import_versioned_pg(
            parent_pg_id=parent_pg,
            registry_client_id=reg_client_id,
            bucket_id=target_bucket_id,
            flow_id=target_flow_id,
            version=desired_version,
        )
        pg_id = result.get("component", {}).get("id")
        deployment.process_group_id = pg_id
        self.session.add(deployment)
        self.session.commit()
        self._log(deployment, "SUCCESS", f"Process group created: {pg_id}")

        if start_after_deploy and pg_id:
            self._log(deployment, "INFO", "Starting process group…")
            await nifi.set_process_group_state(pg_id, "RUNNING")
            self._log(deployment, "SUCCESS", "Process group started")

    # ---------------------------------------------------------------- batch

    async def deploy_batch(
        self,
        source_env: Environment,
        target_env: Environment,
        bucket_id: str,
        flows: Iterable[FlowSpec],
        target_bucket_name: str,
        dry_run: bool = False,
        deploy_to_canvas: bool = False,
        start_after_deploy: bool = False,
        triggered_by: str = "ui",
    ) -> list[Deployment]:
        """Deploy several flows from one bucket as a single batched action.

        Each ``FlowSpec`` becomes its own ``Deployment`` row sharing a
        ``batch_id``. Runs sequentially so canvas writes don't collide; a
        single failure does NOT abort the rest of the batch — every flow gets
        its own success/failure record.
        """
        items = list(flows)
        if not items:
            raise ValueError("deploy_batch called with an empty flow list")

        batch_id = uuid.uuid4().hex
        results: list[Deployment] = []
        for idx, spec in enumerate(items):
            deployment = await self.deploy(
                source_env=source_env,
                target_env=target_env,
                bucket_id=bucket_id,
                flow_id=spec.flow_id,
                version=spec.version,
                target_bucket_name=target_bucket_name,
                target_flow_name=None,  # keep source flow name on target
                dry_run=dry_run,
                deploy_to_canvas=deploy_to_canvas,
                start_after_deploy=start_after_deploy,
                triggered_by=triggered_by,
                batch_id=batch_id,
                batch_size=len(items),
                batch_index=idx,
            )
            results.append(deployment)
        return results

    # ------------------------------------------------------------- rollback

    async def rollback(self, deployment_id: int) -> Deployment:
        """Undo a previously-applied deployment.

        Behaviour depends on what the deployment did:
          * ``was_upgrade=True`` → revert the same PG back to ``previous_version``.
          * Otherwise (fresh import) → stop and delete the imported PG.

        Calling rollback on a dry-run or already-rolled-back deployment is a
        no-op that just stamps the row.
        """
        deployment = self.session.get(Deployment, deployment_id)
        if not deployment:
            raise ValueError(f"Deployment {deployment_id} not found")

        target = self.session.exec(
            select(Environment).where(Environment.id == deployment.target_env_id)
        ).first()
        if not target:
            raise ValueError("Target environment no longer exists")

        if not deployment.process_group_id:
            deployment.status = DeploymentStatus.ROLLED_BACK
            self.session.add(deployment)
            self.session.commit()
            self._log(deployment, "INFO", "Nothing to rollback on canvas — marked rolled back")
            self._flush_logs()
            return deployment

        try:
            async with NiFiClient(target) as nifi:
                if deployment.was_upgrade and deployment.previous_version is not None:
                    await self._rollback_upgrade(nifi, deployment, target)
                else:
                    await self._rollback_fresh_import(nifi, deployment)
            deployment.status = DeploymentStatus.ROLLED_BACK
            self.session.add(deployment)
            self.session.commit()
            self._log(deployment, "SUCCESS", "Rollback complete")
            self._flush_logs()
        except NiFiError as exc:
            self._log(deployment, "ERROR", f"Rollback failed: {exc}")
            raise
        return deployment

    async def _rollback_fresh_import(
        self, nifi: NiFiClient, deployment: Deployment
    ) -> None:
        pg_id = deployment.process_group_id or ""
        self._log(deployment, "INFO", f"Stopping PG {pg_id}")
        try:
            await nifi.set_process_group_state(pg_id, "STOPPED")
        except NiFiError:
            pass
        self._log(deployment, "INFO", "Deleting process group")
        await nifi.delete_process_group(pg_id)

    async def _rollback_upgrade(
        self,
        nifi: NiFiClient,
        deployment: Deployment,
        target: Environment,
    ) -> None:
        pg_id = deployment.process_group_id or ""
        previous_version = coerce_int(deployment.previous_version, default=0)
        self._log(
            deployment, "INFO",
            f"Rolling PG {pg_id} back from v{deployment.target_version} → v{previous_version}",
        )

        reg_client_id = await self._registry_client_id(nifi, target.registry_url)
        if not reg_client_id:
            raise NiFiError(
                "No NiFi registry-client points at the target registry — cannot roll back upgrade."
            )

        current = await nifi.find_versioned_pg(
            bucket_id=deployment.target_bucket_id or "",
            flow_id=deployment.target_flow_id or "",
        )
        if not current or current.get("id") != pg_id:
            raise NiFiError("The upgraded process group could not be located on the canvas anymore.")

        try:
            await nifi.set_process_group_state(pg_id, "STOPPED")
        except NiFiError:
            pass

        update_envelope = await nifi.submit_update_request(
            pg_id=pg_id,
            pg_revision_version=current["revision_version"],
            registry_id=current.get("registry_id") or reg_client_id,
            bucket_id=deployment.target_bucket_id or "",
            flow_id=deployment.target_flow_id or "",
            new_version=previous_version,
        )
        request_id = (update_envelope.get("request") or {}).get("requestId")
        if not request_id:
            raise NiFiError("NiFi did not return an update-request id for rollback")
        try:
            await nifi.wait_for_update_request(request_id)
        finally:
            await nifi.delete_update_request(request_id)
