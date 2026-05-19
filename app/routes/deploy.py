"""Deployment wizard endpoints (HTMX fragments + form submit).

Serves the four-step wizard at ``/api/deploy/...`` — bucket and flow pickers
for source and target, plus the ``/run`` endpoint that performs the actual
batched deployment.
"""
from __future__ import annotations

from typing import Optional

from fastapi import APIRouter, Depends, Form, HTTPException, Request
from fastapi.responses import HTMLResponse
from sqlmodel import Session, select

from app.database import get_session
from app.models.deployment import DeploymentLog
from app.models.environment import Environment
from app.routes.deps import error_fragment, get_env, templates
from app.services.deployment import DeploymentOrchestrator, FlowSpec
from app.services.registry_client import RegistryClient, RegistryError, sort_versions_desc

router = APIRouter(prefix="/api/deploy", tags=["deploy"])


@router.get("/source/{env_id}/buckets", response_class=HTMLResponse)
async def source_buckets(request: Request, env: Environment = Depends(get_env)):
    try:
        async with RegistryClient(env) as reg:
            buckets = await reg.list_buckets()
    except RegistryError as exc:
        return error_fragment(str(exc))
    return templates.TemplateResponse(
        "deploy/_source_buckets.html",
        {"request": request, "env": env, "buckets": buckets},
    )


@router.get("/source/{env_id}/buckets/{bucket_id}/flows", response_class=HTMLResponse)
async def source_flows(
    bucket_id: str,
    request: Request,
    env: Environment = Depends(get_env),
):
    try:
        async with RegistryClient(env) as reg:
            flows = await reg.list_flows(bucket_id)
    except RegistryError as exc:
        return error_fragment(str(exc))
    return templates.TemplateResponse(
        "deploy/_source_flows.html",
        {"request": request, "env": env, "bucket_id": bucket_id, "flows": flows},
    )


@router.get(
    "/source/{env_id}/buckets/{bucket_id}/flows/{flow_id}/versions",
    response_class=HTMLResponse,
)
async def source_versions(
    bucket_id: str,
    flow_id: str,
    request: Request,
    env: Environment = Depends(get_env),
):
    try:
        async with RegistryClient(env) as reg:
            versions = await reg.list_versions(bucket_id, flow_id)
            flow = await reg.get_flow(bucket_id, flow_id)
    except RegistryError as exc:
        return error_fragment(str(exc))
    return templates.TemplateResponse(
        "deploy/_source_versions.html",
        {
            "request": request,
            "env": env,
            "bucket_id": bucket_id,
            "flow_id": flow_id,
            "flow": flow,
            "versions": sort_versions_desc(versions),
        },
    )


@router.get("/target/{env_id}/buckets", response_class=HTMLResponse)
async def target_buckets(request: Request, env: Environment = Depends(get_env)):
    try:
        async with RegistryClient(env) as reg:
            buckets = await reg.list_buckets()
    except RegistryError as exc:
        return error_fragment(str(exc))
    return templates.TemplateResponse(
        "deploy/_target_buckets.html",
        {"request": request, "env": env, "buckets": buckets},
    )


@router.post("/run", response_class=HTMLResponse)
async def run_deployment(
    request: Request,
    session: Session = Depends(get_session),
    source_env_id: int = Form(...),
    target_env_id: int = Form(...),
    bucket_id: str = Form(...),
    flows: list[str] = Form(...),  # repeated "<flow_id>:<version>" entries
    target_bucket_name: str = Form(...),
    dry_run: Optional[str] = Form(None),
    deploy_to_canvas: Optional[str] = Form(None),
    start_after_deploy: Optional[str] = Form(None),
):
    """Run a batched deployment. Returns the result fragment with per-flow logs."""
    source = session.get(Environment, source_env_id)
    target = session.get(Environment, target_env_id)
    if not source or not target:
        raise HTTPException(404, "Source or target environment not found")
    if source.id == target.id:
        return error_fragment("Source and target environments must differ.")

    specs: list[FlowSpec] = []
    for raw in flows:
        flow_id, _, version_str = raw.partition(":")
        if not flow_id or not version_str.isdigit():
            return error_fragment(f"Malformed flow spec: <code>{raw}</code>")
        specs.append(FlowSpec(flow_id=flow_id, version=int(version_str)))

    if not specs:
        return error_fragment("Select at least one flow to deploy.")

    orchestrator = DeploymentOrchestrator(session)
    deployments = await orchestrator.deploy_batch(
        source_env=source,
        target_env=target,
        bucket_id=bucket_id,
        flows=specs,
        target_bucket_name=target_bucket_name,
        dry_run=bool(dry_run),
        deploy_to_canvas=bool(deploy_to_canvas),
        start_after_deploy=bool(start_after_deploy),
        triggered_by="ui",
    )

    # Load each deployment's logs. (Per-row queries are fine — N is small.)
    logs_by_id: dict[int, list[DeploymentLog]] = {}
    for d in deployments:
        rows = session.exec(
            select(DeploymentLog)
            .where(DeploymentLog.deployment_id == d.id)
            .order_by(DeploymentLog.timestamp)
        ).all()
        logs_by_id[d.id or 0] = rows

    return templates.TemplateResponse(
        "deploy/_result.html",
        {
            "request": request,
            "deployments": deployments,
            "logs_by_id": logs_by_id,
        },
    )
