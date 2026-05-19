"""HTMX endpoints that surface NiFi Registry contents (buckets / flows / versions / diffs)."""
from __future__ import annotations

from fastapi import APIRouter, Depends, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse

from app.models.environment import Environment
from app.routes.deps import error_fragment, get_env, templates
from app.services.compare import diff_snapshots
from app.services.registry_client import RegistryClient, RegistryError, sort_versions_desc

router = APIRouter(prefix="/api/registry", tags=["registry"])


@router.get("/{env_id}/buckets", response_class=HTMLResponse)
async def list_buckets(request: Request, env: Environment = Depends(get_env)):
    try:
        async with RegistryClient(env) as reg:
            buckets = await reg.list_buckets()
    except RegistryError as exc:
        return error_fragment(f"Failed to fetch buckets: {exc}")
    return templates.TemplateResponse(
        "registry/_buckets.html",
        {"request": request, "env": env, "buckets": buckets},
    )


@router.get("/{env_id}/buckets/{bucket_id}/flows", response_class=HTMLResponse)
async def list_flows(
    bucket_id: str,
    request: Request,
    env: Environment = Depends(get_env),
    q: str = Query("", description="Filter by flow name"),
):
    try:
        async with RegistryClient(env) as reg:
            flows = await reg.list_flows(bucket_id)
    except RegistryError as exc:
        return error_fragment(f"Failed to fetch flows: {exc}")
    if q:
        ql = q.lower()
        flows = [f for f in flows if ql in (f.get("name") or "").lower()]
    return templates.TemplateResponse(
        "registry/_flows.html",
        {"request": request, "env": env, "bucket_id": bucket_id, "flows": flows, "q": q},
    )


@router.get(
    "/{env_id}/buckets/{bucket_id}/flows/{flow_id}/versions",
    response_class=HTMLResponse,
)
async def list_versions(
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
        return error_fragment(f"Failed to fetch versions: {exc}")
    return templates.TemplateResponse(
        "registry/_versions.html",
        {
            "request": request,
            "env": env,
            "bucket_id": bucket_id,
            "flow_id": flow_id,
            "flow": flow,
            "versions": sort_versions_desc(versions),
        },
    )


@router.get(
    "/{env_id}/buckets/{bucket_id}/flows/{flow_id}/versions/{version}",
    response_class=HTMLResponse,
)
async def version_detail(
    bucket_id: str,
    flow_id: str,
    version: int,
    request: Request,
    env: Environment = Depends(get_env),
):
    try:
        async with RegistryClient(env) as reg:
            snapshot = await reg.get_snapshot(bucket_id, flow_id, version)
    except RegistryError as exc:
        return error_fragment(f"Failed to fetch version: {exc}")
    meta = snapshot.get("snapshotMetadata", {})
    contents = snapshot.get("flowContents", {})
    counts = {
        "processors": _walk_count(contents, "processors"),
        "connections": _walk_count(contents, "connections"),
        "processGroups": _walk_count(contents, "processGroups"),
        "controllerServices": _walk_count(contents, "controllerServices"),
    }
    return templates.TemplateResponse(
        "registry/_version_detail.html",
        {
            "request": request,
            "env": env,
            "bucket_id": bucket_id,
            "flow_id": flow_id,
            "version": version,
            "meta": meta,
            "counts": counts,
            "flow": snapshot.get("flow", {}),
        },
    )


def _walk_count(group: dict, key: str) -> int:
    """Recursively count ``key``-children in a snapshot's flowContents tree."""
    total = len(group.get(key, []) or [])
    for child in group.get("processGroups", []) or []:
        total += _walk_count(child, key)
    return total


@router.get(
    "/{env_id}/buckets/{bucket_id}/flows/{flow_id}/diff",
    response_class=HTMLResponse,
)
async def diff_versions(
    bucket_id: str,
    flow_id: str,
    request: Request,
    a: int = Query(..., description="Earlier version"),
    b: int = Query(..., description="Later version"),
    env: Environment = Depends(get_env),
):
    try:
        async with RegistryClient(env) as reg:
            snap_a = await reg.get_snapshot(bucket_id, flow_id, a)
            snap_b = await reg.get_snapshot(bucket_id, flow_id, b)
    except RegistryError as exc:
        return error_fragment(f"Compare failed: {exc}")
    diff = diff_snapshots(snap_a, snap_b)
    return templates.TemplateResponse(
        "registry/_diff.html",
        {"request": request, "a": a, "b": b, "diff": diff},
    )


@router.get("/{env_id}/about")
async def about(env: Environment = Depends(get_env)):
    async with RegistryClient(env) as reg:
        ok = await reg.ping()
    return JSONResponse({"ok": ok})
