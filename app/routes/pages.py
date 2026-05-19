"""HTML page routes (rendered with Jinja2 + Tailwind).

These endpoints are pure "page shells" — every interactive table or list is
populated by HTMX fragments served from the ``/api/...`` routers.
"""
from __future__ import annotations

from fastapi import APIRouter, Depends, Request
from fastapi.responses import HTMLResponse
from sqlalchemy import func
from sqlmodel import Session, desc, select

from app.config import get_settings
from app.database import get_session
from app.models.deployment import Deployment, DeploymentStatus
from app.models.environment import Environment
from app.routes.deps import templates

router = APIRouter()


def _scalar(session: Session, stmt) -> int:
    """Return a single COUNT(*) result as a plain int, regardless of driver shape."""
    row = session.exec(stmt).first()
    if row is None:
        return 0
    return row[0] if isinstance(row, tuple) else int(row)


def _deployment_status_counts(session: Session) -> dict[str, int]:
    """One round-trip group-by giving us {status: count} for every status."""
    rows = session.exec(
        select(Deployment.status, func.count())
        .select_from(Deployment)
        .group_by(Deployment.status)
    ).all()
    out: dict[str, int] = {}
    for row in rows:
        if isinstance(row, tuple):
            status, count = row
        else:  # pragma: no cover - belt & braces, depends on SQLModel version
            status, count = row[0], row[1]
        key = status.value if hasattr(status, "value") else str(status)
        out[key] = int(count)
    return out


@router.get("/", response_class=HTMLResponse)
def dashboard(request: Request, session: Session = Depends(get_session)):
    settings = get_settings()
    envs = session.exec(
        select(Environment).order_by(Environment.tier, Environment.name)
    ).all()
    recent = session.exec(
        select(Deployment)
        .order_by(desc(Deployment.started_at))
        .limit(settings.dashboard_recent_limit)
    ).all()
    status_counts = _deployment_status_counts(session)
    totals = {
        "envs": len(envs),
        "deploys": sum(status_counts.values()),
        "success": status_counts.get(DeploymentStatus.SUCCESS.value, 0),
        "failed": status_counts.get(DeploymentStatus.FAILED.value, 0),
    }
    return templates.TemplateResponse(
        "dashboard.html",
        {
            "request": request,
            "active": "dashboard",
            "envs": envs,
            "recent": recent,
            "totals": totals,
        },
    )


@router.get("/environments", response_class=HTMLResponse)
def environments_page(request: Request, session: Session = Depends(get_session)):
    envs = session.exec(select(Environment).order_by(Environment.tier, Environment.name)).all()
    return templates.TemplateResponse(
        "environments/index.html",
        {"request": request, "active": "environments", "envs": envs},
    )


@router.get("/registry", response_class=HTMLResponse)
def registry_page(request: Request, session: Session = Depends(get_session)):
    envs = session.exec(select(Environment).order_by(Environment.tier, Environment.name)).all()
    return templates.TemplateResponse(
        "registry/index.html",
        {"request": request, "active": "registry", "envs": envs},
    )


@router.get("/deploy", response_class=HTMLResponse)
def deploy_page(request: Request, session: Session = Depends(get_session)):
    envs = session.exec(select(Environment).order_by(Environment.tier, Environment.name)).all()
    envs_json = [{"id": e.id, "name": e.name, "tier": e.tier} for e in envs]
    return templates.TemplateResponse(
        "deploy/index.html",
        {"request": request, "active": "deploy", "envs": envs, "envs_json": envs_json},
    )


@router.get("/history", response_class=HTMLResponse)
def history_page(request: Request, session: Session = Depends(get_session)):
    settings = get_settings()
    deployments = session.exec(
        select(Deployment)
        .order_by(desc(Deployment.started_at))
        .limit(settings.history_page_limit)
    ).all()
    return templates.TemplateResponse(
        "history/index.html",
        {"request": request, "active": "history", "deployments": deployments},
    )
