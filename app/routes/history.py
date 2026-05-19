"""Deployment history endpoints (detail fragment, rollback)."""
from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from sqlmodel import Session, select

from app.database import get_session
from app.models.deployment import Deployment, DeploymentLog
from app.routes.deps import error_fragment, templates
from app.services.deployment import DeploymentOrchestrator

router = APIRouter(prefix="/api/history", tags=["history"])


def _logs_for(session: Session, deployment_id: int) -> list[DeploymentLog]:
    return session.exec(
        select(DeploymentLog)
        .where(DeploymentLog.deployment_id == deployment_id)
        .order_by(DeploymentLog.timestamp)
    ).all()


@router.get("/{deployment_id}", response_class=HTMLResponse)
def detail(deployment_id: int, request: Request, session: Session = Depends(get_session)):
    deployment = session.get(Deployment, deployment_id)
    if not deployment:
        raise HTTPException(404)
    return templates.TemplateResponse(
        "history/_detail.html",
        {
            "request": request,
            "deployment": deployment,
            "logs": _logs_for(session, deployment_id),
        },
    )


@router.post("/{deployment_id}/rollback", response_class=HTMLResponse)
async def rollback(
    deployment_id: int, request: Request, session: Session = Depends(get_session)
):
    deployment = session.get(Deployment, deployment_id)
    if not deployment:
        raise HTTPException(404)
    orchestrator = DeploymentOrchestrator(session)
    try:
        await orchestrator.rollback(deployment_id)
    except Exception as exc:  # pragma: no cover - surface every error in UI
        return error_fragment(f"Rollback failed: {exc}")

    session.refresh(deployment)
    response = templates.TemplateResponse(
        "history/_detail.html",
        {
            "request": request,
            "deployment": deployment,
            "logs": _logs_for(session, deployment_id),
        },
    )
    response.headers["HX-Trigger"] = '{"toast":{"type":"success","msg":"Rollback complete"}}'
    return response
