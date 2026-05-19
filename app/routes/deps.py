"""Shared FastAPI dependencies and small HTML helpers used across routes.

Keep this module tiny — it's intentionally limited to plumbing that more than
one route module needs (templates, environment lookup, error-fragment renderer
for HTMX responses).
"""
from __future__ import annotations

from pathlib import Path

from fastapi import Depends, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlmodel import Session

from app.config import get_settings
from app.database import get_session
from app.models.environment import Environment

BASE_DIR = Path(__file__).resolve().parent.parent
TEMPLATES_DIR = BASE_DIR / "templates"

templates = Jinja2Templates(directory=str(TEMPLATES_DIR))


def is_htmx(request: Request) -> bool:
    """True iff the incoming request was made by HTMX."""
    return request.headers.get("HX-Request", "").lower() == "true"


def inject_globals(request: Request) -> dict:
    """Common Jinja context used by base layouts."""
    settings = get_settings()
    return {
        "app_name": settings.app_name,
        "request": request,
    }


def get_env(env_id: int, session: Session = Depends(get_session)) -> Environment:
    """FastAPI dependency: load an :class:`Environment` or 404."""
    env = session.get(Environment, env_id)
    if not env:
        raise HTTPException(status_code=404, detail="Environment not found")
    return env


def error_fragment(message: str, status_code: int = 400) -> HTMLResponse:
    """Render an HTMX-friendly error card. Keeps markup identical everywhere."""
    return HTMLResponse(
        f'<div class="error-card">{message}</div>',
        status_code=status_code,
    )
