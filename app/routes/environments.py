"""Environment CRUD + connectivity check (HTMX-driven HTML fragments)."""
from __future__ import annotations

from datetime import datetime
from typing import Optional

from fastapi import APIRouter, Depends, Form, HTTPException, Request, status
from fastapi.responses import HTMLResponse, Response
from sqlmodel import Session, select

from app.database import get_session
from app.models.environment import Environment
from app.routes.deps import get_env, templates
from app.services.crypto import encrypt
from app.services.nifi_client import NiFiClient
from app.services.registry_client import RegistryClient

router = APIRouter(prefix="/api/environments", tags=["environments"])

# Tier preset values shown in the dropdown. Anything else (a free-text custom
# tier captured via the ``custom_tier`` form field when the user picks
# ``CUSTOM``) is persisted verbatim, capped at the model's max_length.
_KNOWN_TIERS = {"DEV", "QA", "STAGE", "PROD"}
_TIER_MAX_LEN = 16


def _resolve_tier(tier: str, custom_tier: Optional[str]) -> str:
    """Combine the tier dropdown selection with the optional custom-tier input.

    Rules:
      * If the dropdown is ``CUSTOM`` and a non-empty ``custom_tier`` is given,
        use the trimmed custom value (uppercased, truncated to the model's
        ``max_length`` to stay safe).
      * If the dropdown is ``CUSTOM`` but no custom value was supplied, fall
        back to the literal string ``"CUSTOM"`` so we never lose the row to a
        blank tier.
      * Otherwise return the dropdown value (DEV/QA/STAGE/PROD).
    """
    tier = (tier or "DEV").strip() or "DEV"
    if tier.upper() == "CUSTOM":
        candidate = (custom_tier or "").strip().upper()
        if candidate:
            return candidate[:_TIER_MAX_LEN]
        return "CUSTOM"
    return tier


def _render_row(request: Request, env: Environment, toast: str | None = None) -> HTMLResponse:
    response = templates.TemplateResponse(
        "environments/_row.html", {"request": request, "env": env}
    )
    if toast:
        response.headers["HX-Trigger"] = '{"toast":{"type":"success","msg":"' + toast + '"}}'
    return response


@router.get("/new", response_class=HTMLResponse)
def new_form(request: Request):
    return templates.TemplateResponse(
        "environments/_form.html",
        {"request": request, "env": None, "title": "Add environment"},
    )


@router.get("/{env_id}/edit", response_class=HTMLResponse)
def edit_form(request: Request, env: Environment = Depends(get_env)):
    return templates.TemplateResponse(
        "environments/_form.html",
        {"request": request, "env": env, "title": "Edit environment"},
    )


@router.post("", response_class=HTMLResponse)
def create_env(
    request: Request,
    session: Session = Depends(get_session),
    name: str = Form(...),
    tier: str = Form("DEV"),
    custom_tier: Optional[str] = Form(None),
    nifi_url: str = Form(...),
    registry_url: str = Form(...),
    username: Optional[str] = Form(None),
    password: Optional[str] = Form(None),
    verify_ssl: Optional[str] = Form(None),
    description: Optional[str] = Form(None),
):
    """Create a new environment row. Name must be unique.

    When ``tier`` is ``CUSTOM`` and ``custom_tier`` is supplied, the typed value
    is persisted as the tier instead.
    """
    existing = session.exec(select(Environment).where(Environment.name == name)).first()
    if existing:
        return HTMLResponse(
            f'<div class="rounded-md bg-rose-500/10 border border-rose-500/30 text-rose-300 px-4 py-3 text-sm">'
            f"An environment named '<b>{name}</b>' already exists.</div>",
            status_code=400,
        )
    env = Environment(
        name=name.strip(),
        tier=_resolve_tier(tier, custom_tier),
        nifi_url=nifi_url.strip(),
        registry_url=registry_url.strip(),
        username=(username or "").strip() or None,
        encrypted_password=encrypt(password) if password else None,
        verify_ssl=bool(verify_ssl),
        description=(description or "").strip() or None,
    )
    session.add(env)
    session.commit()
    session.refresh(env)
    return _render_row(request, env, toast="Environment saved")


@router.put("/{env_id}", response_class=HTMLResponse)
def update_env(
    request: Request,
    env: Environment = Depends(get_env),
    session: Session = Depends(get_session),
    name: str = Form(...),
    tier: str = Form("DEV"),
    custom_tier: Optional[str] = Form(None),
    nifi_url: str = Form(...),
    registry_url: str = Form(...),
    username: Optional[str] = Form(None),
    password: Optional[str] = Form(None),
    verify_ssl: Optional[str] = Form(None),
    description: Optional[str] = Form(None),
):
    """Replace mutable fields on an existing environment row.

    The password is only re-encrypted when the form actually carries a new one;
    submitting the form with an empty password keeps the stored secret intact.
    The tier dropdown accepts a free-text ``custom_tier`` value when set to
    ``CUSTOM``.
    """
    env.name = name.strip()
    env.tier = _resolve_tier(tier, custom_tier)
    env.nifi_url = nifi_url.strip()
    env.registry_url = registry_url.strip()
    env.username = (username or "").strip() or None
    if password:
        env.encrypted_password = encrypt(password)
    env.verify_ssl = bool(verify_ssl)
    env.description = (description or "").strip() or None
    env.updated_at = datetime.utcnow()
    session.add(env)
    session.commit()
    session.refresh(env)
    return _render_row(request, env, toast="Environment updated")


@router.delete("/{env_id}")
def delete_env(
    env: Environment = Depends(get_env),
    session: Session = Depends(get_session),
):
    session.delete(env)
    session.commit()
    resp = Response(status_code=status.HTTP_200_OK)
    resp.headers["HX-Trigger"] = '{"toast":{"type":"success","msg":"Environment deleted"}}'
    return resp


@router.post("/{env_id}/test", response_class=HTMLResponse)
async def test_env(request: Request, env: Environment = Depends(get_env)):
    """Ping both NiFi and the NiFi Registry concurrently and render the status pill."""
    import asyncio

    async def _check_nifi() -> bool:
        try:
            async with NiFiClient(env) as nifi:
                return await nifi.ping()
        except Exception:  # pragma: no cover - network errors
            return False

    async def _check_registry() -> bool:
        try:
            async with RegistryClient(env) as reg:
                return await reg.ping()
        except Exception:  # pragma: no cover - network errors
            return False

    nifi_ok, registry_ok = await asyncio.gather(_check_nifi(), _check_registry())
    return templates.TemplateResponse(
        "environments/_status.html",
        {"request": request, "env": env, "nifi_ok": nifi_ok, "registry_ok": registry_ok},
    )
