"""FastAPI app factory + lifespan."""
from __future__ import annotations

from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.staticfiles import StaticFiles

from app.config import get_settings
from app.database import init_db
from app.routes import deploy, environments, history, pages, registry

BASE_DIR = Path(__file__).resolve().parent


@asynccontextmanager
async def lifespan(_: FastAPI):
    init_db()
    yield


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(
        title=settings.app_name,
        version="1.0.0",
        description="Deploy Apache NiFi flows across environments with confidence.",
        lifespan=lifespan,
    )

    app.mount(
        "/static",
        StaticFiles(directory=str(BASE_DIR / "static")),
        name="static",
    )

    app.include_router(pages.router)
    app.include_router(environments.router)
    app.include_router(registry.router)
    app.include_router(deploy.router)
    app.include_router(history.router)

    return app


app = create_app()
