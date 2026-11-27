"""Read-only API (spec v1.1 §6). M0 exposes health only. There is no trading endpoint."""
from __future__ import annotations

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.engine import Engine

from gor import SPEC_VERSION
from gor.core.config import Settings
from gor.storage.db import EXPECTED_SCHEMA_REVISION, make_engine


def create_app(engine: Engine | None = None) -> FastAPI:
    app = FastAPI(title="Global Opportunity Radar V3", version=SPEC_VERSION)
    state = {"engine": engine}

    def _engine() -> Engine:
        if state["engine"] is None:
            state["engine"] = make_engine(Settings().app_database_url)
        return state["engine"]

    @app.get("/health/live")
    def live() -> dict:
        return {"status": "live", "spec_version": SPEC_VERSION}

    @app.get("/health/ready")
    def ready():
        try:
            with _engine().connect() as conn:
                rev = conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one_or_none()
        except Exception as exc:  # readiness must never raise
            return JSONResponse(status_code=503, content={"status": "not_ready", "reason": type(exc).__name__})
        if rev != EXPECTED_SCHEMA_REVISION:
            return JSONResponse(status_code=503, content={"status": "not_ready", "reason": "SCHEMA_REVISION",
                                                          "found": rev, "expected": EXPECTED_SCHEMA_REVISION})
        return {"status": "ready", "schema_revision": rev}

    return app


app = create_app()
