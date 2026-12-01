"""ConfigVault REST API.

Run:  uvicorn configvault.main:app --reload
Docs: http://127.0.0.1:8000/docs
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import Depends, FastAPI, Query, Request, status
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from configvault.db import init_db, make_engine, make_sessionmaker
from configvault.evaluator import (
    EvaluationContext,
    EvaluationResult,
    FlagDefinition,
    evaluate,
)
from configvault.versions import (
    ConfigExistsError,
    ConfigNotFoundError,
    FieldChange,
    KeyMismatchError,
    NoChangeError,
    VersionConflictError,
    VersionInfo,
    VersionNotFoundError,
    VersionStore,
    VersionStoreError,
)

DEFAULT_DB_URL = "sqlite+aiosqlite:///./configvault.db"


# --------------------------------------------------------------------------- #
# Request / response schemas
# --------------------------------------------------------------------------- #
class Authored(BaseModel):
    actor: str = Field(min_length=1, max_length=200, examples=["alice@example.com"])
    comment: str | None = Field(default=None, max_length=2000)


class CreateConfigRequest(Authored):
    config: FlagDefinition


class UpdateConfigRequest(Authored):
    config: FlagDefinition
    expected_version: int | None = Field(
        default=None, ge=1, description="Reject with 409 if the current version differs."
    )


class RollbackRequest(Authored):
    target_version: int = Field(ge=1)


class EvaluateRequest(EvaluationContext):
    keys: list[str] = Field(min_length=1, max_length=100)
    log: bool = Field(default=True, description="Record results for audit analytics.")


class EvaluatedFlag(EvaluationResult):
    version: int


class EvaluateResponse(BaseModel):
    results: list[EvaluatedFlag]
    missing: list[str] = []  # keys that do not exist


# --------------------------------------------------------------------------- #
# App factory
# --------------------------------------------------------------------------- #
def create_app(database_url: str | None = None) -> FastAPI:
    url = database_url or os.getenv("CONFIGVAULT_DB_URL", DEFAULT_DB_URL)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = make_engine(url)
        await init_db(engine)
        app.state.store = VersionStore(make_sessionmaker(engine))
        yield
        await engine.dispose()

    app = FastAPI(
        title="ConfigVault",
        version="0.3.0",
        description="Versioned configuration, feature flags and deterministic rollouts.",
        lifespan=lifespan,
    )
    _register_error_handlers(app)
    _register_routes(app)
    return app


def get_store(request: Request) -> VersionStore:
    return request.app.state.store


StoreDep = Annotated[VersionStore, Depends(get_store)]


# --------------------------------------------------------------------------- #
# Error mapping
# --------------------------------------------------------------------------- #
ERROR_STATUS: dict[type[VersionStoreError], int] = {
    ConfigNotFoundError: status.HTTP_404_NOT_FOUND,
    VersionNotFoundError: status.HTTP_404_NOT_FOUND,
    ConfigExistsError: status.HTTP_409_CONFLICT,
    VersionConflictError: status.HTTP_409_CONFLICT,
    NoChangeError: status.HTTP_409_CONFLICT,
    KeyMismatchError: 422,
}


def _register_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(VersionStoreError)
    async def _store_error(_: Request, exc: VersionStoreError) -> JSONResponse:
        code = ERROR_STATUS.get(type(exc), status.HTTP_400_BAD_REQUEST)
        return JSONResponse(
            status_code=code,
            content={"error": type(exc).__name__, "detail": str(exc)},
        )


# --------------------------------------------------------------------------- #
# Routes
# --------------------------------------------------------------------------- #
def _register_routes(app: FastAPI) -> None:
    @app.get("/health", tags=["meta"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    # ---- configs ---------------------------------------------------------- #
    @app.post(
        "/configs", status_code=status.HTTP_201_CREATED,
        response_model=VersionInfo, tags=["configs"],
    )
    async def create_config(body: CreateConfigRequest, store: StoreDep) -> VersionInfo:
        return await store.create(body.config, actor=body.actor, comment=body.comment)

    @app.get("/configs/{key}", response_model=VersionInfo, tags=["configs"])
    async def get_config(key: str, store: StoreDep) -> VersionInfo:
        return await store.get_current(key)

    @app.put("/configs/{key}", response_model=VersionInfo, tags=["configs"])
    async def update_config(
        key: str, body: UpdateConfigRequest, store: StoreDep
    ) -> VersionInfo:
        return await store.update(
            key, body.config, actor=body.actor, comment=body.comment,
            expected_version=body.expected_version,
        )

    @app.post(
        "/configs/{key}/rollback", status_code=status.HTTP_201_CREATED,
        response_model=VersionInfo, tags=["configs"],
    )
    async def rollback_config(
        key: str, body: RollbackRequest, store: StoreDep
    ) -> VersionInfo:
        return await store.rollback(
            key, body.target_version, actor=body.actor, comment=body.comment
        )

    # ---- history & diffs -------------------------------------------------- #
    @app.get("/configs/{key}/history", response_model=list[VersionInfo], tags=["history"])
    async def config_history(key: str, store: StoreDep) -> list[VersionInfo]:
        return await store.history(key)

    @app.get(
        "/configs/{key}/versions/{version}", response_model=VersionInfo, tags=["history"]
    )
    async def config_version(key: str, version: int, store: StoreDep) -> VersionInfo:
        return await store.get_version(key, version)

    @app.get("/configs/{key}/diff", response_model=list[FieldChange], tags=["history"])
    async def config_diff(
        key: str,
        store: StoreDep,
        from_version: Annotated[int, Query(alias="from", ge=1)],
        to_version: Annotated[int, Query(alias="to", ge=1)],
    ) -> list[FieldChange]:
        return await store.compare(key, from_version, to_version)

    # ---- evaluation ------------------------------------------------------- #
    @app.post("/evaluate", response_model=EvaluateResponse, tags=["evaluate"])
    async def evaluate_flags(body: EvaluateRequest, store: StoreDep) -> EvaluateResponse:
        ctx = EvaluationContext(
            environment=body.environment, user_id=body.user_id,
            tenant_id=body.tenant_id, attributes=body.attributes,
        )
        results: list[EvaluatedFlag] = []
        missing: list[str] = []
        for key in dict.fromkeys(body.keys):  # de-duplicate, keep order
            try:
                current = await store.get_current(key)
            except ConfigNotFoundError:
                missing.append(key)
                continue
            result = evaluate(current.config, ctx)
            if body.log:
                await store.log_evaluation(result, current.version, ctx.user_id, ctx.tenant_id)
            results.append(EvaluatedFlag(**result.model_dump(), version=current.version))
        return EvaluateResponse(results=results, missing=missing)

    # ---- audit ------------------------------------------------------------ #
    @app.get("/audit/summary", tags=["audit"])
    async def audit_summary(
        store: StoreDep,
        since: Annotated[datetime | None, Query(description="UTC, ISO 8601")] = None,
    ) -> dict[str, Any]:
        if since is not None and since.tzinfo is not None:
            since = since.astimezone(UTC).replace(tzinfo=None)
        return await store.audit_summary(since=since)


app = create_app()
