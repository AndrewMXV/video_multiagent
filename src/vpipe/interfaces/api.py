"""FastAPI application factory: the HTTP command/query edge.

Controllers own no business logic — they resolve the tenant, delegate to a
use-case (command side) or read the workflow engine (query side), and shape
the response. All wiring comes from build_container (composition root).
"""
from __future__ import annotations

import uuid
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Request
from pydantic import BaseModel

from vpipe.composition.container import AppContainer, build_container
from vpipe.contexts.movies.application import RegisterMovie, RegisterMovieCommand
from vpipe.contexts.tenants.infrastructure import seed_default_tenant
from vpipe.core.config import Settings, load_settings
from vpipe.core.errors import InvariantViolation
from vpipe.core.ids import TenantId
from vpipe.core.observability import configure_logging, get_logger
from vpipe.core.tenancy import TenantContext

_logger = get_logger("vpipe.interfaces.api")


class RegisterMovieBody(BaseModel):
    """Request body for POST /movies (edge DTO, not a domain object)."""

    title: str
    source_path: str
    source: str
    language: str


async def get_container(request: Request) -> AppContainer:
    """Return the container built by the lifespan and stored on app.state."""
    container: AppContainer = request.app.state.container
    return container


def get_tenant(
    request: Request,
    x_tenant_id: Annotated[uuid.UUID | None, Header(alias="X-Tenant-ID")] = None,
) -> TenantContext:
    """Resolve the tenant from the X-Tenant-ID header, else the seeded default."""
    tenant_uuid = x_tenant_id if x_tenant_id is not None else request.app.state.default_tenant_id
    return TenantContext(tenant_id=TenantId(str(tenant_uuid)))


def create_app(settings: Settings | None = None) -> FastAPI:
    """Build the FastAPI app. Optional settings injection for tests."""
    resolved = settings or load_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        configure_logging(json=True)
        container, stack = await build_container(resolved)
        app.state.container = container
        app.state.exit_stack = stack
        # Ensure a default tenant exists so header-less local requests resolve.
        async with container.session_factory() as session:
            tenant = await seed_default_tenant(session)
            await session.commit()
        app.state.default_tenant_id = tenant.id
        _logger.info("api.started", default_tenant_id=str(tenant.id))
        try:
            yield
        finally:
            await stack.aclose()
            _logger.info("api.stopped")

    app = FastAPI(title="vpipe", lifespan=lifespan)

    @app.post("/movies", status_code=201)
    async def register_movie(
        body: RegisterMovieBody,
        tenant: Annotated[TenantContext, Depends(get_tenant)],
        container: Annotated[AppContainer, Depends(get_container)],
    ) -> dict[str, str]:
        command = RegisterMovieCommand(
            tenant_id=tenant.tenant_id,
            title=body.title,
            source_path=body.source_path,
            source=body.source,
            language=body.language,
        )
        use_case = RegisterMovie(container.uow_factory)
        movie_id = await use_case.execute(command)
        return {"movie_id": str(movie_id)}

    @app.get("/workflows/{workflow_id}")
    async def get_workflow(
        workflow_id: str,
        container: Annotated[AppContainer, Depends(get_container)],
    ) -> dict:
        try:
            state = await container.workflow_engine.get_state(workflow_id)
        except InvariantViolation as exc:
            # T15 get_state raises InvariantViolation for a missing workflow.
            detail = f"workflow {workflow_id} not found"
            raise HTTPException(status_code=404, detail=detail) from exc
        return state.model_dump(mode="json")

    return app
