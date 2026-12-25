"""FastAPI application factory, explicit lifespan, correlation, and local security."""

from __future__ import annotations

import logging
import secrets
import time
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Any, cast

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.trustedhost import TrustedHostMiddleware

from lighthouse_engine import __version__
from lighthouse_engine.api.error_handlers import register_exception_handlers, resolve_request_id
from lighthouse_engine.api.routes import router as v1_router
from lighthouse_engine.application.profiling import reconcile_profiling_staging
from lighthouse_engine.config import AppConfig
from lighthouse_engine.infrastructure.database import (
    DbSessionFactory,
    dispose_engine,
    initialize_database,
)
from lighthouse_engine.infrastructure.logging import configure_logging, log_event
from lighthouse_engine.infrastructure.storage.ingestion_store import reconcile_workspace_ingestion


def create_app(
    config: AppConfig | None = None,
    *,
    initialize_workspace_on_startup: bool = True,
    initialize_database_on_startup: bool = True,
    configure_app_logging: bool = True,
    logger_stream: Any | None = None,
) -> FastAPI:
    """Create an isolated Lighthouse FastAPI application instance."""
    resolved_config = config if config is not None else AppConfig.from_env()

    @asynccontextmanager
    async def lifespan(app_instance: FastAPI) -> AsyncGenerator[None, None]:
        app_logger: logging.Logger | None = None
        if configure_app_logging:
            logger_name = f"lighthouse_engine.api.{id(app_instance)}"
            app_logger = configure_logging(
                logger_name=logger_name,
                level=logging.INFO,
                stream=logger_stream,
            )
            app_instance.state.logger = app_logger

        try:
            if initialize_workspace_on_startup:
                resolved_config.initialize_workspace()

            if initialize_database_on_startup and (
                initialize_workspace_on_startup or resolved_config.layout.metadata_dir.is_dir()
            ):
                engine, session_factory = initialize_database(resolved_config)
                app_instance.state.db_engine = engine
                app_instance.state.session_factory = session_factory
                app_instance.state.db_disposed = False

                rec_report = reconcile_workspace_ingestion(
                    resolved_config,
                    cast(DbSessionFactory | None, session_factory),
                )
                app_instance.state.storage_integrity_ok = rec_report.storage_healthy
                app_instance.state.last_reconciliation = rec_report
                profile_rec = reconcile_profiling_staging(resolved_config)
                if app_logger is not None:
                    log_event(
                        app_logger,
                        logging.INFO if rec_report.storage_healthy else logging.ERROR,
                        "RECONCILIATION_COMPLETED",
                        metadata={
                            "stage": "recovery",
                            "status": "reconciled" if rec_report.storage_healthy else "error",
                            "event_outcome": "success" if rec_report.storage_healthy else "failure",
                            "profiling_staging_removed": profile_rec["removed"],
                            "profiling_staging_preserved": profile_rec["preserved"],
                            "pipeline_executions_failed": (
                                rec_report.reconciled_pipeline_execution_failures
                            ),
                            "pipeline_executions_indeterminate": (
                                rec_report.indeterminate_pipeline_executions
                            ),
                        },
                    )

            if app_logger is not None:
                log_event(
                    app_logger,
                    logging.INFO,
                    "API_STARTED",
                    metadata={"stage": "startup", "status": "started"},
                )
            yield
        finally:
            db_engine = getattr(app_instance.state, "db_engine", None)
            if db_engine is not None:
                dispose_engine(db_engine)
                app_instance.state.db_engine = None
                app_instance.state.session_factory = None
                app_instance.state.db_disposed = True

            if app_logger is not None:
                log_event(
                    app_logger,
                    logging.INFO,
                    "API_STOPPED",
                    metadata={"stage": "shutdown", "status": "stopped"},
                )
                for handler in list(app_logger.handlers):
                    app_logger.removeHandler(handler)
                    handler.close()

    app = FastAPI(
        title="Lighthouse API",
        description="Local-first HTTP foundation for Lighthouse.",
        version=__version__,
        docs_url="/docs",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )
    app.state.config = resolved_config
    app.state.logger = None
    app.state.db_engine = None
    app.state.session_factory = None
    app.state.db_disposed = False
    app.state.storage_integrity_ok = True
    app.state.last_reconciliation = None
    app.state.mutation_token = secrets.token_urlsafe(32)
    app.state.deletion_signing_secret = secrets.token_bytes(
        resolved_config.deletion_policy.signing_secret_bytes
    )
    app.state.transformation_signing_secret = secrets.token_bytes(
        resolved_config.transformation_policy.signing_secret_bytes
    )
    app.state.pipeline_signing_secret = secrets.token_bytes(
        resolved_config.pipeline_policy.signing_secret_bytes
    )

    app.add_middleware(TrustedHostMiddleware, allowed_hosts=list(resolved_config.allowed_hosts))
    if resolved_config.cors_allowed_origins:
        app.add_middleware(
            CORSMiddleware,
            allow_origins=list(resolved_config.cors_allowed_origins),
            allow_credentials=False,
            allow_methods=["GET", "POST"],
            allow_headers=[
                "X-Request-ID",
                "Content-Type",
                "X-Lighthouse-Request",
                "X-Lighthouse-Mutation-Token",
                "X-Lighthouse-Filename",
                "X-Lighthouse-Dataset-Id",
                "X-Lighthouse-Dataset-Name",
                "Idempotency-Key",
            ],
        )

    @app.middleware("http")
    async def request_correlation_middleware(request: Request, call_next: Any) -> Response:
        req_id = resolve_request_id(request)
        t0 = time.perf_counter()
        response: Response = await call_next(request)
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        response.headers["X-Request-ID"] = req_id

        app_logger = getattr(request.app.state, "logger", None)
        if isinstance(app_logger, logging.Logger):
            route = request.scope.get("route")
            route_tmpl = getattr(route, "path", "/unmatched")
            log_event(
                app_logger,
                logging.INFO,
                "HTTP_REQUEST_COMPLETED",
                request_id=req_id,
                metadata={
                    "stage": "http_request",
                    "http_method": request.method,
                    "route_template": route_tmpl,
                    "http_status": response.status_code,
                    "duration_ms": elapsed_ms,
                    "event_outcome": "success" if response.status_code < 400 else "failure",
                },
            )
        return response

    register_exception_handlers(app)
    app.include_router(v1_router)
    return app
