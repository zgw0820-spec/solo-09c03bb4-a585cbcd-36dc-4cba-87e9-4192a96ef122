"""Application entry point.

``uvicorn app.main:app`` builds the application from environment settings and
opens the engine during the ASGI lifespan.
"""

from __future__ import annotations

import logging
import os
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from .api import install_error_handlers, router
from .config import Settings
from .engine import RestoreEngine

log = logging.getLogger(__name__)


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        active = settings if settings is not None else Settings.from_env()
        engine = RestoreEngine(active)
        app.state.engine = engine
        log.info(
            "restore disk ready: %s blocks of %s bytes, disk=%s backup=%s db=%s",
            engine.total_blocks,
            engine.block_size,
            active.disk_path,
            active.backup_path,
            active.db_path,
        )
        try:
            engine.resume_if_needed()
        except Exception:  # pragma: no cover - startup should not die here
            log.exception("auto-resume of backfill failed")
        try:
            yield
        finally:
            # Engine close can wait on a slow backup read; keep it off the
            # event loop so the shutdown handshake is not delayed.
            import anyio

            await anyio.to_thread.run_sync(engine.close)

    app = FastAPI(
        title="Restore Disk API",
        version="1.0.0",
        description=(
            "Block-level access to a restore disk that becomes usable before "
            "the backup image has been copied.  Backup is read-only; landed "
            "blocks are tracked in SQLite."
        ),
        lifespan=lifespan,
    )
    install_error_handlers(app)
    app.include_router(router)

    @app.exception_handler(Exception)
    async def unhandled(request: Request, exc: Exception) -> JSONResponse:
        # Do not echo internals to callers; log them for the operator.
        log.exception("unhandled error on %s %s", request.method, request.url.path)
        return JSONResponse(status_code=500, content={"error": "InternalError"})

    @app.get("/", include_in_schema=False)
    def root() -> dict:
        return {
            "service": "restore-disk",
            "docs": "/docs",
            "block_size": 4096,
        }

    return app


def _log_level() -> int:
    return getattr(logging, os.environ.get("LOG_LEVEL", "INFO").upper(), logging.INFO)


logging.basicConfig(
    level=_log_level(),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)

app = create_app()
