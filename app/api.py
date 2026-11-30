"""HTTP API for the restoration disk.

Block reads and the status/backfill endpoints are synchronous (``def``) so
FastAPI runs them in its worker thread pool; a slow backup read therefore
never blocks the event loop or other requests, notably writes to the same
block.  The PUT handler is async only so it can stream and validate the body
without buffering more than one block; the actual disk write is dispatched to
the thread pool.
"""

from __future__ import annotations

from fastapi import APIRouter, Body, Query, Request, Response
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from .config import BLOCK_SIZE
from .engine import MAX_COPY_BLOCKS, RestoreEngine
from .errors import (
    BackupUnavailable,
    BackfillAlreadyRunning,
    BackfillNotRunning,
    BlockOutOfRange,
    CopySourceNotLanded,
    RestorationError,
)

router = APIRouter(prefix="/v1", tags=["restore-disk"])


def _engine(request: Request) -> RestoreEngine:
    return request.app.state.engine


class BlockWriteResult(BaseModel):
    block: int
    written_bytes: int
    landed: bool = True
    source: str = "write"


class CopyRequest(BaseModel):
    src_block: int = Field(ge=0, description="First source block.")
    dst_block: int = Field(ge=0, description="First destination block.")
    count: int = Field(
        ge=1,
        le=MAX_COPY_BLOCKS,
        description=f"Number of whole 4 KiB blocks to copy (1..{MAX_COPY_BLOCKS}).",
    )


class CopyResult(BaseModel):
    source_block: int
    target_block: int
    count: int
    copied_bytes: int
    source_blocks: list[int]
    target_blocks: list[int]


class FaultsRequest(BaseModel):
    offline: bool | None = None
    default_delay_seconds: float | None = Field(default=None, ge=0)
    block_delays: dict[str, float] | None = None


# -- health / status -----------------------------------------------------
@router.get("/healthz", summary="Liveness probe")
def healthz() -> dict:
    return {"status": "ok"}


@router.get("/disk", summary="Disk geometry and restore progress")
def disk_status(request: Request) -> dict:
    return _engine(request).status()


@router.get("/disk/backfill", summary="Background backfill progress")
def backfill_status(request: Request) -> dict:
    return _engine(request).backfill_status()


# -- block I/O -----------------------------------------------------------
@router.get(
    "/disk/blocks/{block_id}",
    summary="Read one 4 KiB block",
    response_class=Response,
    responses={200: {"content": {"application/octet-stream": {}}}},
)
def read_block(block_id: int, request: Request) -> Response:
    engine = _engine(request)
    data, source = engine.read_block(block_id)
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={
            "X-Block-Index": str(block_id),
            "X-Block-Source": source,
            "Content-Length": str(len(data)),
        },
    )


@router.put(
    "/disk/blocks/{block_id}",
    summary="Write one 4 KiB block",
    response_model=BlockWriteResult,
)
async def write_block(
    block_id: int,
    request: Request,
    offset: int | None = Query(
        default=None,
        ge=0,
        description="Optional byte offset; must equal block_id * 4096 when given.",
    ),
) -> BlockWriteResult:
    from starlette.concurrency import run_in_threadpool

    engine = _engine(request)
    if offset is not None and offset != block_id * engine.block_size:
        raise RestorationError(
            f"offset {offset} does not match block {block_id} "
            f"(expected {block_id * engine.block_size})"
        )
    data = await _read_exact_block(request)
    # Dispatch to the thread pool: the engine may fsync and must not block the
    # event loop.
    await run_in_threadpool(engine.write_block, block_id, data)
    return BlockWriteResult(block=block_id, written_bytes=len(data))


async def _read_exact_block(request: Request) -> bytes:
    declared = request.headers.get("content-length")
    if declared is not None:
        try:
            length = int(declared)
        except ValueError:
            raise RestorationError(f"invalid Content-Length header: {declared!r}") from None
        if length != BLOCK_SIZE:
            raise RestorationError(
                f"request body must be exactly {BLOCK_SIZE} bytes, got {length}"
            )
    chunks: list[bytes] = []
    size = 0
    async for chunk in request.stream():
        size += len(chunk)
        if size > BLOCK_SIZE:
            raise RestorationError(
                f"request body must be exactly {BLOCK_SIZE} bytes, got more"
            )
        chunks.append(chunk)
    data = b"".join(chunks)
    if len(data) != BLOCK_SIZE:
        raise RestorationError(
            f"request body must be exactly {BLOCK_SIZE} bytes, got {len(data)}"
        )
    return data


@router.get("/disk/blocks/{block_id}/meta", summary="Per-block landing diagnostics")
def block_meta(block_id: int, request: Request) -> dict:
    return _engine(request).block_meta(block_id)


# -- in-range copy -------------------------------------------------------
@router.post(
    "/disk/copy",
    summary="Copy whole blocks inside the restore disk",
    response_model=CopyResult,
    responses={
        400: {"description": "Invalid range or more than 32 blocks."},
        409: {"description": "A source block has not landed yet; target untouched."},
        416: {"description": "Source or target range is outside the disk."},
    },
)
def copy_range(request: Request, payload: CopyRequest) -> CopyResult:
    # Synchronous: the copy may fsync and must not run on the event loop.
    # The engine's stripe locks make overlapping client writes wait for the
    # whole copy rather than interleave with it.
    result = _engine(request).copy_range(
        payload.src_block, payload.dst_block, payload.count
    )
    return CopyResult(**result)


# -- backfill control ----------------------------------------------------
@router.post("/disk/backfill/start", summary="Start background backfill of missing blocks")
def start_backfill(request: Request, restart: bool = Query(default=False)) -> dict:
    return _engine(request).start_backfill(restart=restart)


@router.post("/disk/backfill/stop", summary="Request cancellation of a running backfill")
def stop_backfill(request: Request) -> dict:
    return _engine(request).stop_backfill()


# -- fault injection (demo/tests only) -----------------------------------
@router.get("/faults", summary="Show backup fault-injection state")
def get_faults(request: Request) -> dict:
    return _engine(request).fault_state()


@router.post("/faults", summary="Set backup fault injection (requires ENABLE_FAULTS)")
def set_faults(request: Request, payload: FaultsRequest = Body(...)) -> dict:
    engine = _engine(request)
    parsed = {
        "offline": payload.offline,
        "default_delay_seconds": payload.default_delay_seconds,
    }
    if payload.block_delays is not None:
        parsed["block_delays"] = {int(k): float(v) for k, v in payload.block_delays.items()}
    else:
        parsed["block_delays"] = None
    return engine.apply_faults(**parsed)


def install_error_handlers(app) -> None:
    from .errors import ConfigurationError

    status_map = [
        (BlockOutOfRange, 416),
        (BackupUnavailable, 503),
        (BackfillAlreadyRunning, 409),
        (BackfillNotRunning, 409),
        (CopySourceNotLanded, 409),
        (ConfigurationError, 500),
    ]

    async def handler(request: Request, exc: RestorationError) -> JSONResponse:
        status = 400
        for exc_type, code in status_map:
            if isinstance(exc, exc_type):
                status = code
                break
        content = {"error": type(exc).__name__, "detail": str(exc)}
        if isinstance(exc, CopySourceNotLanded):
            content["missing_blocks"] = exc.missing_blocks
        return JSONResponse(status_code=status, content=content)

    app.add_exception_handler(RestorationError, handler)

    async def invalid_value_handler(request: Request, exc: ValueError) -> JSONResponse:
        return JSONResponse(
            status_code=400,
            content={"error": "BadRequest", "detail": str(exc)},
        )

    app.add_exception_handler(ValueError, invalid_value_handler)
