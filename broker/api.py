"""FastAPI endpoints and the local dashboard server."""

import argparse
import asyncio
import logging
import sqlite3
from http import HTTPStatus
from pathlib import Path
from typing import Annotated, Literal

import uvicorn
from fastapi import APIRouter, Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, Field, StrictInt, StrictStr
from starlette.exceptions import HTTPException as StarletteHTTPException

from .replay import create_demo_broker, parse_utc_timestamp
from .simulation import Broker, Conflict, NODE_LIMIT
from .store import Store

WEB_ROOT = Path(__file__).resolve().parents[1] / "web" / "dist" / "broker" / "browser"
MAX_REQUEST_BODY_BYTES = 8192
MAX_CLOCK_ADVANCE_SECONDS = 7 * 86400
logger = logging.getLogger(__name__)


class JobSubmission(BaseModel):
    team: StrictStr
    gpus: StrictInt
    estimated_minutes: StrictInt
    priority: Literal["low", "normal", "high"] = "normal"


class JobCompletion(BaseModel):
    outcome: Literal["succeeded", "failed"]


class ClockAdvance(BaseModel):
    seconds: Annotated[int, Field(strict=True, ge=1, le=MAX_CLOCK_ADVANCE_SECONDS)]


class ApiError(BaseModel):
    error: str


class JsonRoute(APIRoute):
    """Bound and validate JSON before FastAPI parses the typed input."""

    def get_route_handler(self):
        handle = super().get_route_handler()
        if "POST" not in self.methods:
            return handle

        async def handle_json(request: Request):
            lengths = request.headers.getlist("content-length") or ["0"]
            if (request.headers.get("transfer-encoding") or len(lengths) != 1
                    or not lengths[0].isascii() or not lengths[0].isdigit()):
                raise HTTPException(400, "Provide a single valid Content-Length for the request body")
            length = int(lengths[0])
            if length > MAX_REQUEST_BODY_BYTES:
                raise HTTPException(413, f"Request body exceeds {MAX_REQUEST_BODY_BYTES} bytes")
            if length:
                content_type = request.headers.get("content-type", "").partition(";")[0].strip().lower()
                if content_type != "application/json":
                    raise HTTPException(415, "Use Content-Type: application/json")
                try:
                    data = await asyncio.wait_for(request.body(), timeout=10)
                except asyncio.TimeoutError as exc:
                    raise HTTPException(408, "Timed out reading the request body") from exc
                if len(data) != length:
                    raise HTTPException(400, "Incomplete request body")
                try:
                    data.decode("utf-8")
                    body = await request.json()
                except (ValueError, RecursionError) as exc:
                    raise HTTPException(400, "Provide valid UTF-8 JSON") from exc
                if not isinstance(body, dict):
                    raise HTTPException(400, "Provide a JSON object")
            return await handle(request)

        return handle_json


def get_store(request: Request) -> Store:
    return request.app.state.store


BrokerStore = Annotated[Store, Depends(get_store)]
router = APIRouter(
    route_class=JsonRoute,
    responses={"4XX": {"model": ApiError, "description": "Invalid request or job state"}},
)


@router.post("/api/jobs", status_code=201, responses={200: {"description": "Existing job returned"}})
def submit_job(
    payload: JobSubmission,
    response: Response,
    store: BrokerStore,
    key: Annotated[str, Header(alias="Idempotency-Key")],
):
    with store.broker(write=True) as broker:
        job, created = broker.submit(
            payload.team, payload.gpus, payload.estimated_minutes, payload.priority, key,
        )
        if created:
            broker.schedule()
        else:
            response.status_code = HTTPStatus.OK
        return job.public()


@router.get("/api/jobs/{job_id}")
def get_job(job_id: str, store: BrokerStore):
    with store.broker() as broker:
        return find_job(broker, job_id).public()


@router.post("/api/jobs/{job_id}/cancel")
def cancel_job(job_id: str, store: BrokerStore):
    return finish_job(store, job_id, "cancelled")


@router.post("/api/jobs/{job_id}/complete")
def complete_job(job_id: str, payload: JobCompletion, store: BrokerStore):
    return finish_job(store, job_id, payload.outcome)


@router.get("/api/queue")
def list_queue(store: BrokerStore):
    with store.broker() as broker:
        return queued_jobs(broker)


@router.get("/api/nodes")
def list_nodes(store: BrokerStore, history: str | None = None):
    with store.broker() as broker:
        return public_nodes(broker, history=history == "true")


@router.get("/api/cost")
def get_cost(
    store: BrokerStore, start: str | None = None, end: str | None = None, lookback: str | None = None,
):
    with store.broker() as broker:
        return cost_report(broker, start, end, lookback)


@router.get("/api/state")
def get_dashboard_state(
    store: BrokerStore, start: str | None = None, end: str | None = None, lookback: str | None = None,
):
    with store.broker() as broker:
        report = cost_report(broker, start, end, lookback)
        other_jobs = [
            job.public() for job in reversed(broker.jobs.values()) if job.status != "queued"
        ]
        return {
            "now": broker.now,
            "origin": broker.origin,
            "node_limit": NODE_LIMIT,
            "idle_minutes": broker.idle_seconds // 60,
            "jobs": queued_jobs(broker) + other_jobs,
            "nodes": public_nodes(broker),
            "cost": report,
        }


@router.post("/api/clock/advance")
def advance_clock(payload: ClockAdvance, store: BrokerStore):
    with store.broker(write=True) as broker:
        broker.advance(broker.now + payload.seconds)
        return {"now": broker.now}


def find_job(broker: Broker, job_id: str):
    if not job_id.isascii() or not job_id.isdigit():
        raise HTTPException(404, "Not found")
    job = broker.jobs.get(int(job_id))
    if job is None:
        raise HTTPException(404, "Job not found")
    return job


def finish_job(store: Store, job_id: str, outcome: str):
    with store.broker(write=True) as broker:
        job = find_job(broker, job_id)
        broker.finish(job, outcome)
        broker.schedule()
        return job.public()


def queued_jobs(broker: Broker):
    queue = (job for job in broker.jobs.values() if job.status == "queued")
    return [job.public() for job in sorted(queue, key=broker.queue_order)]


def public_nodes(broker: Broker, history: bool = False):
    used = broker.used_gpus()
    nodes = broker.nodes.values() if history else broker.active_nodes()
    return [node.public(used.get(node.id, 0)) for node in nodes]


def cost_report(broker: Broker, start: str | None, end: str | None, lookback: str | None):
    first = broker.origin if start is None else parse_utc_timestamp(start)
    last = broker.now if end is None else parse_utc_timestamp(end)
    if lookback is not None and start is None:
        seconds = int(lookback)
        if seconds <= 0:
            raise ValueError("lookback must be a positive number of seconds")
        first = last - seconds
    return broker.cost(first, last)


def create_app(store: Store) -> FastAPI:
    app = FastAPI(title="Northwind Labs GPU Job Broker")
    app.state.store = store
    app.include_router(router)

    @app.middleware("http")
    async def response_headers(request: Request, call_next):
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-cache"
        response.headers["X-Content-Type-Options"] = "nosniff"
        return response

    @app.exception_handler(RequestValidationError)
    async def validation_error(_request: Request, exc: RequestValidationError):
        error = exc.errors()[0]
        field = ".".join(str(part) for part in error["loc"])
        return JSONResponse({"error": f"{field}: {error['msg']}"}, status_code=400)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_request: Request, exc: StarletteHTTPException):
        return JSONResponse({"error": exc.detail}, status_code=exc.status_code, headers=exc.headers)

    @app.exception_handler(OverflowError)
    @app.exception_handler(ValueError)
    async def invalid_input(_request: Request, exc: Exception):
        return JSONResponse({"error": str(exc)}, status_code=400)

    @app.exception_handler(Conflict)
    async def conflict(_request: Request, exc: Conflict):
        return JSONResponse({"error": str(exc)}, status_code=409)

    @app.exception_handler(sqlite3.OperationalError)
    async def database_unavailable(_request: Request, exc: sqlite3.OperationalError):
        logger.error("SQLite operation failed: %s", exc)
        return JSONResponse({"error": "Database unavailable. Retry shortly."}, status_code=503)

    @app.api_route("/{path:path}", methods=["GET", "HEAD", "POST"], include_in_schema=False)
    def dashboard_asset(path: str, request: Request):
        if request.method == "POST" or path.startswith("api/"):
            raise HTTPException(404, "Not found")
        target = (WEB_ROOT / (path or "index.html")).resolve()
        if target.is_relative_to(WEB_ROOT) and target.is_file():
            return FileResponse(target)
        if not path or path == "index.html":
            raise HTTPException(404, "Build the dashboard with npm --prefix web run build")
        raise HTTPException(404, "Not found")

    return app


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("broker.sqlite3"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", default=8000, type=int)
    parser.add_argument("--idle-minutes", default=10, type=int, help="Idle timeout for a new database")
    parser.add_argument("--seed", default=42, type=int, help="Provider seed for a new database")
    parser.add_argument("--demo", action="store_true", help="Initialize a new database with trace jobs")
    args = parser.parse_args()
    if args.idle_minutes < 0:
        parser.error("--idle-minutes must be nonnegative")
    if args.demo:
        initial = create_demo_broker(args.idle_minutes, args.seed)
    else:
        initial = Broker(parse_utc_timestamp("2025-03-03T00:00:00Z"), args.idle_minutes, seed=args.seed)
    app = create_app(Store(args.db, initial))
    uvicorn.run(app, host=args.host, port=args.port)


if __name__ == "__main__":
    main()
