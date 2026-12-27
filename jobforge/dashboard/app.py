"""Dashboard API and page. It has no login: keep it on a private network."""

from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from dataclasses import asdict
from http import HTTPStatus
from pathlib import Path
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import FileResponse, JSONResponse, Response
from pydantic import BaseModel, Field
from redis.exceptions import RedisError
from starlette.exceptions import HTTPException as StarletteHTTPException

from jobforge.demo.jobs import BUTTONS, Note
from jobforge.demo.jobs import forge as demo_forge
from jobforge.forge import Forge

PAGE = Path(__file__).parent / "static" / "index.html"


class AddJobs(BaseModel):
    kind: Literal["succeed", "fail", "crash_once", "crash_always"]
    count: int = Field(default=1, ge=1, le=100)


class Added(BaseModel):
    job_ids: list[str]


class StatsOut(BaseModel):
    ready: int
    scheduled: int
    retrying: int
    running: int
    dead: int
    accepted: int
    completed: int
    failed_attempts: int
    expired_leases: int
    fenced_off: int
    unaccounted: int
    completed_last_minute: int
    per_bucket: list[int]


class DeadOut(BaseModel):
    job_id: str
    name: str
    payload: str
    error: str
    failures: int
    crashes: int
    died_at_ms: int


class EventOut(BaseModel):
    at_ms: int
    what: str
    fence: str
    job_id: str
    name: str
    detail: str


def _problem(status: int, detail: Any) -> JSONResponse:
    """RFC 7807 error body."""
    title = HTTPStatus(status).phrase
    body = {"type": "about:blank", "title": title, "status": status, "detail": detail}
    return JSONResponse(body, status_code=status, media_type="application/problem+json")


def create_app(forge: Forge = demo_forge) -> FastAPI:
    broker = forge.broker

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        yield
        await forge.close()

    app = FastAPI(title="JobForge", version="0.1.0", lifespan=lifespan)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(_: Request, error: StarletteHTTPException) -> Response:
        return _problem(error.status_code, error.detail)

    @app.exception_handler(RequestValidationError)
    async def invalid(_: Request, error: RequestValidationError) -> Response:
        reasons = [f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in error.errors()]
        return _problem(422, "; ".join(reasons))

    @app.exception_handler(RedisError)
    async def redis_down(_: Request, __: RedisError) -> Response:
        return _problem(503, "Redis is not answering")

    @app.middleware("http")
    async def no_store(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        response = await call_next(request)
        response.headers["Cache-Control"] = "no-store"
        return response

    @app.get("/", include_in_schema=False)
    async def page() -> FileResponse:
        return FileResponse(PAGE)

    @app.get("/api/health", tags=["service"])
    async def health() -> dict[str, str]:
        await broker.redis.ping()
        return {"status": "ok"}

    @app.get("/api/stats", tags=["queue"])
    async def stats() -> StatsOut:
        current = await broker.stats()
        return StatsOut(
            **asdict(current),
            unaccounted=current.unaccounted,
            completed_last_minute=current.per_minute,
        )

    @app.get("/api/events", tags=["queue"])
    async def events(limit: int = 30) -> list[EventOut]:
        return [EventOut(**asdict(e)) for e in await broker.events(min(max(limit, 1), 100))]

    @app.post("/api/jobs", status_code=202, tags=["jobs"])
    async def add_jobs(body: AddJobs) -> Added:
        task = BUTTONS[body.kind]
        ids = [(await task.enqueue(Note(number=n))).job_id for n in range(body.count)]
        return Added(job_ids=ids)

    @app.get("/api/dead", tags=["jobs"])
    async def dead(limit: int = 20) -> list[DeadOut]:
        return [DeadOut(**asdict(job)) for job in await broker.dead(min(max(limit, 1), 100))]

    @app.post("/api/dead/{job_id}/replay", status_code=202, tags=["jobs"])
    async def replay(job_id: str) -> Added:
        verdict = await broker.replay(job_id)
        if verdict == "not_dead":
            raise HTTPException(404, "no dead job with this id")
        if verdict == "conflict":
            raise HTTPException(409, "another job with the same unique key is pending")
        return Added(job_ids=[job_id])

    return app
