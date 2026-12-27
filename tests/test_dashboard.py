from collections.abc import AsyncIterator

import httpx
import pytest

from jobforge import Forge
from jobforge.broker import Broker
from jobforge.dashboard.app import create_app
from jobforge.demo import jobs


@pytest.fixture
async def client(
    broker: Broker, monkeypatch: pytest.MonkeyPatch
) -> AsyncIterator[httpx.AsyncClient]:
    # The demo tasks are bound to a forge at import time; point them at the test queue.
    for attribute in ("redis", "queue", "root", "_scripts"):
        monkeypatch.setattr(jobs.forge.broker, attribute, getattr(broker, attribute))
    transport = httpx.ASGITransport(create_app(jobs.forge))
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


async def test_buttons_stats_events_and_replay(client: httpx.AsyncClient, broker: Broker) -> None:
    added = await client.post("/api/jobs", json={"kind": "fail", "count": 2})
    assert added.status_code == 202
    stats = (await client.get("/api/stats")).json()
    assert (stats["ready"], stats["unaccounted"]) == (2, 0)

    (lease,) = await broker.claim("w", 60_000, 1)
    await broker.fail(lease, "no", permanent=True)
    (dead,) = (await client.get("/api/dead")).json()
    assert dead["error"] == "no"
    whats = [event["what"] for event in (await client.get("/api/events")).json()]
    assert whats[:2] == ["dead", "claimed"]

    assert (await client.post(f"/api/dead/{lease.job_id}/replay")).status_code == 202
    again = await client.post(f"/api/dead/{lease.job_id}/replay")
    assert again.status_code == 404
    assert again.headers["content-type"] == "application/problem+json"


@pytest.mark.parametrize("body", [{"kind": "rm -rf"}, {"kind": "fail", "count": 1000}])
async def test_bad_requests_are_problem_json(client: httpx.AsyncClient, body: object) -> None:
    response = await client.post("/api/jobs", json=body)
    assert response.status_code == 422
    assert response.json()["title"]


async def test_redis_down_is_a_503() -> None:
    app = create_app(Forge("redis://127.0.0.1:1/0"))
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app), base_url="http://test"
    ) as client:
        response = await client.get("/api/stats")
    assert response.status_code == 503


async def test_page_and_docs_are_served(client: httpx.AsyncClient) -> None:
    assert "<!doctype html>" in (await client.get("/")).text.lower()
    assert (await client.get("/docs")).status_code == 200
