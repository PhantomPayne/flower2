"""Tests for the FastAPI REST API endpoints."""

from __future__ import annotations

import pytest
import pytest_asyncio
from httpx import AsyncClient, ASGITransport

from flower2.app import create_app
from flower2.models import TaskInfo, TaskState, WorkerInfo, QueueInfo
from flower2.state import state_store


# Reset state before each test
@pytest.fixture(autouse=True)
async def reset_state():
    """Clear the state store between tests."""
    import asyncio
    async with state_store._lock:
        state_store._tasks.clear()
        state_store._task_order.clear()
        state_store._workers.clear()
        state_store._queues.clear()
    yield


@pytest_asyncio.fixture
async def client():
    """Create a test HTTP client without starting the monitor."""
    # Patch create_monitor so lifespan doesn't try to connect to Redis
    import flower2.app as app_module
    import flower2.monitor as monitor_module

    original_create = monitor_module.create_monitor
    original_monitor = monitor_module._monitor

    class _FakeMonitor:
        def start(self, loop): pass
        def stop(self): pass

    monitor_module.create_monitor = lambda *a, **kw: _FakeMonitor()

    app = create_app()
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        yield ac

    monitor_module.create_monitor = original_create
    monitor_module._monitor = original_monitor


# ---------------------------------------------------------------------------
# Health
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_health(client):
    resp = await client.get("/healthz")
    assert resp.status_code == 200
    assert resp.json() == {"status": "ok"}


# ---------------------------------------------------------------------------
# Stats
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_stats_empty(client):
    resp = await client.get("/api/stats")
    assert resp.status_code == 200
    data = resp.json()
    assert data["workers_online"] == 0
    assert data["tasks_active"] == 0


@pytest.mark.asyncio
async def test_api_stats_with_data(client):
    await state_store.update_worker(
        WorkerInfo(hostname="w1", status="online", active_tasks=["t1"])
    )
    await state_store.update_task(TaskInfo(uuid="t1", state=TaskState.SUCCESS))

    resp = await client.get("/api/stats")
    assert resp.status_code == 200
    data = resp.json()
    assert data["workers_online"] == 1
    assert data["tasks_succeeded"] == 1


# ---------------------------------------------------------------------------
# Workers
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_workers_empty(client):
    resp = await client.get("/api/workers")
    assert resp.status_code == 200
    assert resp.json() == []


@pytest.mark.asyncio
async def test_api_workers_returns_all(client):
    await state_store.update_worker(WorkerInfo(hostname="w1", status="online"))
    await state_store.update_worker(WorkerInfo(hostname="w2", status="offline"))

    resp = await client.get("/api/workers")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 2
    hostnames = {w["hostname"] for w in data}
    assert hostnames == {"w1", "w2"}


@pytest.mark.asyncio
async def test_api_worker_by_hostname(client):
    await state_store.update_worker(WorkerInfo(hostname="w1", status="online", pid=9999))

    resp = await client.get("/api/workers/w1")
    assert resp.status_code == 200
    data = resp.json()
    assert data["hostname"] == "w1"
    assert data["pid"] == 9999


@pytest.mark.asyncio
async def test_api_worker_not_found(client):
    resp = await client.get("/api/workers/ghost")
    assert resp.status_code == 404


# ---------------------------------------------------------------------------
# Tasks
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_tasks_empty(client):
    resp = await client.get("/api/tasks")
    assert resp.status_code == 200
    assert resp.json() == []


@pytest.mark.asyncio
async def test_api_tasks_returns_data(client):
    await state_store.update_task(
        TaskInfo(uuid="abc-111", name="my.task", state=TaskState.SUCCESS)
    )
    resp = await client.get("/api/tasks")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 1
    assert data[0]["uuid"] == "abc-111"


@pytest.mark.asyncio
async def test_api_tasks_filter_state(client):
    await state_store.update_task(TaskInfo(uuid="t1", state=TaskState.SUCCESS))
    await state_store.update_task(TaskInfo(uuid="t2", state=TaskState.FAILURE))

    resp = await client.get("/api/tasks?state=SUCCESS")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 1
    assert data[0]["state"] == "SUCCESS"


@pytest.mark.asyncio
async def test_api_tasks_filter_worker(client):
    await state_store.update_task(TaskInfo(uuid="t1", worker="w1"))
    await state_store.update_task(TaskInfo(uuid="t2", worker="w2"))

    resp = await client.get("/api/tasks?worker=w1")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 1
    assert data[0]["worker"] == "w1"


@pytest.mark.asyncio
async def test_api_task_by_uuid(client):
    await state_store.update_task(
        TaskInfo(uuid="my-uuid", name="celery.tasks.add", runtime=0.42)
    )
    resp = await client.get("/api/tasks/my-uuid")
    assert resp.status_code == 200
    data = resp.json()
    assert data["uuid"] == "my-uuid"
    assert data["runtime"] == pytest.approx(0.42)


@pytest.mark.asyncio
async def test_api_task_not_found(client):
    resp = await client.get("/api/tasks/no-such-uuid")
    assert resp.status_code == 404


@pytest.mark.asyncio
async def test_api_tasks_pagination(client):
    for i in range(30):
        await state_store.update_task(TaskInfo(uuid=f"t{i:03d}"))

    resp = await client.get("/api/tasks?limit=10&offset=0")
    assert resp.status_code == 200
    assert len(resp.json()) == 10

    resp2 = await client.get("/api/tasks?limit=10&offset=10")
    assert resp2.status_code == 200
    assert len(resp2.json()) == 10

    # Ensure no overlap
    uuids1 = {t["uuid"] for t in resp.json()}
    uuids2 = {t["uuid"] for t in resp2.json()}
    assert uuids1.isdisjoint(uuids2)


# ---------------------------------------------------------------------------
# Queues
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_api_queues_empty(client):
    resp = await client.get("/api/queues")
    assert resp.status_code == 200
    assert resp.json() == []


@pytest.mark.asyncio
async def test_api_queues(client):
    await state_store.set_queues([
        QueueInfo(name="celery", messages=100),
        QueueInfo(name="high", messages=5),
    ])
    resp = await client.get("/api/queues")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data) == 2
    names = {q["name"] for q in data}
    assert names == {"celery", "high"}


# ---------------------------------------------------------------------------
# HTML pages (just smoke-test they return 200)
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_index_page(client):
    resp = await client.get("/")
    assert resp.status_code == 200
    assert "flower2" in resp.text


@pytest.mark.asyncio
async def test_tasks_page(client):
    resp = await client.get("/tasks")
    assert resp.status_code == 200


@pytest.mark.asyncio
async def test_workers_page(client):
    resp = await client.get("/workers")
    assert resp.status_code == 200
