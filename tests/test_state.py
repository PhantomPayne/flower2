"""Tests for the in-memory state store."""

from __future__ import annotations

import time

import pytest

from flower2.models import TaskInfo, TaskState, WorkerInfo, QueueInfo
from flower2.state import StateStore


@pytest.fixture
def store():
    return StateStore(max_tasks=100)


# ---------------------------------------------------------------------------
# Task tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_and_get_task(store):
    task = TaskInfo(uuid="abc-123", name="my.task", state=TaskState.STARTED)
    await store.update_task(task)

    result = await store.get_task("abc-123")
    assert result is not None
    assert result.uuid == "abc-123"
    assert result.name == "my.task"
    assert result.state == TaskState.STARTED


@pytest.mark.asyncio
async def test_get_task_not_found(store):
    result = await store.get_task("no-such-uuid")
    assert result is None


@pytest.mark.asyncio
async def test_get_tasks_filter_by_state(store):
    await store.update_task(TaskInfo(uuid="t1", state=TaskState.SUCCESS))
    await store.update_task(TaskInfo(uuid="t2", state=TaskState.FAILURE))
    await store.update_task(TaskInfo(uuid="t3", state=TaskState.SUCCESS))

    successes = await store.get_tasks(state=TaskState.SUCCESS)
    assert len(successes) == 2
    assert all(t.state == TaskState.SUCCESS for t in successes)

    failures = await store.get_tasks(state=TaskState.FAILURE)
    assert len(failures) == 1


@pytest.mark.asyncio
async def test_get_tasks_filter_by_worker(store):
    await store.update_task(TaskInfo(uuid="t1", worker="worker@host1"))
    await store.update_task(TaskInfo(uuid="t2", worker="worker@host2"))
    await store.update_task(TaskInfo(uuid="t3", worker="worker@host1"))

    host1_tasks = await store.get_tasks(worker="worker@host1")
    assert len(host1_tasks) == 2

    host2_tasks = await store.get_tasks(worker="worker@host2")
    assert len(host2_tasks) == 1


@pytest.mark.asyncio
async def test_get_tasks_filter_by_name(store):
    await store.update_task(TaskInfo(uuid="t1", name="app.tasks.send_email"))
    await store.update_task(TaskInfo(uuid="t2", name="app.tasks.process_payment"))
    await store.update_task(TaskInfo(uuid="t3", name="app.tasks.send_sms"))

    email_tasks = await store.get_tasks(name="send")
    assert len(email_tasks) == 2


@pytest.mark.asyncio
async def test_get_tasks_pagination(store):
    for i in range(20):
        await store.update_task(TaskInfo(uuid=f"t{i:02d}", name="my.task"))

    page1 = await store.get_tasks(limit=10, offset=0)
    page2 = await store.get_tasks(limit=10, offset=10)

    assert len(page1) == 10
    assert len(page2) == 10
    # No overlap
    uuids1 = {t.uuid for t in page1}
    uuids2 = {t.uuid for t in page2}
    assert uuids1.isdisjoint(uuids2)


@pytest.mark.asyncio
async def test_task_count(store):
    assert await store.task_count() == 0
    await store.update_task(TaskInfo(uuid="t1"))
    await store.update_task(TaskInfo(uuid="t2"))
    assert await store.task_count() == 2


@pytest.mark.asyncio
async def test_eviction_of_completed_tasks(store):
    """Oldest completed tasks should be evicted when max_tasks is reached."""
    small_store = StateStore(max_tasks=5)
    # Fill with completed tasks
    for i in range(5):
        await small_store.update_task(
            TaskInfo(uuid=f"done-{i}", state=TaskState.SUCCESS)
        )
    assert await small_store.task_count() == 5

    # Add one more – should evict the oldest completed task
    await small_store.update_task(TaskInfo(uuid="new-task", state=TaskState.STARTED))
    count = await small_store.task_count()
    assert count <= 5


@pytest.mark.asyncio
async def test_update_task_overwrites_existing(store):
    task = TaskInfo(uuid="t1", state=TaskState.STARTED)
    await store.update_task(task)

    updated = TaskInfo(uuid="t1", state=TaskState.SUCCESS, runtime=1.23)
    await store.update_task(updated)

    result = await store.get_task("t1")
    assert result.state == TaskState.SUCCESS
    assert result.runtime == 1.23


# ---------------------------------------------------------------------------
# Worker tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_update_and_get_worker(store):
    worker = WorkerInfo(hostname="celery@host1", status="online", pid=1234)
    await store.update_worker(worker)

    result = await store.get_worker("celery@host1")
    assert result is not None
    assert result.hostname == "celery@host1"
    assert result.status == "online"
    assert result.pid == 1234


@pytest.mark.asyncio
async def test_get_worker_not_found(store):
    result = await store.get_worker("no-such-worker")
    assert result is None


@pytest.mark.asyncio
async def test_get_workers_returns_all(store):
    await store.update_worker(WorkerInfo(hostname="w1"))
    await store.update_worker(WorkerInfo(hostname="w2"))
    workers = await store.get_workers()
    assert len(workers) == 2
    assert {w.hostname for w in workers} == {"w1", "w2"}


@pytest.mark.asyncio
async def test_mark_worker_offline(store):
    worker = WorkerInfo(
        hostname="w1",
        status="online",
        active_tasks=["t1", "t2"],
        reserved_tasks=["t3"],
    )
    await store.update_worker(worker)
    await store.mark_worker_offline("w1")

    result = await store.get_worker("w1")
    assert result.status == "offline"
    assert result.active_tasks == []
    assert result.reserved_tasks == []


@pytest.mark.asyncio
async def test_mark_worker_offline_nonexistent(store):
    """Should be a no-op for unknown workers."""
    await store.mark_worker_offline("ghost@host")  # should not raise


# ---------------------------------------------------------------------------
# Queue tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_set_and_get_queues(store):
    queues = [
        QueueInfo(name="celery", messages=42),
        QueueInfo(name="priority", messages=7),
    ]
    await store.set_queues(queues)

    result = await store.get_queues()
    assert len(result) == 2
    names = {q.name for q in result}
    assert names == {"celery", "priority"}


@pytest.mark.asyncio
async def test_set_queues_replaces_existing(store):
    await store.set_queues([QueueInfo(name="old", messages=100)])
    await store.set_queues([QueueInfo(name="new", messages=5)])

    queues = await store.get_queues()
    assert len(queues) == 1
    assert queues[0].name == "new"


# ---------------------------------------------------------------------------
# Stats tests
# ---------------------------------------------------------------------------

@pytest.mark.asyncio
async def test_stats_empty(store):
    stats = await store.get_stats()
    assert stats.workers_online == 0
    assert stats.workers_offline == 0
    assert stats.tasks_active == 0


@pytest.mark.asyncio
async def test_stats_counts(store):
    await store.update_worker(
        WorkerInfo(hostname="w1", status="online", active_tasks=["t1", "t2"])
    )
    await store.update_worker(
        WorkerInfo(hostname="w2", status="offline")
    )
    await store.update_task(TaskInfo(uuid="t1", state=TaskState.SUCCESS))
    await store.update_task(TaskInfo(uuid="t2", state=TaskState.FAILURE))
    await store.update_task(TaskInfo(uuid="t3", state=TaskState.FAILURE))
    await store.update_task(TaskInfo(uuid="t4", state=TaskState.RETRY))
    await store.set_queues([QueueInfo(name="celery", messages=10)])

    stats = await store.get_stats()
    assert stats.workers_online == 1
    assert stats.workers_offline == 1
    assert stats.tasks_active == 2
    assert stats.tasks_succeeded == 1
    assert stats.tasks_failed == 2
    assert stats.tasks_retried == 1
    assert stats.queued_messages == 10
