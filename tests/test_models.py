"""Tests for models and TaskState helpers."""

from __future__ import annotations

import time

import pytest

from flower2.models import (
    ClusterStats,
    QueueInfo,
    TaskInfo,
    TaskState,
    WorkerInfo,
    WSEvent,
    WSEventType,
)


def test_task_state_from_celery_known():
    assert TaskState.from_celery("SUCCESS") == TaskState.SUCCESS
    assert TaskState.from_celery("failure") == TaskState.FAILURE
    assert TaskState.from_celery("STARTED") == TaskState.STARTED


def test_task_state_from_celery_unknown():
    assert TaskState.from_celery("BOGUS") == TaskState.UNKNOWN
    assert TaskState.from_celery("") == TaskState.UNKNOWN


def test_task_info_defaults():
    task = TaskInfo(uuid="test-uuid")
    assert task.state == TaskState.PENDING
    assert task.retries == 0
    assert task.runtime is None
    assert task.wait_time is None
    assert task.last_updated > 0


def test_task_info_serialization():
    task = TaskInfo(
        uuid="t1",
        name="myapp.add",
        state=TaskState.SUCCESS,
        runtime=1.5,
        wait_time=0.3,
    )
    d = task.model_dump()
    assert d["uuid"] == "t1"
    assert d["state"] == "SUCCESS"
    assert d["runtime"] == 1.5
    assert d["wait_time"] == 0.3


def test_worker_info_defaults():
    w = WorkerInfo(hostname="celery@host")
    assert w.status == "offline"
    assert w.queues == []
    assert w.active_tasks == []
    assert w.tasks_completed == 0


def test_queue_info():
    q = QueueInfo(name="celery", messages=42)
    assert q.name == "celery"
    assert q.messages == 42


def test_cluster_stats_defaults():
    s = ClusterStats()
    assert s.workers_online == 0
    assert s.tasks_failed == 0
    assert s.queued_messages == 0


def test_ws_event_type_values():
    assert WSEventType.TASK_UPDATED == "task_updated"
    assert WSEventType.WORKER_UPDATED == "worker_updated"
    assert WSEventType.STATS_UPDATED == "stats_updated"


def test_ws_event_has_timestamp():
    before = time.time()
    event = WSEvent(type=WSEventType.HEARTBEAT, data={})
    after = time.time()
    assert before <= event.ts <= after
