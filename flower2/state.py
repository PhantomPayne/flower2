"""In-memory state store for Celery tasks and workers.

This module is the single source of truth for flower2.  The Celery event
receiver writes here; the FastAPI handlers read from here.  Everything is
kept in plain Python dicts protected by asyncio locks so there is no need
for an external state store.
"""

from __future__ import annotations

import asyncio
import collections
import logging
import time
from typing import Dict, Iterable, List, Optional

from .config import settings
from .models import ClusterStats, QueueInfo, TaskInfo, TaskState, WorkerInfo

logger = logging.getLogger(__name__)


class StateStore:
    """Thread-safe (asyncio) in-memory store for all cluster state."""

    def __init__(self, max_tasks: int = 10_000) -> None:
        self._max_tasks = max_tasks

        # Keyed by task UUID
        self._tasks: Dict[str, TaskInfo] = {}
        # Ordered insertion; used to evict oldest completed tasks when full
        self._task_order: collections.deque[str] = collections.deque()

        # Keyed by worker hostname
        self._workers: Dict[str, WorkerInfo] = {}

        # Keyed by queue name
        self._queues: Dict[str, QueueInfo] = {}

        self._lock = asyncio.Lock()

    # ------------------------------------------------------------------
    # Task mutations
    # ------------------------------------------------------------------

    async def update_task(self, task: TaskInfo) -> None:
        async with self._lock:
            is_new = task.uuid not in self._tasks
            task.last_updated = time.time()
            self._tasks[task.uuid] = task
            if is_new:
                self._task_order.append(task.uuid)
                self._evict_if_needed()

    def _evict_if_needed(self) -> None:
        """Remove oldest completed tasks when we exceed max_tasks."""
        while len(self._tasks) > self._max_tasks:
            oldest = self._task_order.popleft()
            task = self._tasks.get(oldest)
            # Only evict tasks that have reached a terminal state
            if task and task.state in (
                TaskState.SUCCESS,
                TaskState.FAILURE,
                TaskState.REVOKED,
            ):
                del self._tasks[oldest]
            else:
                # Put it back; we'll evict it later
                self._task_order.append(oldest)
                break  # avoid infinite loop

    async def get_task(self, uuid: str) -> Optional[TaskInfo]:
        async with self._lock:
            return self._tasks.get(uuid)

    async def get_tasks(
        self,
        *,
        state: Optional[str] = None,
        worker: Optional[str] = None,
        name: Optional[str] = None,
        limit: int = 100,
        offset: int = 0,
    ) -> List[TaskInfo]:
        async with self._lock:
            tasks = list(self._tasks.values())

        # Filter
        if state:
            tasks = [t for t in tasks if t.state == state]
        if worker:
            tasks = [t for t in tasks if t.worker == worker]
        if name:
            name_lower = name.lower()
            tasks = [t for t in tasks if t.name and name_lower in t.name.lower()]

        # Sort newest first
        tasks.sort(key=lambda t: t.last_updated, reverse=True)
        return tasks[offset : offset + limit]

    async def task_count(self) -> int:
        async with self._lock:
            return len(self._tasks)

    # ------------------------------------------------------------------
    # Worker mutations
    # ------------------------------------------------------------------

    async def update_worker(self, worker: WorkerInfo) -> None:
        async with self._lock:
            worker.last_updated = time.time()
            self._workers[worker.hostname] = worker

    async def get_worker(self, hostname: str) -> Optional[WorkerInfo]:
        async with self._lock:
            return self._workers.get(hostname)

    async def get_workers(self) -> List[WorkerInfo]:
        async with self._lock:
            return list(self._workers.values())

    async def mark_worker_offline(self, hostname: str) -> None:
        async with self._lock:
            worker = self._workers.get(hostname)
            if worker:
                worker.status = "offline"
                worker.active_tasks = []
                worker.reserved_tasks = []
                worker.last_updated = time.time()

    # ------------------------------------------------------------------
    # Queue mutations
    # ------------------------------------------------------------------

    async def set_queues(self, queues: Iterable[QueueInfo]) -> None:
        async with self._lock:
            self._queues = {q.name: q for q in queues}

    async def get_queues(self) -> List[QueueInfo]:
        async with self._lock:
            return list(self._queues.values())

    # ------------------------------------------------------------------
    # Aggregate statistics
    # ------------------------------------------------------------------

    async def get_stats(self) -> ClusterStats:
        async with self._lock:
            workers = list(self._workers.values())
            tasks = list(self._tasks.values())
            queues = list(self._queues.values())

        online = [w for w in workers if w.status == "online"]
        offline = [w for w in workers if w.status != "online"]

        state_counts: Dict[str, int] = collections.Counter(
            str(t.state) for t in tasks
        )

        return ClusterStats(
            workers_online=len(online),
            workers_offline=len(offline),
            tasks_active=sum(len(w.active_tasks) for w in online),
            tasks_reserved=sum(len(w.reserved_tasks) for w in online),
            tasks_succeeded=state_counts.get(TaskState.SUCCESS, 0),
            tasks_failed=state_counts.get(TaskState.FAILURE, 0),
            tasks_retried=state_counts.get(TaskState.RETRY, 0),
            tasks_revoked=state_counts.get(TaskState.REVOKED, 0),
            queued_messages=sum(q.messages for q in queues),
        )


# Module-level singleton
state_store = StateStore(max_tasks=settings.max_tasks)
