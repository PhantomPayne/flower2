"""Celery event receiver and periodic inspect loop.

This is the core of flower2's accuracy improvement.  The original Flower
relies heavily on polling; we instead:

1. Connect to Celery's *event stream* (real-time push from workers) to update
   task and worker state with sub-second latency.
2. Run a lightweight *inspect loop* on a background thread (Celery's inspect
   API is synchronous) to fill in data the event stream doesn't carry, such
   as queue bindings and reserved task counts.
3. If the broker is Redis, also read queue depths directly via the Redis
   client rather than relying on AMQP management plugins.
"""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from typing import TYPE_CHECKING, Any, Dict, Optional

import celery
import celery.events
import celery.events.state
from celery import Celery

from .config import settings
from .models import QueueInfo, TaskInfo, TaskState, WorkerInfo
from .state import state_store

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

_TERMINAL_STATES = {TaskState.SUCCESS, TaskState.FAILURE, TaskState.REVOKED}


def _ts(value: Any) -> Optional[float]:
    """Return a Unix timestamp float or None."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    return None


def _repr(value: Any, maxlen: int = 400) -> Optional[str]:
    if value is None:
        return None
    s = repr(value)
    return s[:maxlen] + "…" if len(s) > maxlen else s


# ---------------------------------------------------------------------------
# WebSocket broadcaster
# ---------------------------------------------------------------------------

class Broadcaster:
    """Collects asyncio queues for connected WebSocket clients and fans out
    messages to all of them."""

    def __init__(self) -> None:
        self._queues: list[asyncio.Queue] = []
        self._loop: Optional[asyncio.AbstractEventLoop] = None

    def set_loop(self, loop: asyncio.AbstractEventLoop) -> None:
        self._loop = loop

    def subscribe(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=256)
        self._queues.append(q)
        return q

    def unsubscribe(self, q: asyncio.Queue) -> None:
        try:
            self._queues.remove(q)
        except ValueError:
            pass

    def publish(self, event_type: str, data: Any) -> None:
        """Thread-safe publish: can be called from the event-receiver thread."""
        if not self._loop:
            return
        msg = {"type": event_type, "data": data, "ts": time.time()}
        for q in list(self._queues):
            try:
                self._loop.call_soon_threadsafe(q.put_nowait, msg)
            except asyncio.QueueFull:
                pass  # slow consumer – drop the message rather than blocking


broadcaster = Broadcaster()


# ---------------------------------------------------------------------------
# Task event handler
# ---------------------------------------------------------------------------

class TaskEventHandler:
    """Translates raw Celery task events into TaskInfo mutations."""

    def __init__(self, celery_state: celery.events.state.State) -> None:
        self._state = celery_state

    # Each handler is called synchronously from the event-receiver thread.

    def _get_or_create(self, uuid: str) -> TaskInfo:
        # We use asyncio.run_coroutine_threadsafe to call the async store.
        loop = broadcaster._loop
        if loop is None:
            return TaskInfo(uuid=uuid)
        future = asyncio.run_coroutine_threadsafe(state_store.get_task(uuid), loop)
        existing = future.result(timeout=2)
        return existing or TaskInfo(uuid=uuid)

    def _save(self, task: TaskInfo) -> None:
        loop = broadcaster._loop
        if loop is None:
            return
        asyncio.run_coroutine_threadsafe(state_store.update_task(task), loop)

    def _save_worker(self, worker: WorkerInfo) -> None:
        loop = broadcaster._loop
        if loop is None:
            return
        asyncio.run_coroutine_threadsafe(state_store.update_worker(worker), loop)
        broadcaster.publish("worker_updated", worker.model_dump())

    # ------------------------------------------------------------------

    def on_task_sent(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.name = event.get("name") or task.name
        task.state = TaskState.PENDING
        task.queue = event.get("queue") or task.queue
        task.args = _repr(event.get("args"))
        task.kwargs = _repr(event.get("kwargs"))
        task.eta = _ts(event.get("eta"))
        task.expires = _ts(event.get("expires"))
        task.retries = event.get("retries", 0)
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())

    def on_task_received(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.name = event.get("name") or task.name
        task.state = TaskState.RECEIVED
        task.worker = event.get("hostname") or task.worker
        task.queue = event.get("queue") or task.queue
        task.received_at = _ts(event.get("timestamp")) or time.time()
        task.args = _repr(event.get("args")) or task.args
        task.kwargs = _repr(event.get("kwargs")) or task.kwargs
        task.eta = _ts(event.get("eta"))
        task.retries = event.get("retries", task.retries)
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())

    def on_task_started(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.state = TaskState.STARTED
        task.worker = event.get("hostname") or task.worker
        task.started_at = _ts(event.get("timestamp")) or time.time()
        if task.received_at:
            task.wait_time = task.started_at - task.received_at
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())

    def on_task_succeeded(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.state = TaskState.SUCCESS
        task.succeeded_at = _ts(event.get("timestamp")) or time.time()
        task.runtime = event.get("runtime") or (
            (task.succeeded_at - task.started_at) if task.started_at else None
        )
        task.result = _repr(event.get("result"))
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())

    def on_task_failed(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.state = TaskState.FAILURE
        task.failed_at = _ts(event.get("timestamp")) or time.time()
        task.runtime = (task.failed_at - task.started_at) if task.started_at else None
        task.exception = event.get("exception")
        task.traceback = event.get("traceback")
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())

    def on_task_retried(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.state = TaskState.RETRY
        task.retried_at = _ts(event.get("timestamp")) or time.time()
        task.retries = event.get("retries", task.retries + 1)
        task.exception = event.get("exception")
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())

    def on_task_revoked(self, event: Dict[str, Any]) -> None:
        task = self._get_or_create(event["uuid"])
        task.state = TaskState.REVOKED
        task.revoked_at = _ts(event.get("timestamp")) or time.time()
        self._save(task)
        broadcaster.publish("task_updated", task.model_dump())


# ---------------------------------------------------------------------------
# Worker event handler
# ---------------------------------------------------------------------------

class WorkerEventHandler:
    def _get_or_create(self, hostname: str) -> WorkerInfo:
        loop = broadcaster._loop
        if loop is None:
            return WorkerInfo(hostname=hostname)
        future = asyncio.run_coroutine_threadsafe(state_store.get_worker(hostname), loop)
        existing = future.result(timeout=2)
        return existing or WorkerInfo(hostname=hostname)

    def _save(self, worker: WorkerInfo) -> None:
        loop = broadcaster._loop
        if loop is None:
            return
        asyncio.run_coroutine_threadsafe(state_store.update_worker(worker), loop)
        broadcaster.publish("worker_updated", worker.model_dump())

    def on_worker_online(self, event: Dict[str, Any]) -> None:
        worker = self._get_or_create(event["hostname"])
        worker.status = "online"
        worker.heartbeat_at = _ts(event.get("timestamp")) or time.time()
        self._save(worker)

    def on_worker_heartbeat(self, event: Dict[str, Any]) -> None:
        worker = self._get_or_create(event["hostname"])
        worker.status = "online"
        worker.heartbeat_at = _ts(event.get("timestamp")) or time.time()
        worker.active_tasks = event.get("active", [])
        worker.tasks_completed = event.get("processed", worker.tasks_completed)
        self._save(worker)

    def on_worker_offline(self, event: Dict[str, Any]) -> None:
        hostname = event["hostname"]
        loop = broadcaster._loop
        if loop:
            asyncio.run_coroutine_threadsafe(
                state_store.mark_worker_offline(hostname), loop
            )
        broadcaster.publish(
            "worker_updated",
            {"hostname": hostname, "status": "offline", "last_updated": time.time()},
        )


# ---------------------------------------------------------------------------
# Main monitor class
# ---------------------------------------------------------------------------

class CeleryMonitor:
    """Manages the event-receiver thread and the inspect loop."""

    def __init__(self, app: Celery) -> None:
        self._app = app
        self._task_handler = TaskEventHandler(celery.events.state.State())
        self._worker_handler = WorkerEventHandler()
        self._receiver_thread: Optional[threading.Thread] = None
        self._inspect_task: Optional[asyncio.Task] = None
        self._stop_event = threading.Event()

    # ------------------------------------------------------------------
    # Lifecycle
    # ------------------------------------------------------------------

    def start(self, loop: asyncio.AbstractEventLoop) -> None:
        """Start background threads/tasks.  Call once the event loop is running."""
        broadcaster.set_loop(loop)
        if settings.enable_events:
            self._receiver_thread = threading.Thread(
                target=self._run_receiver, daemon=True, name="flower2-event-receiver"
            )
            self._receiver_thread.start()
        self._inspect_task = loop.create_task(self._inspect_loop())

    def stop(self) -> None:
        self._stop_event.set()
        if self._inspect_task:
            self._inspect_task.cancel()

    # ------------------------------------------------------------------
    # Event receiver (blocking, runs in thread)
    # ------------------------------------------------------------------

    def _run_receiver(self) -> None:
        logger.info("Starting Celery event receiver …")
        handlers = {
            "task-sent": self._task_handler.on_task_sent,
            "task-received": self._task_handler.on_task_received,
            "task-started": self._task_handler.on_task_started,
            "task-succeeded": self._task_handler.on_task_succeeded,
            "task-failed": self._task_handler.on_task_failed,
            "task-retried": self._task_handler.on_task_retried,
            "task-revoked": self._task_handler.on_task_revoked,
            "worker-online": self._worker_handler.on_worker_online,
            "worker-heartbeat": self._worker_handler.on_worker_heartbeat,
            "worker-offline": self._worker_handler.on_worker_offline,
        }

        while not self._stop_event.is_set():
            try:
                with self._app.connection() as conn:
                    recv = self._app.events.Receiver(conn, handlers=handlers)
                    recv.capture(limit=None, timeout=2, wakeup=True)
            except Exception as exc:  # pragma: no cover
                if self._stop_event.is_set():
                    break
                logger.warning("Event receiver disconnected (%s), reconnecting …", exc)
                time.sleep(2)

        logger.info("Celery event receiver stopped.")

    # ------------------------------------------------------------------
    # Inspect loop (async, runs in event loop)
    # ------------------------------------------------------------------

    async def _inspect_loop(self) -> None:
        """Periodically call Celery inspect to get worker/queue details."""
        while True:
            try:
                await asyncio.sleep(settings.inspect_interval)
                await self._do_inspect()
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.debug("Inspect error: %s", exc)

    async def _do_inspect(self) -> None:
        loop = asyncio.get_running_loop()
        try:
            result = await loop.run_in_executor(None, self._inspect_sync)
            if result:
                await self._apply_inspect_result(result)
        except Exception as exc:
            logger.debug("Inspect failed: %s", exc)

    def _inspect_sync(self) -> Optional[Dict[str, Any]]:
        """Run synchronous Celery inspect calls (called in executor)."""
        inspect = self._app.control.inspect(timeout=3)
        try:
            active = inspect.active() or {}
            reserved = inspect.reserved() or {}
            stats = inspect.stats() or {}
            registered = inspect.registered() or {}
            active_queues = inspect.active_queues() or {}
            return {
                "active": active,
                "reserved": reserved,
                "stats": stats,
                "registered": registered,
                "active_queues": active_queues,
            }
        except Exception as exc:
            logger.debug("Celery inspect error: %s", exc)
            return None

    async def _apply_inspect_result(self, result: Dict[str, Any]) -> None:
        active = result.get("active", {})
        reserved = result.get("reserved", {})
        stats = result.get("stats", {})
        active_queues = result.get("active_queues", {})

        all_hostnames = set(active) | set(reserved) | set(stats)

        for hostname in all_hostnames:
            worker = await state_store.get_worker(hostname) or WorkerInfo(hostname=hostname)
            worker.status = "online"
            worker.active_tasks = [t["id"] for t in active.get(hostname, [])]
            worker.reserved_tasks = [t["id"] for t in reserved.get(hostname, [])]

            wstats = stats.get(hostname, {})
            worker.pid = wstats.get("pid")
            worker.concurrency = wstats.get("pool", {}).get("max-concurrency")
            worker.pool_implementation = wstats.get("pool", {}).get("implementation")
            total = wstats.get("total", {})
            worker.tasks_completed = sum(total.values()) if total else worker.tasks_completed

            queues = active_queues.get(hostname, [])
            worker.queues = [q.get("name", "") for q in queues if q.get("name")]

            await state_store.update_worker(worker)

        # Broadcast updated stats
        stats_snapshot = await state_store.get_stats()
        broadcaster.publish("stats_updated", stats_snapshot.model_dump())

        # Also try to get Redis queue depths
        await self._refresh_queue_depths(active_queues)

    async def _refresh_queue_depths(self, active_queues: Dict[str, Any]) -> None:
        """Read queue depths from Redis if the broker is Redis."""
        if not settings.broker_url.startswith("redis"):
            return
        try:
            import redis as _redis

            url = settings.broker_url
            client = _redis.from_url(url, decode_responses=True)
            queue_names: set[str] = set()
            for qs in active_queues.values():
                for q in qs:
                    if q.get("name"):
                        queue_names.add(q["name"])
            # Also always include "celery" default queue
            queue_names.add("celery")

            queue_infos = []
            try:
                for name in queue_names:
                    try:
                        depth = client.llen(name)
                        queue_infos.append(QueueInfo(name=name, messages=depth))
                    except Exception:
                        pass
            finally:
                client.close()
            if queue_infos:
                await state_store.set_queues(queue_infos)
                for qi in queue_infos:
                    broadcaster.publish("queue_updated", qi.model_dump())
        except ImportError:
            pass
        except Exception as exc:
            logger.debug("Redis queue depth refresh failed: %s", exc)


# ---------------------------------------------------------------------------
# Module-level singleton (created lazily in app.py)
# ---------------------------------------------------------------------------

_monitor: Optional[CeleryMonitor] = None


def get_monitor() -> Optional[CeleryMonitor]:
    return _monitor


def create_monitor(broker_url: str) -> CeleryMonitor:
    global _monitor
    app = Celery(broker=broker_url, backend=settings.result_backend)
    app.config_from_object(
        {
            "broker_url": broker_url,
            "result_backend": settings.result_backend,
            "task_serializer": "json",
            "accept_content": ["json"],
            "event_serializer": "json",
            "worker_send_task_events": True,
            "task_send_sent_event": True,
        }
    )
    _monitor = CeleryMonitor(app)
    return _monitor
