"""Prometheus metrics for flower2.

Exposes a /metrics endpoint with:
- Task state counters (by task name and state)
- Task duration histograms (wait time + runtime)
- Worker status gauges
- Queue depth gauges
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

logger = logging.getLogger(__name__)

try:
    from prometheus_client import (
        CONTENT_TYPE_LATEST,
        CollectorRegistry,
        Counter,
        Gauge,
        Histogram,
        generate_latest,
    )
    _PROMETHEUS_AVAILABLE = True
except ImportError:  # pragma: no cover
    _PROMETHEUS_AVAILABLE = False
    logger.warning("prometheus_client not installed; /metrics will be disabled")

if TYPE_CHECKING:
    pass


def _make_registry() -> "CollectorRegistry":  # type: ignore[name-defined]
    if not _PROMETHEUS_AVAILABLE:
        return None  # type: ignore

    registry = CollectorRegistry()

    # ---- Task counters ----
    registry._flower2_tasks_total = Counter(  # type: ignore[attr-defined]
        "flower2_tasks_total",
        "Total number of tasks by name and state",
        ["task_name", "state"],
        registry=registry,
    )
    registry._flower2_task_wait_seconds = Histogram(  # type: ignore[attr-defined]
        "flower2_task_wait_seconds",
        "Time between task received and started (queue wait time)",
        ["task_name"],
        buckets=[0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300],
        registry=registry,
    )
    registry._flower2_task_runtime_seconds = Histogram(  # type: ignore[attr-defined]
        "flower2_task_runtime_seconds",
        "Task execution time in seconds",
        ["task_name"],
        buckets=[0.01, 0.05, 0.1, 0.5, 1, 5, 10, 30, 60, 300, 600],
        registry=registry,
    )

    # ---- Worker gauges ----
    registry._flower2_workers_online = Gauge(  # type: ignore[attr-defined]
        "flower2_workers_online",
        "Number of online workers",
        registry=registry,
    )
    registry._flower2_workers_active_tasks = Gauge(  # type: ignore[attr-defined]
        "flower2_workers_active_tasks",
        "Number of currently executing tasks across all workers",
        registry=registry,
    )

    # ---- Queue depth gauges ----
    registry._flower2_queue_messages = Gauge(  # type: ignore[attr-defined]
        "flower2_queue_messages",
        "Number of messages waiting in the queue",
        ["queue_name"],
        registry=registry,
    )

    return registry


class MetricsCollector:
    """Listens to state changes and updates Prometheus counters."""

    def __init__(self) -> None:
        if not _PROMETHEUS_AVAILABLE:
            self.registry = None
            return
        self.registry = _make_registry()

    # Called by the monitor whenever task state changes

    def record_task_state(self, task_name: str, state: str) -> None:
        if not self.registry:
            return
        try:
            self.registry._flower2_tasks_total.labels(
                task_name=task_name or "unknown", state=state
            ).inc()
        except Exception as exc:
            logger.debug("Metrics error: %s", exc)

    def record_wait_time(self, task_name: str, seconds: float) -> None:
        if not self.registry:
            return
        try:
            self.registry._flower2_task_wait_seconds.labels(
                task_name=task_name or "unknown"
            ).observe(seconds)
        except Exception as exc:
            logger.debug("Metrics error: %s", exc)

    def record_runtime(self, task_name: str, seconds: float) -> None:
        if not self.registry:
            return
        try:
            self.registry._flower2_task_runtime_seconds.labels(
                task_name=task_name or "unknown"
            ).observe(seconds)
        except Exception as exc:
            logger.debug("Metrics error: %s", exc)

    def update_worker_gauges(self, online: int, active_tasks: int) -> None:
        if not self.registry:
            return
        try:
            self.registry._flower2_workers_online.set(online)
            self.registry._flower2_workers_active_tasks.set(active_tasks)
        except Exception as exc:
            logger.debug("Metrics error: %s", exc)

    def update_queue_gauge(self, queue_name: str, messages: int) -> None:
        if not self.registry:
            return
        try:
            self.registry._flower2_queue_messages.labels(queue_name=queue_name).set(messages)
        except Exception as exc:
            logger.debug("Metrics error: %s", exc)

    def generate(self) -> tuple[bytes, str]:
        """Return (body_bytes, content_type) for the /metrics response."""
        if not _PROMETHEUS_AVAILABLE or not self.registry:
            return b"# prometheus_client not installed\n", "text/plain"
        return generate_latest(self.registry), CONTENT_TYPE_LATEST


metrics_collector = MetricsCollector()
