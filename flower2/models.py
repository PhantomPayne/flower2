"""Pydantic/dataclass models used throughout flower2."""

from __future__ import annotations

import time
from enum import Enum
from typing import Any, Dict, List, Optional

from pydantic import BaseModel, ConfigDict, Field


class TaskState(str, Enum):
    """Possible task lifecycle states (superset of Celery built-ins)."""

    PENDING = "PENDING"
    RECEIVED = "RECEIVED"
    STARTED = "STARTED"
    SUCCESS = "SUCCESS"
    FAILURE = "FAILURE"
    REVOKED = "REVOKED"
    RETRY = "RETRY"
    UNKNOWN = "UNKNOWN"

    @classmethod
    def from_celery(cls, state: str) -> "TaskState":
        try:
            return cls(state.upper())
        except ValueError:
            return cls.UNKNOWN


class TaskInfo(BaseModel):
    """Snapshot of a single Celery task."""

    uuid: str
    name: Optional[str] = None
    state: TaskState = TaskState.PENDING
    worker: Optional[str] = None
    queue: Optional[str] = None

    # Timestamps (Unix epoch floats, None if not yet reached that stage)
    received_at: Optional[float] = None
    started_at: Optional[float] = None
    succeeded_at: Optional[float] = None
    failed_at: Optional[float] = None
    retried_at: Optional[float] = None
    revoked_at: Optional[float] = None

    # Durations in seconds
    wait_time: Optional[float] = None    # time from received → started
    runtime: Optional[float] = None      # time from started → terminal state

    # Payload / result (kept small)
    args: Optional[str] = None           # repr, not the actual object
    kwargs: Optional[str] = None
    result: Optional[str] = None         # repr of return value or exception
    exception: Optional[str] = None
    traceback: Optional[str] = None

    retries: int = 0
    eta: Optional[float] = None
    expires: Optional[float] = None

    # Internal: last time this record was touched
    last_updated: float = Field(default_factory=time.time)

    model_config = ConfigDict(use_enum_values=True)



class WorkerInfo(BaseModel):
    """Snapshot of a single Celery worker."""

    hostname: str
    status: str = "offline"            # "online" | "offline"
    pid: Optional[int] = None
    software_version: Optional[str] = None
    transport: Optional[str] = None
    broker: Optional[str] = None

    # Queues this worker consumes from
    queues: List[str] = Field(default_factory=list)

    # Concurrency settings
    concurrency: Optional[int] = None
    pool_implementation: Optional[str] = None

    # Running / reserved tasks
    active_tasks: List[str] = Field(default_factory=list)    # list of UUIDs
    reserved_tasks: List[str] = Field(default_factory=list)

    # Counters (cumulative since worker started)
    tasks_completed: int = 0
    tasks_failed: int = 0

    # Timing
    heartbeat_at: Optional[float] = None
    last_updated: float = Field(default_factory=time.time)


class QueueInfo(BaseModel):
    """Depth snapshot of a single broker queue."""

    name: str
    messages: int = 0
    consumers: int = 0
    last_updated: float = Field(default_factory=time.time)


class ClusterStats(BaseModel):
    """Aggregate cluster-wide statistics."""

    workers_online: int = 0
    workers_offline: int = 0
    tasks_active: int = 0
    tasks_reserved: int = 0
    tasks_succeeded: int = 0
    tasks_failed: int = 0
    tasks_retried: int = 0
    tasks_revoked: int = 0
    queued_messages: int = 0


# ---------------------------------------------------------------------------
# WebSocket event envelopes
# ---------------------------------------------------------------------------

class WSEventType(str, Enum):
    TASK_UPDATED = "task_updated"
    WORKER_UPDATED = "worker_updated"
    QUEUE_UPDATED = "queue_updated"
    STATS_UPDATED = "stats_updated"
    HEARTBEAT = "heartbeat"


class WSEvent(BaseModel):
    type: WSEventType
    data: Dict[str, Any]
    ts: float = Field(default_factory=time.time)
