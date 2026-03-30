"""Configuration management for flower2."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass
class Settings:
    """All flower2 configuration, resolved from environment variables."""

    # Celery / broker
    broker_url: str = field(
        default_factory=lambda: os.environ.get("CELERY_BROKER_URL", "redis://localhost:6379/0")
    )
    result_backend: str = field(
        default_factory=lambda: os.environ.get("CELERY_RESULT_BACKEND", "redis://localhost:6379/1")
    )

    # Server
    host: str = field(default_factory=lambda: os.environ.get("FLOWER2_HOST", "0.0.0.0"))
    port: int = field(default_factory=lambda: int(os.environ.get("FLOWER2_PORT", "5555")))

    # State retention – how many completed tasks to keep in memory per worker
    max_tasks: int = field(
        default_factory=lambda: int(os.environ.get("FLOWER2_MAX_TASKS", "10000"))
    )

    # How often (seconds) to refresh worker heartbeat / inspect data
    inspect_interval: float = field(
        default_factory=lambda: float(os.environ.get("FLOWER2_INSPECT_INTERVAL", "5.0"))
    )

    # Prometheus metrics path (set to empty string to disable)
    metrics_path: str = field(
        default_factory=lambda: os.environ.get("FLOWER2_METRICS_PATH", "/metrics")
    )

    # Whether to enable the Celery event receiver
    enable_events: bool = field(
        default_factory=lambda: os.environ.get("FLOWER2_ENABLE_EVENTS", "true").lower() == "true"
    )

    # Basic auth (optional) – set both to enable
    basic_auth_user: str = field(
        default_factory=lambda: os.environ.get("FLOWER2_BASIC_AUTH_USER", "")
    )
    basic_auth_password: str = field(
        default_factory=lambda: os.environ.get("FLOWER2_BASIC_AUTH_PASSWORD", "")
    )


# Module-level singleton so the app can import it directly.
settings = Settings()
