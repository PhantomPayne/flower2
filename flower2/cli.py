"""Command-line interface for flower2."""

from __future__ import annotations

import logging

import click
import uvicorn


@click.command()
@click.option("--broker", envvar="CELERY_BROKER_URL", default="redis://localhost:6379/0",
              show_default=True, help="Celery broker URL")
@click.option("--backend", envvar="CELERY_RESULT_BACKEND", default="redis://localhost:6379/1",
              show_default=True, help="Celery result backend URL")
@click.option("--host", envvar="FLOWER2_HOST", default="0.0.0.0",
              show_default=True, help="Host to bind to")
@click.option("--port", envvar="FLOWER2_PORT", default=5555, type=int,
              show_default=True, help="Port to listen on")
@click.option("--max-tasks", envvar="FLOWER2_MAX_TASKS", default=10000, type=int,
              show_default=True, help="Maximum number of tasks to keep in memory")
@click.option("--inspect-interval", envvar="FLOWER2_INSPECT_INTERVAL", default=5.0, type=float,
              show_default=True, help="Worker inspect poll interval in seconds")
@click.option("--no-events", envvar="FLOWER2_NO_EVENTS", is_flag=True, default=False,
              help="Disable Celery event receiver (inspect-only mode)")
@click.option("--metrics-path", envvar="FLOWER2_METRICS_PATH", default="/metrics",
              show_default=True, help="Path for Prometheus metrics (empty to disable)")
@click.option("--log-level", default="info", show_default=True,
              type=click.Choice(["debug", "info", "warning", "error"], case_sensitive=False),
              help="Log level")
def main(
    broker: str,
    backend: str,
    host: str,
    port: int,
    max_tasks: int,
    inspect_interval: float,
    no_events: bool,
    metrics_path: str,
    log_level: str,
) -> None:
    """flower2 – a better, more performant Celery monitoring tool."""
    import os
    os.environ.setdefault("CELERY_BROKER_URL", broker)
    os.environ.setdefault("CELERY_RESULT_BACKEND", backend)
    os.environ.setdefault("FLOWER2_HOST", host)
    os.environ.setdefault("FLOWER2_PORT", str(port))
    os.environ.setdefault("FLOWER2_MAX_TASKS", str(max_tasks))
    os.environ.setdefault("FLOWER2_INSPECT_INTERVAL", str(inspect_interval))
    os.environ.setdefault("FLOWER2_ENABLE_EVENTS", "false" if no_events else "true")
    os.environ.setdefault("FLOWER2_METRICS_PATH", metrics_path)

    # Re-import to pick up env vars (settings is a module-level singleton)
    from .config import settings
    settings.broker_url = broker
    settings.result_backend = backend
    settings.host = host
    settings.port = port
    settings.max_tasks = max_tasks
    settings.inspect_interval = inspect_interval
    settings.enable_events = not no_events
    settings.metrics_path = metrics_path

    logging.basicConfig(
        level=getattr(logging, log_level.upper()),
        format="%(asctime)s %(levelname)-8s %(name)s  %(message)s",
        datefmt="%Y-%m-%dT%H:%M:%S",
    )

    click.echo(
        f"Starting flower2 on http://{host}:{port} | broker={broker} | "
        f"events={'enabled' if not no_events else 'disabled'}"
    )

    uvicorn.run(
        "flower2.app:app",
        host=host,
        port=port,
        log_level=log_level,
        access_log=True,
    )


if __name__ == "__main__":
    main()
