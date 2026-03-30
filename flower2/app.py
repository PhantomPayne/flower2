"""FastAPI application for flower2."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any, Dict, List, Optional

import asyncio
from fastapi import FastAPI, HTTPException, Query, Request, Response, WebSocket
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from .config import settings
from .metrics import metrics_collector
from .models import ClusterStats, QueueInfo, TaskInfo, WorkerInfo
from .monitor import create_monitor, get_monitor
from .state import state_store
from .ws import ws_manager

logger = logging.getLogger(__name__)

BASE_DIR = Path(__file__).parent
TEMPLATES_DIR = BASE_DIR / "templates"
STATIC_DIR = BASE_DIR / "static"


# ---------------------------------------------------------------------------
# Lifespan: start/stop monitor
# ---------------------------------------------------------------------------

@asynccontextmanager
async def lifespan(app: FastAPI):
    monitor = create_monitor(settings.broker_url)
    monitor.start(asyncio.get_running_loop())
    logger.info(
        "flower2 started. Broker: %s | Events: %s",
        settings.broker_url,
        settings.enable_events,
    )
    yield
    monitor.stop()
    logger.info("flower2 stopped.")


# ---------------------------------------------------------------------------
# App factory
# ---------------------------------------------------------------------------

def create_app() -> FastAPI:
    app = FastAPI(
        title="flower2",
        description="A better, more performant Celery monitoring tool",
        version="0.1.0",
        lifespan=lifespan,
    )

    templates = Jinja2Templates(directory=str(TEMPLATES_DIR))

    # Custom Jinja2 filters
    import datetime as _dt

    def _format_ts(ts: Optional[float]) -> str:
        if not ts:
            return "–"
        try:
            return _dt.datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
        except Exception:
            return str(ts)

    templates.env.filters["format_ts"] = _format_ts

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    # ------------------------------------------------------------------
    # HTML dashboard
    # ------------------------------------------------------------------

    @app.get("/", response_class=HTMLResponse, include_in_schema=False)
    async def index(request: Request):
        stats = await state_store.get_stats()
        workers = await state_store.get_workers()
        queues = await state_store.get_queues()
        return templates.TemplateResponse(
            request,
            "index.html",
            {
                "stats": stats,
                "workers": workers,
                "queues": queues,
                "ws_url": f"ws://{request.headers.get('host', 'localhost')}/ws",
            },
        )

    @app.get("/tasks", response_class=HTMLResponse, include_in_schema=False)
    async def tasks_page(
        request: Request,
        state: Optional[str] = None,
        worker: Optional[str] = None,
        name: Optional[str] = None,
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
    ):
        tasks = await state_store.get_tasks(
            state=state, worker=worker, name=name, limit=limit, offset=offset
        )
        workers = await state_store.get_workers()
        return templates.TemplateResponse(
            request,
            "tasks.html",
            {
                "tasks": tasks,
                "workers": workers,
                "filter_state": state,
                "filter_worker": worker,
                "filter_name": name,
                "limit": limit,
                "offset": offset,
                "ws_url": f"ws://{request.headers.get('host', 'localhost')}/ws",
            },
        )

    @app.get("/workers", response_class=HTMLResponse, include_in_schema=False)
    async def workers_page(request: Request):
        workers = await state_store.get_workers()
        return templates.TemplateResponse(
            request,
            "workers.html",
            {
                "workers": workers,
                "ws_url": f"ws://{request.headers.get('host', 'localhost')}/ws",
            },
        )

    # ------------------------------------------------------------------
    # REST API
    # ------------------------------------------------------------------

    @app.get("/api/stats", response_model=ClusterStats, tags=["stats"])
    async def api_stats() -> ClusterStats:
        """Current cluster-wide statistics."""
        return await state_store.get_stats()

    @app.get("/api/workers", response_model=List[WorkerInfo], tags=["workers"])
    async def api_workers() -> List[WorkerInfo]:
        """List all known workers."""
        return await state_store.get_workers()

    @app.get("/api/workers/{hostname}", response_model=WorkerInfo, tags=["workers"])
    async def api_worker(hostname: str) -> WorkerInfo:
        """Get details for a single worker."""
        worker = await state_store.get_worker(hostname)
        if not worker:
            raise HTTPException(status_code=404, detail="Worker not found")
        return worker

    @app.get("/api/tasks", response_model=List[TaskInfo], tags=["tasks"])
    async def api_tasks(
        state: Optional[str] = None,
        worker: Optional[str] = None,
        name: Optional[str] = None,
        limit: int = Query(default=100, ge=1, le=1000),
        offset: int = Query(default=0, ge=0),
    ) -> List[TaskInfo]:
        """List tasks with optional filtering."""
        return await state_store.get_tasks(
            state=state, worker=worker, name=name, limit=limit, offset=offset
        )

    @app.get("/api/tasks/{uuid}", response_model=TaskInfo, tags=["tasks"])
    async def api_task(uuid: str) -> TaskInfo:
        """Get details for a single task."""
        task = await state_store.get_task(uuid)
        if not task:
            raise HTTPException(status_code=404, detail="Task not found")
        return task

    @app.delete("/api/tasks/{uuid}", tags=["tasks"])
    async def api_revoke_task(uuid: str, terminate: bool = False) -> Dict[str, Any]:
        """Revoke (cancel) a task."""
        monitor = get_monitor()
        if not monitor:
            raise HTTPException(status_code=503, detail="Monitor not running")
        try:
            monitor._app.control.revoke(uuid, terminate=terminate)
            return {"status": "revoked", "uuid": uuid}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    @app.get("/api/queues", response_model=List[QueueInfo], tags=["queues"])
    async def api_queues() -> List[QueueInfo]:
        """List known queues with depth information."""
        return await state_store.get_queues()

    @app.post("/api/workers/{hostname}/shutdown", tags=["workers"])
    async def api_shutdown_worker(hostname: str) -> Dict[str, Any]:
        """Send a graceful shutdown signal to a worker."""
        monitor = get_monitor()
        if not monitor:
            raise HTTPException(status_code=503, detail="Monitor not running")
        try:
            monitor._app.control.broadcast("shutdown", destination=[hostname])
            return {"status": "shutdown_sent", "hostname": hostname}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    @app.post("/api/workers/{hostname}/pool/grow", tags=["workers"])
    async def api_pool_grow(hostname: str, n: int = 1) -> Dict[str, Any]:
        """Increase the worker pool size."""
        monitor = get_monitor()
        if not monitor:
            raise HTTPException(status_code=503, detail="Monitor not running")
        try:
            monitor._app.control.pool_grow(n, destination=[hostname])
            return {"status": "ok", "hostname": hostname, "n": n}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    @app.post("/api/workers/{hostname}/pool/shrink", tags=["workers"])
    async def api_pool_shrink(hostname: str, n: int = 1) -> Dict[str, Any]:
        """Decrease the worker pool size."""
        monitor = get_monitor()
        if not monitor:
            raise HTTPException(status_code=503, detail="Monitor not running")
        try:
            monitor._app.control.pool_shrink(n, destination=[hostname])
            return {"status": "ok", "hostname": hostname, "n": n}
        except Exception as exc:
            raise HTTPException(status_code=500, detail=str(exc))

    # ------------------------------------------------------------------
    # Prometheus metrics
    # ------------------------------------------------------------------

    if settings.metrics_path:
        @app.get(settings.metrics_path, include_in_schema=False)
        async def prometheus_metrics():
            """Prometheus metrics endpoint."""
            # Refresh gauges before serving
            stats = await state_store.get_stats()
            metrics_collector.update_worker_gauges(
                online=stats.workers_online,
                active_tasks=stats.tasks_active,
            )
            queues = await state_store.get_queues()
            for q in queues:
                metrics_collector.update_queue_gauge(q.name, q.messages)

            body, content_type = metrics_collector.generate()
            return Response(content=body, media_type=content_type)

    # ------------------------------------------------------------------
    # WebSocket
    # ------------------------------------------------------------------

    @app.websocket("/ws")
    async def websocket_endpoint(ws: WebSocket):
        await ws_manager.handle(ws)

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------

    @app.get("/healthz", include_in_schema=False)
    async def health():
        return {"status": "ok"}

    return app


app = create_app()
