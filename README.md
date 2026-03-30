# flower2

**A better, more performant, more correct Celery monitoring tool.**

flower2 is a drop-in replacement for the original [Flower](https://github.com/mher/flower) that addresses its core problems:

| Problem with Flower | How flower2 fixes it |
|---|---|
| Stale/inaccurate task state | Event-driven architecture: every task lifecycle event is captured in real-time via Celery's event stream |
| Slow, polling-based UI | WebSocket push: the browser receives updates instantly, no page refresh needed |
| Limited metrics | Prometheus `/metrics` endpoint with task durations, queue depths, and worker gauges |
| No queue depth visibility | Reads Redis queue lengths directly for accurate broker-side counts |
| Hard to filter tasks | REST API and UI filtering by state, worker, and task name with pagination |

---

## Features

- 🔴 **Real-time dashboard** – WebSocket push from the server, not polling
- 📊 **Prometheus metrics** – task counters, duration histograms, worker and queue gauges
- 🔍 **Task explorer** – filter by state, worker, task name with pagination
- 🛠 **Worker control** – pool grow/shrink, graceful shutdown via the UI or REST API
- 📋 **Queue depths** – direct Redis LLEN for accurate message counts
- ⚡ **Async I/O** throughout (FastAPI + uvicorn)
- 🗃 **In-memory state** – no external database needed; configurable retention

---

## Quick start

```bash
pip install flower2

# Point at your broker and start
flower2 --broker redis://localhost:6379/0

# Open http://localhost:5555
```

### With Docker

```bash
docker run -p 5555:5555 \
  -e CELERY_BROKER_URL=redis://redis:6379/0 \
  ghcr.io/phantompayne/flower2:latest
```

---

## Configuration

All settings can be passed as CLI flags **or** environment variables:

| CLI flag | Env var | Default | Description |
|---|---|---|---|
| `--broker` | `CELERY_BROKER_URL` | `redis://localhost:6379/0` | Celery broker URL |
| `--backend` | `CELERY_RESULT_BACKEND` | `redis://localhost:6379/1` | Celery result backend |
| `--host` | `FLOWER2_HOST` | `0.0.0.0` | Bind host |
| `--port` | `FLOWER2_PORT` | `5555` | Listen port |
| `--max-tasks` | `FLOWER2_MAX_TASKS` | `10000` | Max tasks kept in memory |
| `--inspect-interval` | `FLOWER2_INSPECT_INTERVAL` | `5.0` | Worker inspect poll interval (s) |
| `--no-events` | `FLOWER2_NO_EVENTS=true` | — | Disable event receiver (inspect-only mode) |
| `--metrics-path` | `FLOWER2_METRICS_PATH` | `/metrics` | Prometheus metrics path (empty to disable) |
| `--log-level` | — | `info` | Log level |

---

## Enabling Celery events

flower2 gets its real-time data from Celery's event stream.  Make sure your
workers are started with `--events` (or set `CELERY_SEND_TASK_EVENTS=True`):

```bash
celery -A myapp worker --loglevel=info --events
```

For task-sent events (queued tasks visible before a worker picks them up):

```python
# celeryconfig.py
task_send_sent_event = True
```

---

## REST API

Interactive docs are available at **http://localhost:5555/docs**.

| Method | Path | Description |
|---|---|---|
| `GET` | `/api/stats` | Cluster-wide statistics |
| `GET` | `/api/workers` | List all workers |
| `GET` | `/api/workers/{hostname}` | Single worker details |
| `POST` | `/api/workers/{hostname}/shutdown` | Graceful shutdown |
| `POST` | `/api/workers/{hostname}/pool/grow` | Increase pool size |
| `POST` | `/api/workers/{hostname}/pool/shrink` | Decrease pool size |
| `GET` | `/api/tasks?state=&worker=&name=&limit=&offset=` | List tasks (filterable) |
| `GET` | `/api/tasks/{uuid}` | Single task details |
| `DELETE` | `/api/tasks/{uuid}?terminate=false` | Revoke a task |
| `GET` | `/api/queues` | Queue depths |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/healthz` | Health check |

---

## Prometheus metrics

```
flower2_tasks_total{task_name, state}          # Counter
flower2_task_wait_seconds{task_name}           # Histogram (received → started)
flower2_task_runtime_seconds{task_name}        # Histogram (started → terminal)
flower2_workers_online                         # Gauge
flower2_workers_active_tasks                   # Gauge
flower2_queue_messages{queue_name}             # Gauge
```

---

## Development

```bash
git clone https://github.com/PhantomPayne/flower2
cd flower2
pip install -e ".[dev]"
pytest
```

---

## License

MIT
