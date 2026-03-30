"""Tests for MetricsCollector."""

from __future__ import annotations

import pytest

from flower2.metrics import MetricsCollector


def test_metrics_collector_generate():
    collector = MetricsCollector()
    body, content_type = collector.generate()
    assert isinstance(body, bytes)
    assert "text" in content_type or "prometheus" in content_type


def test_record_task_state_does_not_raise():
    collector = MetricsCollector()
    # Should not raise even with unusual inputs
    collector.record_task_state("my.task", "SUCCESS")
    collector.record_task_state("", "UNKNOWN")
    collector.record_task_state(None, "FAILURE")


def test_record_wait_time():
    collector = MetricsCollector()
    collector.record_wait_time("my.task", 0.5)
    collector.record_wait_time("my.task", 10.0)


def test_record_runtime():
    collector = MetricsCollector()
    collector.record_runtime("my.task", 1.23)


def test_update_worker_gauges():
    collector = MetricsCollector()
    collector.update_worker_gauges(online=3, active_tasks=12)


def test_update_queue_gauge():
    collector = MetricsCollector()
    collector.update_queue_gauge("celery", 42)
    collector.update_queue_gauge("high-priority", 0)


def test_prometheus_output_contains_metrics():
    collector = MetricsCollector()
    collector.record_task_state("my.task", "SUCCESS")
    collector.record_runtime("my.task", 2.5)
    collector.update_worker_gauges(online=2, active_tasks=4)
    collector.update_queue_gauge("celery", 7)

    body, _ = collector.generate()
    text = body.decode()
    assert "flower2_tasks_total" in text
    assert "flower2_workers_online" in text
    assert "flower2_queue_messages" in text
