"""Prometheus metrics for the Lakehouse pipeline service."""

from __future__ import annotations

from prometheus_client import Counter, Gauge

PIPELINE_STEPS_TOTAL = Counter(
    "day28_pipeline_steps_total",
    "Total pipeline step executions by step and outcome",
    labelnames=("step", "outcome"),
)

PIPELINE_GOLD_VERSION = Gauge(
    "day28_pipeline_gold_version",
    "Latest published Gold Delta table version",
)

PIPELINE_PUBLISHED_SECONDS = Gauge(
    "day28_pipeline_published_seconds",
    "Unix timestamp of the latest successful Gold publication",
)

PIPELINE_CDC_DELAY_SECONDS = Gauge(
    "day28_pipeline_cdc_delay_seconds",
    "Observed CDC end-to-end delay in seconds at publication time",
)

PIPELINE_CONTRACT_FAILURES_TOTAL = Counter(
    "day28_pipeline_contract_failures_total",
    "Total contract/envelope failures quarantined by dataset and check",
    labelnames=("dataset", "check"),
)
