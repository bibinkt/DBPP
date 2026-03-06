"""
Module: Monitoring & Observability
Component: DBPP Framework - Elasticsearch + Kibana
Architecture Role: Job Tracking API → Elasticsearch → Kibana dashboards

This module provides:
1. Elasticsearch index mappings for job and log data
2. Kibana dashboard export JSON (index patterns, visualisations)
3. Python-based alerting using Elasticsearch queries
4. Structured logging formatter for Databricks notebooks

Interview Topics Covered:
- Observability pillars: metrics, logs, traces
- Elasticsearch index lifecycle management
- Alert threshold design
- Structured logging (JSON) best practices
"""

import json
import logging
import sys
from datetime import datetime, timezone, timedelta
from typing import Any, Optional

from elasticsearch import Elasticsearch


# ---------------------------------------------------------------------------
# Structured JSON Logger (for Databricks / Azure Log Analytics)
# ---------------------------------------------------------------------------

class StructuredJSONFormatter(logging.Formatter):
    """
    Emits logs as JSON objects — machine-parseable by Elasticsearch.

    Why structured logging?
    - Log lines like "Job failed" are useless in Kibana
    - Structured: {"level": "ERROR", "job_id": "abc", "duration_ms": 1234}
    - Allows KQL queries: level: ERROR AND job_id: abc
    - Enables histogram visualisations, anomaly detection

    Interview Q: "How do you structure logging in distributed systems?"
    A: Use a correlation ID (trace_id) passed through all services so
       you can query all logs for a single request across microservices.
       Include: timestamp, level, service, trace_id, user_id, duration_ms.
    """

    RESERVED_ATTRS = {
        "args", "created", "exc_info", "exc_text", "filename", "funcName",
        "id", "levelname", "levelno", "lineno", "module", "msecs", "message",
        "msg", "name", "pathname", "process", "processName", "relativeCreated",
        "stack_info", "thread", "threadName",
    }

    def format(self, record: logging.LogRecord) -> str:
        message = super().format(record)
        log_dict: dict[str, Any] = {
            "@timestamp": datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "module": record.module,
            "function": record.funcName,
            "line": record.lineno,
        }

        # Include exception info if present
        if record.exc_info:
            log_dict["exception"] = self.formatException(record.exc_info)

        # Include any extra fields attached to the log record
        for key, value in record.__dict__.items():
            if key not in self.RESERVED_ATTRS and not key.startswith("_"):
                log_dict[key] = value

        return json.dumps(log_dict, default=str)


def configure_structured_logging(level: str = "INFO") -> None:
    """Set up JSON structured logging globally."""
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(StructuredJSONFormatter())
    root.handlers = [handler]


# ---------------------------------------------------------------------------
# Elasticsearch Index Management
# ---------------------------------------------------------------------------

JOBS_INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "@timestamp":       {"type": "date"},
            "execution_id":     {"type": "keyword"},
            "job_name":         {"type": "keyword"},
            "cluster_id":       {"type": "keyword"},
            "status":           {"type": "keyword"},
            "duration_seconds": {"type": "float"},
            "error_message":    {"type": "text"},
            "steps_completed":  {"type": "keyword"},
            "steps_failed":     {"type": "keyword"},
            "metrics":          {"type": "object", "dynamic": True},
        }
    },
    "settings": {
        "number_of_shards":   1,
        "number_of_replicas": 1,
        "index.lifecycle.name": "dbpp-30day-retention",
    }
}

LOGS_INDEX_MAPPING = {
    "mappings": {
        "properties": {
            "@timestamp":   {"type": "date"},
            "log_id":       {"type": "keyword"},
            "job_id":       {"type": "keyword"},
            "job_family":   {"type": "keyword"},
            "level":        {"type": "keyword"},
            "message":      {"type": "text", "analyzer": "english"},
            "is_error":     {"type": "boolean"},
            "host":         {"type": "keyword"},
        }
    },
    "settings": {
        "number_of_shards":   2,  # More shards for high-volume logs
        "number_of_replicas": 1,
        "index.lifecycle.name": "dbpp-7day-retention",
    }
}

ILM_POLICY_30DAY = {
    "policy": {
        "phases": {
            "hot":    {"actions": {"rollover": {"max_age": "1d", "max_size": "10gb"}}},
            "warm":   {"min_age": "7d",  "actions": {"shrink": {"number_of_shards": 1}}},
            "delete": {"min_age": "30d", "actions": {"delete": {}}},
        }
    }
}

ILM_POLICY_7DAY = {
    "policy": {
        "phases": {
            "hot":    {"actions": {"rollover": {"max_age": "12h", "max_size": "5gb"}}},
            "delete": {"min_age": "7d", "actions": {"delete": {}}},
        }
    }
}


class ElasticsearchIndexManager:
    """
    Sets up Elasticsearch indices, ILM policies, and index templates.

    Interview Q: "How do you manage Elasticsearch index growth?"
    A: Use Index Lifecycle Management (ILM):
       - Hot phase: active writes, sized by age/size trigger
       - Warm phase: read-only, shrink shards to reduce overhead
       - Cold phase: low-priority queries, move to cheaper storage
       - Delete phase: automatic cleanup
       This prevents unbounded disk growth and keeps query performance stable.
    """

    def __init__(self, es_host: str):
        self.client = Elasticsearch(es_host)

    def bootstrap(self) -> None:
        """Create all ILM policies, mappings, and index templates."""
        self._create_ilm_policy("dbpp-30day-retention", ILM_POLICY_30DAY)
        self._create_ilm_policy("dbpp-7day-retention", ILM_POLICY_7DAY)
        self._create_index_template("dbpp-jobs", "dbpp-jobs-*", JOBS_INDEX_MAPPING)
        self._create_index_template("dbpp-logs", "dbpp-logs-*", LOGS_INDEX_MAPPING)
        print("Elasticsearch bootstrap complete.")

    def _create_ilm_policy(self, name: str, policy: dict) -> None:
        self.client.ilm.put_lifecycle(name=name, policy=policy)
        print(f"ILM policy created: {name}")

    def _create_index_template(self, name: str, pattern: str, mapping: dict) -> None:
        self.client.indices.put_index_template(
            name=name,
            index_patterns=[pattern],
            template=mapping,
        )
        print(f"Index template created: {name} → {pattern}")


# ---------------------------------------------------------------------------
# Alerting Engine
# ---------------------------------------------------------------------------

class AlertCondition:
    """Defines a threshold-based alert."""
    def __init__(
        self,
        name: str,
        query: dict,         # Elasticsearch DSL query
        threshold: float,
        window_minutes: int = 15,
        description: str = "",
    ):
        self.name = name
        self.query = query
        self.threshold = threshold
        self.window_minutes = window_minutes
        self.description = description


PREDEFINED_ALERTS = [
    AlertCondition(
        name="high_failure_rate",
        description="Job failure rate > 20% in last 15 minutes",
        threshold=0.20,
        window_minutes=15,
        query={
            "aggs": {
                "total": {"value_count": {"field": "execution_id"}},
                "failed": {
                    "filter": {"term": {"status": "FAILED"}},
                    "aggs": {"count": {"value_count": {"field": "execution_id"}}},
                },
            }
        },
    ),
    AlertCondition(
        name="error_spike",
        description="More than 100 ERROR logs in 5 minutes",
        threshold=100,
        window_minutes=5,
        query={
            "query": {"term": {"level": "ERROR"}},
            "aggs": {"count": {"value_count": {"field": "log_id"}}},
        },
    ),
    AlertCondition(
        name="long_running_jobs",
        description="Any job running > 2 hours",
        threshold=7200,
        window_minutes=5,
        query={
            "query": {"bool": {"must": [
                {"term": {"status": "RUNNING"}},
                {"range": {"duration_seconds": {"gt": 7200}}},
            ]}},
        },
    ),
]


class AlertingEngine:
    """
    Polls Elasticsearch for alert conditions and fires notifications.

    Production alternative: Use Kibana Alerting (Watcher) or
    Azure Monitor + Log Analytics alert rules for managed alerting.

    Interview Q: "How do you set up monitoring for a data pipeline?"
    A: Three pillars:
       1. Metrics — job duration, record counts, error rates (Kibana/Grafana)
       2. Logs — structured JSON logs to Elasticsearch for querying
       3. Traces — correlation IDs across services for debugging
       Alert on anomalies, not just thresholds (ML-based alerting in Kibana).
    """

    def __init__(self, es_host: str, notification_webhook: Optional[str] = None):
        self.client = Elasticsearch(es_host)
        self.webhook = notification_webhook

    def check_alert(self, alert: AlertCondition) -> Optional[str]:
        """
        Execute alert query and return alert message if threshold breached.
        Returns None if OK.
        """
        window_start = datetime.now(timezone.utc) - timedelta(minutes=alert.window_minutes)
        query = {
            **alert.query,
            "query": {
                **alert.query.get("query", {}),
                "range": {"@timestamp": {"gte": window_start.isoformat()}},
            },
        }

        try:
            resp = self.client.search(index="dbpp-*", body=query)
            value = resp.get("aggregations", {}).get("count", {}).get("value", 0)
            if value > alert.threshold:
                return (
                    f"ALERT: {alert.name} | "
                    f"Value: {value:.2f} > Threshold: {alert.threshold} | "
                    f"{alert.description}"
                )
        except Exception as e:
            logging.error("Alert check failed for %s: %s", alert.name, e)

        return None

    def run_all_alerts(self) -> list[str]:
        """Check all predefined alerts. Returns list of triggered alert messages."""
        triggered = []
        for alert in PREDEFINED_ALERTS:
            msg = self.check_alert(alert)
            if msg:
                triggered.append(msg)
                self._fire_notification(msg)
        return triggered

    def _fire_notification(self, message: str) -> None:
        """Send alert to webhook (Slack, Teams, PagerDuty)."""
        if not self.webhook:
            logging.warning("No webhook configured: %s", message)
            return
        import requests
        try:
            requests.post(self.webhook, json={"text": message}, timeout=5)
        except Exception as e:
            logging.error("Webhook notification failed: %s", e)


# ---------------------------------------------------------------------------
# Kibana Dashboard Export (JSON config)
# ---------------------------------------------------------------------------

KIBANA_INDEX_PATTERN = {
    "attributes": {
        "title": "dbpp-jobs-*",
        "timeFieldName": "@timestamp",
        "fields": json.dumps([
            {"name": "execution_id",     "type": "string",  "searchable": True, "aggregatable": True},
            {"name": "job_name",         "type": "string",  "searchable": True, "aggregatable": True},
            {"name": "status",           "type": "string",  "searchable": True, "aggregatable": True},
            {"name": "duration_seconds", "type": "number",  "searchable": True, "aggregatable": True},
            {"name": "@timestamp",       "type": "date",    "searchable": True, "aggregatable": True},
        ]),
    }
}

KIBANA_JOB_DASHBOARD_SPEC = {
    "title": "DBPP Job Monitoring Dashboard",
    "panels": [
        {
            "id": "job_status_pie",
            "type": "visualization",
            "title": "Job Status Distribution",
            "visType": "pie",
            "aggs": [
                {"type": "count", "schema": "metric"},
                {"type": "terms", "params": {"field": "status", "size": 10}, "schema": "segment"},
            ],
        },
        {
            "id": "jobs_over_time",
            "type": "visualization",
            "title": "Jobs Over Time",
            "visType": "histogram",
            "aggs": [
                {"type": "count", "schema": "metric"},
                {"type": "date_histogram", "params": {"field": "@timestamp", "interval": "1h"}, "schema": "segment"},
            ],
        },
        {
            "id": "avg_duration_by_job",
            "type": "visualization",
            "title": "Average Job Duration by Job Name",
            "visType": "bar",
            "aggs": [
                {"type": "avg", "params": {"field": "duration_seconds"}, "schema": "metric"},
                {"type": "terms", "params": {"field": "job_name", "size": 10}, "schema": "group"},
            ],
        },
        {
            "id": "error_rate_gauge",
            "type": "visualization",
            "title": "Failure Rate (%)",
            "visType": "gauge",
            "aggs": [
                {
                    "type": "bucket_script",
                    "params": {
                        "buckets_path": {"failed": "failed_count", "total": "total_count"},
                        "script": "params.failed / params.total * 100",
                    },
                    "schema": "metric",
                }
            ],
        },
    ],
}


def export_kibana_config(output_path: str = "kibana_dashboard.json") -> None:
    """Export Kibana dashboard config to JSON for import."""
    config = {
        "version": "8.10.0",
        "index_pattern": KIBANA_INDEX_PATTERN,
        "dashboard": KIBANA_JOB_DASHBOARD_SPEC,
    }
    with open(output_path, "w") as f:
        json.dump(config, f, indent=2)
    print(f"Kibana config exported to {output_path}")


# ---------------------------------------------------------------------------
# Demo
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    configure_structured_logging("DEBUG")
    log = logging.getLogger("dbpp.monitoring")

    # Structured log with extra fields (will appear as ES fields)
    extra = {"job_id": "job_abc_001", "cluster_id": "0101-abc", "duration_ms": 4523}
    log.info("Job completed successfully", extra=extra)
    log.error("Job failed due to OOM", extra={**extra, "error_code": "OOM"})

    export_kibana_config("/tmp/kibana_dashboard.json")
    print("Monitoring module ready.")
