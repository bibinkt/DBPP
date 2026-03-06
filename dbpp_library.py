"""
Module: DBPP Library — Post-Processing Orchestrator
Component: DBPP Framework - Core Engine
Architecture Role: F5 - Post-process step (red box in diagram)

This is the heart of the DBPP framework.
Responsibilities:
- Register and execute post-processing jobs as plugins
- Route logging/tracking events to Elasticsearch
- Manage job lifecycle (PENDING → RUNNING → SUCCESS/FAILED)
- Provide a clean Python interface for all post-processing operations

Interview Topics Covered:
- Design patterns: Strategy, Observer, Chain of Responsibility
- Python typing, ABCs, dataclasses
- Context managers for resource management
- Generator patterns for streaming results
- Exception hierarchy design
- Thread safety considerations
"""

import hashlib
import json
import logging
import time
import uuid
from abc import ABC, abstractmethod
from contextlib import contextmanager
from dataclasses import dataclass, field, asdict
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Generator, Optional

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Domain Enums & Exceptions
# ---------------------------------------------------------------------------

class JobStatus(str, Enum):
    PENDING   = "PENDING"
    RUNNING   = "RUNNING"
    SUCCESS   = "SUCCESS"
    FAILED    = "FAILED"
    SKIPPED   = "SKIPPED"
    CANCELLED = "CANCELLED"


class PostProcessStep(str, Enum):
    VALIDATE       = "VALIDATE"
    TRANSFORM      = "TRANSFORM"
    AGGREGATE      = "AGGREGATE"
    EXPORT         = "EXPORT"
    NOTIFY         = "NOTIFY"
    CLEANUP        = "CLEANUP"


class DBPPError(Exception):
    """Base exception for all DBPP errors."""


class JobNotFoundError(DBPPError):
    """Raised when a referenced job_id does not exist."""


class StepExecutionError(DBPPError):
    """Raised when a post-processing step fails."""
    def __init__(self, step: PostProcessStep, cause: Exception):
        self.step = step
        self.cause = cause
        super().__init__(f"Step {step.value} failed: {cause}")


class ConfigurationError(DBPPError):
    """Raised for invalid job/cluster configuration."""


# ---------------------------------------------------------------------------
# Data Models
# ---------------------------------------------------------------------------

@dataclass
class JobConfig:
    """
    Immutable job configuration passed to the DBPP library.

    Interview Q: "Why use dataclasses instead of plain dicts?"
    A: Type safety, IDE autocomplete, default values, __repr__, __eq__.
       For truly immutable configs, use frozen=True. For runtime validation,
       add __post_init__ with pydantic or manual checks.
    """
    job_name: str
    cluster_id: str
    steps: list[PostProcessStep]
    parameters: dict[str, Any] = field(default_factory=dict)
    max_retries: int = 3
    timeout_seconds: int = 3600
    tags: dict[str, str] = field(default_factory=dict)

    def __post_init__(self):
        if not self.job_name:
            raise ConfigurationError("job_name cannot be empty")
        if not self.cluster_id:
            raise ConfigurationError("cluster_id cannot be empty")
        if not self.steps:
            raise ConfigurationError("At least one step must be specified")
        if self.max_retries < 0:
            raise ConfigurationError("max_retries must be >= 0")

    def fingerprint(self) -> str:
        """Deterministic hash of job config — used to detect duplicate submissions."""
        payload = json.dumps({
            "job_name": self.job_name,
            "cluster_id": self.cluster_id,
            "steps": [s.value for s in self.steps],
            "parameters": self.parameters,
        }, sort_keys=True)
        return hashlib.sha256(payload.encode()).hexdigest()[:16]


@dataclass
class JobExecution:
    """Runtime state of a single job execution."""
    execution_id: str
    job_name: str
    cluster_id: str
    status: JobStatus
    steps_completed: list[str] = field(default_factory=list)
    steps_failed: list[str] = field(default_factory=list)
    started_at: Optional[datetime] = None
    completed_at: Optional[datetime] = None
    error_message: Optional[str] = None
    metrics: dict[str, Any] = field(default_factory=dict)

    @property
    def duration_seconds(self) -> Optional[float]:
        if self.started_at and self.completed_at:
            return (self.completed_at - self.started_at).total_seconds()
        return None

    def to_dict(self) -> dict:
        d = asdict(self)
        d["status"] = self.status.value
        d["started_at"] = self.started_at.isoformat() if self.started_at else None
        d["completed_at"] = self.completed_at.isoformat() if self.completed_at else None
        return d


@dataclass
class StepResult:
    """Result from a single post-processing step."""
    step: PostProcessStep
    success: bool
    records_processed: int = 0
    records_failed: int = 0
    duration_ms: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)
    error: Optional[str] = None


# ---------------------------------------------------------------------------
# Step Handler Interface (Strategy Pattern)
# ---------------------------------------------------------------------------

class BaseStepHandler(ABC):
    """
    Abstract base class for post-processing step handlers.

    Strategy Pattern: each step is an interchangeable strategy.
    New steps can be added without modifying the orchestrator.

    Interview Q: "Explain the Strategy pattern with a real example"
    A: Here, each PostProcessStep maps to a handler implementing the same
       execute() contract. The orchestrator doesn't know which handler it's
       calling — it just calls execute(). To add a new step type, implement
       this class and register it. Open/Closed principle.
    """

    @abstractmethod
    def step_type(self) -> PostProcessStep:
        ...

    @abstractmethod
    def execute(self, config: JobConfig, execution: JobExecution) -> StepResult:
        ...

    def can_handle(self, step: PostProcessStep) -> bool:
        return self.step_type() == step


class ValidateStepHandler(BaseStepHandler):
    """Validates job inputs before processing begins."""

    def step_type(self) -> PostProcessStep:
        return PostProcessStep.VALIDATE

    def execute(self, config: JobConfig, execution: JobExecution) -> StepResult:
        start = time.perf_counter()
        issues = []

        # Validation rules
        if not config.parameters.get("input_path"):
            issues.append("Missing required parameter: input_path")
        if config.timeout_seconds > 86400:
            issues.append("Timeout exceeds 24h limit")

        duration_ms = (time.perf_counter() - start) * 1000

        if issues:
            return StepResult(
                step=PostProcessStep.VALIDATE,
                success=False,
                error="; ".join(issues),
                duration_ms=duration_ms,
            )

        return StepResult(
            step=PostProcessStep.VALIDATE,
            success=True,
            duration_ms=duration_ms,
            metadata={"validation_checks": 2, "issues_found": 0},
        )


class TransformStepHandler(BaseStepHandler):
    """Triggers PySpark transformation jobs via Databricks REST API."""

    def step_type(self) -> PostProcessStep:
        return PostProcessStep.TRANSFORM

    def execute(self, config: JobConfig, execution: JobExecution) -> StepResult:
        start = time.perf_counter()
        logger.info(
            "Running transform step for job %s on cluster %s",
            config.job_name, config.cluster_id
        )

        # In production: call Databricks REST API via module 5 (api_wrapper)
        # Simulated here:
        records_processed = config.parameters.get("estimated_records", 0)

        return StepResult(
            step=PostProcessStep.TRANSFORM,
            success=True,
            records_processed=records_processed,
            duration_ms=(time.perf_counter() - start) * 1000,
            metadata={"cluster_id": config.cluster_id},
        )


class AggregateStepHandler(BaseStepHandler):
    def step_type(self) -> PostProcessStep:
        return PostProcessStep.AGGREGATE

    def execute(self, config: JobConfig, execution: JobExecution) -> StepResult:
        start = time.perf_counter()
        logger.info("Running aggregation step for %s", config.job_name)
        return StepResult(
            step=PostProcessStep.AGGREGATE,
            success=True,
            duration_ms=(time.perf_counter() - start) * 1000,
        )


class NotifyStepHandler(BaseStepHandler):
    """Sends completion notifications (email, Slack, webhook)."""

    def step_type(self) -> PostProcessStep:
        return PostProcessStep.NOTIFY

    def execute(self, config: JobConfig, execution: JobExecution) -> StepResult:
        start = time.perf_counter()
        channel = config.parameters.get("notify_channel", "email")
        recipient = config.parameters.get("notify_recipient", "team@example.com")

        logger.info(
            "Notifying %s via %s: job %s status=%s",
            recipient, channel, config.job_name, execution.status.value
        )

        # In prod: integrate with SMTP / Slack SDK / webhook
        return StepResult(
            step=PostProcessStep.NOTIFY,
            success=True,
            duration_ms=(time.perf_counter() - start) * 1000,
            metadata={"channel": channel, "recipient": recipient},
        )


class CleanupStepHandler(BaseStepHandler):
    """Removes temp files, releases locks, archives logs."""

    def step_type(self) -> PostProcessStep:
        return PostProcessStep.CLEANUP

    def execute(self, config: JobConfig, execution: JobExecution) -> StepResult:
        start = time.perf_counter()
        temp_path = config.parameters.get("temp_path", "/tmp/dbpp")
        logger.info("Cleaning up %s for job %s", temp_path, config.job_name)
        return StepResult(
            step=PostProcessStep.CLEANUP,
            success=True,
            duration_ms=(time.perf_counter() - start) * 1000,
        )


# ---------------------------------------------------------------------------
# Event Bus (Observer Pattern)
# ---------------------------------------------------------------------------

class DBPPEvent:
    """An event emitted during job execution."""
    def __init__(self, event_type: str, execution_id: str, payload: dict):
        self.event_type = event_type
        self.execution_id = execution_id
        self.payload = payload
        self.timestamp = datetime.now(timezone.utc).isoformat()


class EventListener(ABC):
    """
    Observer interface for job events.

    Observer Pattern: listeners subscribe to the event bus without
    the orchestrator knowing who's listening. Adding Elasticsearch
    indexing, MySQL writes, or Kibana alerts is just a new listener.
    """

    @abstractmethod
    def on_event(self, event: DBPPEvent) -> None:
        ...


class LoggingEventListener(EventListener):
    """Logs all events to Python logger (and stdout in Databricks)."""

    def on_event(self, event: DBPPEvent) -> None:
        logger.info(
            "[EVENT] %s | execution=%s | %s",
            event.event_type,
            event.execution_id,
            json.dumps(event.payload),
        )


class ElasticsearchEventListener(EventListener):
    """
    Indexes job events into Elasticsearch for Kibana dashboards.
    (Architecture: API → Elasticsearch → Kibana pipeline)
    """

    def __init__(self, es_host: str, index_prefix: str = "dbpp-jobs"):
        self.es_host = es_host
        self.index_prefix = index_prefix

    def on_event(self, event: DBPPEvent) -> None:
        # In prod: use elasticsearch-py client
        # from elasticsearch import Elasticsearch
        # es = Elasticsearch(self.es_host)
        # index = f"{self.index_prefix}-{datetime.now():%Y.%m}"
        # es.index(index=index, document={...})
        logger.debug(
            "ES index: %s-%s | doc: %s",
            self.index_prefix,
            datetime.now().strftime("%Y.%m"),
            event.event_type,
        )


class MySQLEventListener(EventListener):
    """
    Persists job metadata to MySQL for the Job Tracking API.
    Architecture: F6 - Job Metadata & Tracking → MySQL
    """

    def __init__(self, connection_string: str):
        self.connection_string = connection_string
        # In prod: use pymysql or SQLAlchemy connection pool

    def on_event(self, event: DBPPEvent) -> None:
        if event.event_type in ("JOB_COMPLETED", "JOB_FAILED", "JOB_STARTED"):
            logger.debug(
                "MySQL upsert: job_executions WHERE execution_id=%s",
                event.execution_id,
            )
            # In prod:
            # conn.execute(
            #     "INSERT INTO job_executions (...) VALUES (...) ON DUPLICATE KEY UPDATE ...",
            #     {...}
            # )


class EventBus:
    """Simple synchronous event bus. For async, use asyncio.Queue or Kafka."""

    def __init__(self):
        self._listeners: list[EventListener] = []

    def subscribe(self, listener: EventListener) -> None:
        self._listeners.append(listener)

    def publish(self, event: DBPPEvent) -> None:
        for listener in self._listeners:
            try:
                listener.on_event(event)
            except Exception as e:
                # Never let an observer crash the pipeline
                logger.error("Listener %s failed: %s", type(listener).__name__, e)


# ---------------------------------------------------------------------------
# DBPP Library — Main Orchestrator
# ---------------------------------------------------------------------------

class DBPPLibrary:
    """
    Main entry point for the DBPP post-processing framework.

    This class:
    1. Accepts a JobConfig
    2. Creates a JobExecution record
    3. Executes steps in sequence via registered handlers
    4. Emits events to all subscribers (ES, MySQL, logs)
    5. Handles retries and error propagation

    Interview Q: "How would you make this distributed/concurrent?"
    A: Replace sequential step execution with asyncio.gather() for
       independent steps, or submit each step as a Databricks job
       via the REST API and poll for completion. Use a distributed
       state store (Redis / Azure Cache) for execution state.
    """

    def __init__(self, event_bus: Optional[EventBus] = None):
        self._handlers: dict[PostProcessStep, BaseStepHandler] = {}
        self._event_bus = event_bus or EventBus()
        self._executions: dict[str, JobExecution] = {}

        # Register default handlers
        self._register_defaults()

    def _register_defaults(self) -> None:
        for handler in [
            ValidateStepHandler(),
            TransformStepHandler(),
            AggregateStepHandler(),
            NotifyStepHandler(),
            CleanupStepHandler(),
        ]:
            self.register_handler(handler)

    def register_handler(self, handler: BaseStepHandler) -> None:
        """Register a step handler. Override defaults by re-registering."""
        self._handlers[handler.step_type()] = handler
        logger.debug("Registered handler: %s", type(handler).__name__)

    @contextmanager
    def _execution_context(self, execution: JobExecution) -> Generator:
        """
        Context manager for job lifecycle management.

        Ensures:
        - started_at is always set
        - completed_at is always set (even on exception)
        - Final status events are always emitted
        - Cleanup always runs

        Interview Q: "When would you use a context manager?"
        A: Whenever you need guaranteed setup+teardown regardless of
           exceptions. Classic examples: file I/O, DB transactions,
           distributed locks, timing blocks.
        """
        execution.started_at = datetime.now(timezone.utc)
        execution.status = JobStatus.RUNNING
        self._emit("JOB_STARTED", execution)

        try:
            yield execution
            execution.status = JobStatus.SUCCESS
            self._emit("JOB_COMPLETED", execution)
        except StepExecutionError as e:
            execution.status = JobStatus.FAILED
            execution.error_message = str(e)
            self._emit("JOB_FAILED", execution)
            raise
        except Exception as e:
            execution.status = JobStatus.FAILED
            execution.error_message = f"Unexpected error: {e}"
            self._emit("JOB_FAILED", execution)
            raise
        finally:
            execution.completed_at = datetime.now(timezone.utc)
            self._executions[execution.execution_id] = execution

    def execute(self, config: JobConfig) -> JobExecution:
        """
        Execute a post-processing job.

        Flow:
        1. Create execution record
        2. For each step in config.steps:
           a. Find handler
           b. Run with retry logic
           c. Emit step events
           d. On failure: raise StepExecutionError (stops pipeline)
        """
        execution_id = str(uuid.uuid4())
        execution = JobExecution(
            execution_id=execution_id,
            job_name=config.job_name,
            cluster_id=config.cluster_id,
            status=JobStatus.PENDING,
        )

        logger.info(
            "Starting job: %s | execution_id: %s",
            config.job_name, execution_id
        )

        with self._execution_context(execution):
            for step in config.steps:
                handler = self._handlers.get(step)
                if not handler:
                    raise StepExecutionError(
                        step,
                        ValueError(f"No handler registered for step: {step.value}")
                    )

                result = self._execute_step_with_retry(
                    handler, config, execution, config.max_retries
                )

                if result.success:
                    execution.steps_completed.append(step.value)
                    execution.metrics[step.value] = {
                        "records_processed": result.records_processed,
                        "duration_ms": result.duration_ms,
                    }
                    self._emit("STEP_COMPLETED", execution, {
                        "step": step.value,
                        "result": asdict(result),
                    })
                else:
                    execution.steps_failed.append(step.value)
                    self._emit("STEP_FAILED", execution, {"step": step.value})
                    raise StepExecutionError(step, Exception(result.error or "Unknown"))

        return execution

    def _execute_step_with_retry(
        self,
        handler: BaseStepHandler,
        config: JobConfig,
        execution: JobExecution,
        max_retries: int,
    ) -> StepResult:
        """
        Execute a step with exponential backoff retry.

        Interview Q: "Implement retry with exponential backoff"
        A: See below. Key points:
           - Exponential: wait = base * 2^attempt
           - Jitter: add randomness to prevent thundering herd
           - Max retries cap
           - Distinguish transient errors (retry) from permanent (don't retry)
        """
        import random

        last_result: Optional[StepResult] = None
        for attempt in range(max_retries + 1):
            try:
                result = handler.execute(config, execution)
                if result.success:
                    return result
                last_result = result
                if attempt < max_retries:
                    wait = (2 ** attempt) + random.uniform(0, 1)  # exponential + jitter
                    logger.warning(
                        "Step %s failed (attempt %d/%d). Retrying in %.1fs...",
                        handler.step_type().value, attempt + 1, max_retries + 1, wait
                    )
                    time.sleep(wait)
            except Exception as e:
                last_result = StepResult(
                    step=handler.step_type(),
                    success=False,
                    error=str(e),
                )
                if attempt < max_retries:
                    wait = (2 ** attempt) + random.uniform(0, 1)
                    time.sleep(wait)
                else:
                    return last_result

        return last_result

    def get_execution(self, execution_id: str) -> JobExecution:
        """Retrieve execution by ID. In prod: query MySQL."""
        execution = self._executions.get(execution_id)
        if not execution:
            raise JobNotFoundError(f"No execution found: {execution_id}")
        return execution

    def list_executions(
        self,
        status: Optional[JobStatus] = None,
        job_name: Optional[str] = None,
    ) -> list[JobExecution]:
        """Filter executions. In prod: SQL query on job_executions table."""
        results = list(self._executions.values())
        if status:
            results = [e for e in results if e.status == status]
        if job_name:
            results = [e for e in results if e.job_name == job_name]
        return results

    def _emit(
        self,
        event_type: str,
        execution: JobExecution,
        extra: Optional[dict] = None,
    ) -> None:
        payload = execution.to_dict()
        if extra:
            payload.update(extra)
        self._event_bus.publish(DBPPEvent(event_type, execution.execution_id, payload))


# ---------------------------------------------------------------------------
# Factory function
# ---------------------------------------------------------------------------

def create_dbpp_library(
    es_host: Optional[str] = None,
    mysql_conn: Optional[str] = None,
) -> DBPPLibrary:
    """
    Factory: create a fully wired DBPPLibrary instance.
    Wire up ES and MySQL listeners when credentials are available.
    """
    bus = EventBus()
    bus.subscribe(LoggingEventListener())

    if es_host:
        bus.subscribe(ElasticsearchEventListener(es_host))
    if mysql_conn:
        bus.subscribe(MySQLEventListener(mysql_conn))

    return DBPPLibrary(event_bus=bus)


# ---------------------------------------------------------------------------
# Demo
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    lib = create_dbpp_library(
        es_host="https://dbpp-es.azure.com",
        mysql_conn="mysql://user:pass@dbpp-mysql.azure.com/dbpp",
    )

    config = JobConfig(
        job_name="daily_transform_job",
        cluster_id="0101-123456-abc",
        steps=[
            PostProcessStep.VALIDATE,
            PostProcessStep.TRANSFORM,
            PostProcessStep.AGGREGATE,
            PostProcessStep.NOTIFY,
            PostProcessStep.CLEANUP,
        ],
        parameters={
            "input_path": "/mnt/adl-mnt/source_files/",
            "estimated_records": 1_500_000,
            "notify_channel": "slack",
            "notify_recipient": "#data-alerts",
        },
        max_retries=2,
    )

    execution = lib.execute(config)
    print(json.dumps(execution.to_dict(), indent=2))
