"""
Module: Python Wrapper for Databricks REST API
Component: DBPP Framework - API Wrapper Layer
Architecture Role: F1 - Python Wrapper / Databricks API → TWS trigger
                   F3 - Trigger Databricks Jobs

This module wraps the Databricks REST API 2.1 for:
- Cluster management (start/stop/resize)
- Job CRUD and run triggers
- DBFS file operations
- Secrets management

Interview Topics Covered:
- HTTP session management (requests.Session, retry adapters)
- Rate limiting and throttling (token bucket algorithm)
- Async HTTP calls (aiohttp / httpx)
- Type hints with TypedDict, Protocol
- Singleton / cached property patterns
- Testing HTTP clients (responses library, pytest-httpx)
"""

import asyncio
import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from functools import cached_property, wraps
from threading import Lock
from typing import Any, Callable, Optional, TypeVar

import httpx                          # modern async HTTP client
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

logger = logging.getLogger(__name__)

F = TypeVar("F", bound=Callable[..., Any])


# ---------------------------------------------------------------------------
# Enums & Exceptions
# ---------------------------------------------------------------------------

class ClusterState(str, Enum):
    PENDING     = "PENDING"
    RUNNING     = "RUNNING"
    RESTARTING  = "RESTARTING"
    RESIZING    = "RESIZING"
    TERMINATING = "TERMINATING"
    TERMINATED  = "TERMINATED"
    ERROR       = "ERROR"
    UNKNOWN     = "UNKNOWN"


class RunState(str, Enum):
    PENDING   = "PENDING"
    RUNNING   = "RUNNING"
    SKIPPED   = "SKIPPED"
    SUCCESS   = "SUCCESS"
    FAILED    = "FAILED"
    TIMEDOUT  = "TIMEDOUT"
    CANCELLED = "CANCELLED"


class DatabricksAPIError(Exception):
    """Raised when the Databricks API returns a non-2xx response."""
    def __init__(self, status_code: int, message: str, endpoint: str):
        self.status_code = status_code
        self.endpoint = endpoint
        super().__init__(f"HTTP {status_code} on {endpoint}: {message}")


class RateLimitError(DatabricksAPIError):
    """429 Too Many Requests — caller should back off."""


class ClusterNotReadyError(Exception):
    """Raised when a cluster operation is attempted on a non-RUNNING cluster."""


# ---------------------------------------------------------------------------
# Rate Limiter (Token Bucket)
# ---------------------------------------------------------------------------

class TokenBucketRateLimiter:
    """
    Thread-safe token bucket rate limiter.

    Algorithm:
    - Bucket holds max `capacity` tokens
    - Tokens refill at `rate` per second
    - Each request consumes 1 token
    - If no tokens available: either wait or raise RateLimitError

    Interview Q: "Implement a rate limiter"
    A: Token bucket allows bursting up to capacity, then throttles.
       Fixed window (counter resets every N seconds) is simpler but
       allows 2x burst at window boundaries. Sliding window log is
       most accurate but memory-intensive. Token bucket is the standard
       production choice.
    """

    def __init__(self, rate: float = 10.0, capacity: float = 20.0):
        """
        Args:
            rate: tokens added per second (e.g. 10 = max 10 req/s sustained)
            capacity: max token burst size
        """
        self.rate = rate
        self.capacity = capacity
        self._tokens = capacity
        self._last_refill = time.monotonic()
        self._lock = Lock()

    def acquire(self, block: bool = True, timeout: float = 5.0) -> bool:
        """
        Acquire a token. Returns True if acquired, False if timed out.

        Thread-safe: uses a Lock to protect token state.
        Interview Q: "How do you make a class thread-safe?"
        A: Identify shared mutable state, wrap mutations in threading.Lock.
           For high-concurrency: use threading.RLock (reentrant) or
           asyncio.Lock for async code. Avoid holding locks across I/O.
        """
        deadline = time.monotonic() + timeout
        while True:
            with self._lock:
                self._refill()
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return True

            if not block or time.monotonic() >= deadline:
                return False

            time.sleep(0.05)

    def _refill(self) -> None:
        now = time.monotonic()
        elapsed = now - self._last_refill
        self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
        self._last_refill = now


def rate_limited(func: F) -> F:
    """Decorator: apply rate limiting to any method that uses self._limiter."""
    @wraps(func)
    def wrapper(self, *args, **kwargs):
        if hasattr(self, "_limiter"):
            if not self._limiter.acquire():
                raise RateLimitError(429, "Client-side rate limit exceeded", func.__name__)
        return func(self, *args, **kwargs)
    return wrapper  # type: ignore


# ---------------------------------------------------------------------------
# HTTP Session Factory
# ---------------------------------------------------------------------------

def build_retry_session(
    total_retries: int = 3,
    backoff_factor: float = 0.5,
    status_forcelist: tuple = (500, 502, 503, 504),
) -> requests.Session:
    """
    Build a requests.Session with automatic retry on transient errors.

    Retry strategy:
    - Retry on 5xx server errors (not 4xx — those are client errors)
    - Exponential backoff: wait = backoff_factor * 2^(attempt-1)
    - Retry on connection errors, timeouts

    Interview Q: "Should you retry on all HTTP errors?"
    A: No — only retry idempotent operations (GET, PUT, DELETE).
       Never auto-retry POST without idempotency keys.
       Never retry 4xx (client errors) — fixing the request is needed.
       Always retry 429 with Retry-After header delay.
    """
    retry = Retry(
        total=total_retries,
        backoff_factor=backoff_factor,
        status_forcelist=list(status_forcelist),
        allowed_methods=["GET", "POST", "PUT", "DELETE", "PATCH"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


# ---------------------------------------------------------------------------
# Databricks REST API Client
# ---------------------------------------------------------------------------

@dataclass
class DatabricksConfig:
    """Configuration for Databricks workspace connection."""
    workspace_url: str              # e.g. https://adb-12345.azuredatabricks.net
    token: str                      # PAT token (Azure AD token in prod)
    api_version: str = "2.1"
    timeout_seconds: int = 30
    rate_limit_rps: float = 10.0    # requests per second

    @property
    def base_url(self) -> str:
        return f"{self.workspace_url}/api/{self.api_version}"

    def __post_init__(self):
        if not self.workspace_url.startswith("https://"):
            raise ValueError("workspace_url must start with https://")


class DatabricksClient:
    """
    Synchronous Databricks REST API client.

    Design:
    - Single requests.Session (connection pooling, keep-alive)
    - Token bucket rate limiter
    - Automatic retry on transient errors
    - Consistent error handling → DatabricksAPIError

    Interview Q: "Why use a session instead of requests.get()?"
    A: requests.Session reuses TCP connections (keep-alive), applies
       headers/auth once, and shares the retry adapter. This reduces
       latency by ~50ms per request (no TCP handshake) and reduces
       server load.
    """

    def __init__(self, config: DatabricksConfig):
        self.config = config
        self._limiter = TokenBucketRateLimiter(rate=config.rate_limit_rps)
        self._session = build_retry_session()
        self._session.headers.update({
            "Authorization": f"Bearer {config.token}",
            "Content-Type": "application/json",
            "User-Agent": "DBPP-Framework/1.0",
        })

    def _url(self, path: str) -> str:
        return f"{self.config.base_url}/{path.lstrip('/')}"

    @rate_limited
    def _get(self, path: str, params: Optional[dict] = None) -> dict:
        resp = self._session.get(
            self._url(path), params=params, timeout=self.config.timeout_seconds
        )
        return self._handle_response(resp, path)

    @rate_limited
    def _post(self, path: str, body: dict) -> dict:
        resp = self._session.post(
            self._url(path), json=body, timeout=self.config.timeout_seconds
        )
        return self._handle_response(resp, path)

    def _handle_response(self, resp: requests.Response, path: str) -> dict:
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 5))
            raise RateLimitError(429, f"Rate limited. Retry after {retry_after}s", path)
        if not resp.ok:
            try:
                msg = resp.json().get("message", resp.text)
            except Exception:
                msg = resp.text
            raise DatabricksAPIError(resp.status_code, msg, path)
        return resp.json() if resp.text else {}

    # ------------------------------------------------------------------
    # Clusters API
    # ------------------------------------------------------------------

    def list_clusters(self) -> list[dict]:
        """GET /clusters/list — returns all clusters in the workspace."""
        return self._get("clusters/list").get("clusters", [])

    def get_cluster(self, cluster_id: str) -> dict:
        """GET /clusters/get — get cluster details and state."""
        return self._get("clusters/get", params={"cluster_id": cluster_id})

    def start_cluster(self, cluster_id: str) -> None:
        """POST /clusters/start — start a terminated cluster."""
        self._post("clusters/start", {"cluster_id": cluster_id})
        logger.info("Cluster start initiated: %s", cluster_id)

    def terminate_cluster(self, cluster_id: str) -> None:
        """POST /clusters/delete — terminate a running cluster."""
        self._post("clusters/delete", {"cluster_id": cluster_id})
        logger.info("Cluster terminate initiated: %s", cluster_id)

    def wait_for_cluster(
        self,
        cluster_id: str,
        target_state: ClusterState = ClusterState.RUNNING,
        poll_interval: int = 10,
        max_wait: int = 600,
    ) -> dict:
        """
        Poll cluster state until it reaches target_state or times out.

        Interview Q: "How do you poll an API without hammering it?"
        A: Use exponential backoff polling: start at short intervals,
           double up to a max. This prevents 100s of rapid requests
           during cluster startup. Could also use webhooks/callbacks
           if the API supports them.
        """
        deadline = time.time() + max_wait
        interval = poll_interval

        while time.time() < deadline:
            cluster = self.get_cluster(cluster_id)
            state = ClusterState(cluster.get("state", "UNKNOWN"))

            logger.info("Cluster %s state: %s", cluster_id, state.value)

            if state == target_state:
                return cluster
            if state in (ClusterState.ERROR, ClusterState.TERMINATED):
                raise ClusterNotReadyError(
                    f"Cluster {cluster_id} reached unexpected state: {state.value}"
                )

            time.sleep(interval)
            interval = min(interval * 1.5, 60)  # backoff, cap at 60s

        raise TimeoutError(
            f"Cluster {cluster_id} did not reach {target_state.value} within {max_wait}s"
        )

    # ------------------------------------------------------------------
    # Jobs API
    # ------------------------------------------------------------------

    def list_jobs(self, name_filter: Optional[str] = None) -> list[dict]:
        """GET /jobs/list — optionally filter by job name."""
        params = {}
        if name_filter:
            params["name"] = name_filter
        return self._get("jobs/list", params=params).get("jobs", [])

    def create_job(self, job_spec: dict) -> str:
        """POST /jobs/create — create a new Databricks job, returns job_id."""
        result = self._post("jobs/create", job_spec)
        job_id = str(result["job_id"])
        logger.info("Created job: %s", job_id)
        return job_id

    def run_job_now(self, job_id: str, params: Optional[dict] = None) -> str:
        """
        POST /jobs/run-now — trigger a job run.
        Architecture: F3 - Trigger Databricks Jobs
        Returns run_id for tracking.
        """
        body: dict = {"job_id": int(job_id)}
        if params:
            body["notebook_params"] = params
        result = self._post("jobs/run-now", body)
        run_id = str(result["run_id"])
        logger.info("Triggered job %s → run_id: %s", job_id, run_id)
        return run_id

    def submit_run(self, run_spec: dict) -> str:
        """
        POST /jobs/runs/submit — one-time run (no saved job).
        Useful for ad-hoc processing or CI pipelines.
        """
        result = self._post("jobs/runs/submit", run_spec)
        return str(result["run_id"])

    def get_run(self, run_id: str) -> dict:
        """GET /jobs/runs/get — get run status and metadata."""
        return self._get("jobs/runs/get", params={"run_id": run_id})

    def wait_for_run(
        self,
        run_id: str,
        poll_interval: int = 15,
        max_wait: int = 7200,
    ) -> dict:
        """
        Poll run status until terminal state.
        Terminal states: SUCCESS, FAILED, TIMEDOUT, CANCELLED, SKIPPED
        """
        deadline = time.time() + max_wait
        terminal = {RunState.SUCCESS, RunState.FAILED, RunState.TIMEDOUT, RunState.CANCELLED}

        while time.time() < deadline:
            run = self.get_run(run_id)
            life_cycle = run.get("state", {}).get("life_cycle_state", "UNKNOWN")
            result_state = run.get("state", {}).get("result_state", "")

            logger.info("Run %s: %s / %s", run_id, life_cycle, result_state)

            state_str = result_state or life_cycle
            try:
                state = RunState(state_str)
                if state in terminal:
                    return run
            except ValueError:
                pass  # Unknown state — keep polling

            time.sleep(poll_interval)

        raise TimeoutError(f"Run {run_id} did not complete within {max_wait}s")

    def cancel_run(self, run_id: str) -> None:
        """POST /jobs/runs/cancel — cancel an in-progress run."""
        self._post("jobs/runs/cancel", {"run_id": int(run_id)})
        logger.info("Cancelled run: %s", run_id)

    # ------------------------------------------------------------------
    # DBFS API
    # ------------------------------------------------------------------

    def dbfs_ls(self, path: str) -> list[dict]:
        """GET /dbfs/list — list files in DBFS path."""
        return self._get("dbfs/list", params={"path": path}).get("files", [])

    def dbfs_delete(self, path: str, recursive: bool = False) -> None:
        """POST /dbfs/delete — remove file or directory."""
        self._post("dbfs/delete", {"path": path, "recursive": recursive})

    # ------------------------------------------------------------------
    # Secrets API
    # ------------------------------------------------------------------

    def get_secret(self, scope: str, key: str) -> str:
        """
        GET /secrets/get — retrieve a secret value.
        In production: wrap all credentials in Key Vault, access via this API.
        Never log secret values.
        """
        result = self._get("secrets/get", params={"scope": scope, "key": key})
        return result.get("value", "")

    def list_secret_scopes(self) -> list[dict]:
        return self._get("secrets/scopes/list").get("scopes", [])


# ---------------------------------------------------------------------------
# Async Client (for high-throughput scenarios)
# ---------------------------------------------------------------------------

class AsyncDatabricksClient:
    """
    Async version using httpx for concurrent API calls.

    Use when: triggering multiple runs in parallel, polling many clusters,
    or integrating into an async FastAPI endpoint.

    Interview Q: "When would you use async Python?"
    A: When the bottleneck is I/O (HTTP calls, DB queries, file I/O)
       and you want to handle many concurrent operations without threads.
       asyncio + httpx can handle thousands of concurrent requests with
       minimal memory vs thread-per-request model.
       NOT useful for CPU-bound tasks — use multiprocessing there.
    """

    def __init__(self, config: DatabricksConfig):
        self.config = config
        self._client = httpx.AsyncClient(
            headers={
                "Authorization": f"Bearer {config.token}",
                "Content-Type": "application/json",
            },
            timeout=config.timeout_seconds,
        )

    def _url(self, path: str) -> str:
        return f"{self.config.base_url}/{path.lstrip('/')}"

    async def trigger_multiple_jobs(self, job_ids: list[str]) -> list[dict]:
        """
        Trigger multiple Databricks jobs concurrently using asyncio.gather.
        Returns list of run results in same order as job_ids.
        """
        async def trigger_one(job_id: str) -> dict:
            resp = await self._client.post(
                self._url("jobs/run-now"),
                json={"job_id": int(job_id)},
            )
            resp.raise_for_status()
            return resp.json()

        # Trigger all jobs concurrently — massively faster than sequential
        results = await asyncio.gather(
            *[trigger_one(jid) for jid in job_ids],
            return_exceptions=True,
        )
        return [r for r in results if not isinstance(r, Exception)]

    async def close(self) -> None:
        await self._client.aclose()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        await self.close()


# ---------------------------------------------------------------------------
# TWS Job Trigger (Architecture: Python Wrapper → TWS)
# ---------------------------------------------------------------------------

class TWSJobTrigger:
    """
    Triggers workload via Databricks API and notifies TWS (job scheduler).
    Architecture Role: F1 - Python Wrapper / Databricks API → TWS

    TWS (IBM Tivoli Workload Scheduler / HCL TWS) is a common enterprise
    scheduler at AT&T. This wrapper bridges Databricks REST API to TWS.
    """

    def __init__(self, db_client: DatabricksClient, tws_endpoint: str):
        self.db = db_client
        self.tws_endpoint = tws_endpoint
        self._session = build_retry_session()

    def trigger_and_notify(
        self,
        job_id: str,
        tws_job_name: str,
        params: Optional[dict] = None,
    ) -> dict:
        """
        1. Trigger Databricks run
        2. Wait for completion
        3. Notify TWS of outcome
        Returns run result dict.
        """
        run_id = self.db.run_job_now(job_id, params)
        logger.info("Waiting for run %s to complete...", run_id)
        run = self.db.wait_for_run(run_id)

        result_state = run.get("state", {}).get("result_state", "UNKNOWN")
        self._notify_tws(tws_job_name, run_id, result_state)
        return run

    def _notify_tws(self, tws_job_name: str, run_id: str, outcome: str) -> None:
        """POST completion status to TWS callback endpoint."""
        try:
            self._session.post(
                f"{self.tws_endpoint}/callback",
                json={
                    "job_name": tws_job_name,
                    "run_id": run_id,
                    "outcome": outcome,
                    "notified_at": time.time(),
                },
                timeout=10,
            )
            logger.info("Notified TWS: %s → %s", tws_job_name, outcome)
        except Exception as e:
            logger.error("TWS notification failed: %s", e)
            # Non-fatal: job result is already recorded in Databricks


# ---------------------------------------------------------------------------
# Demo
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)

    config = DatabricksConfig(
        workspace_url="https://adb-1234567890.12.azuredatabricks.net",
        token="YOUR_DATABRICKS_PAT",  # Use Key Vault in prod
    )

    client = DatabricksClient(config)

    # Example: trigger a job and wait
    # run_id = client.run_job_now("12345", params={"env": "prod"})
    # result = client.wait_for_run(run_id)
    # print("Run result:", result)

    # Example: async multi-job trigger
    # async def main():
    #     async with AsyncDatabricksClient(config) as ac:
    #         results = await ac.trigger_multiple_jobs(["111", "222", "333"])
    #         print(results)
    # asyncio.run(main())

    print("Databricks client configured for:", config.workspace_url)
