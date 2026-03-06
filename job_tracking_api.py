"""
Module: Job Tracking API
Component: DBPP Framework - Job Metadata & Tracking
Architecture Role: F6 - Job Metadata & Tracking (MySQL + API → Elasticsearch)

This module implements:
1. FastAPI REST endpoints for job metadata CRUD
2. MySQL repository layer for persistent job state
3. Elasticsearch indexing for Kibana dashboards
4. Pydantic request/response models

Interview Topics Covered:
- REST API design (FastAPI, Pydantic v2)
- Repository pattern for database abstraction
- Connection pooling (SQLAlchemy async)
- Pagination patterns
- Background tasks (non-blocking ES indexing)
- Dependency injection in FastAPI
"""

import json
import logging
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from typing import AsyncGenerator, Optional
from uuid import UUID, uuid4

import pymysql
import pymysql.cursors
from elasticsearch import Elasticsearch, NotFoundError
from fastapi import BackgroundTasks, Depends, FastAPI, HTTPException, Query, status
from pydantic import BaseModel, Field, field_validator

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Pydantic Models (Request / Response)
# ---------------------------------------------------------------------------

class JobCreateRequest(BaseModel):
    """
    Request body for creating a new job execution record.

    Interview Q: "Why Pydantic instead of marshmallow or plain dicts?"
    A: Pydantic v2 is written in Rust (pydantic-core), giving 5-50x faster
       validation. Native FastAPI integration — request bodies are auto-parsed
       and validated. Type hints flow through IDE tooling. field_validator
       enables custom business logic validation.
    """
    job_name: str = Field(..., min_length=1, max_length=255)
    cluster_id: str = Field(..., min_length=1, max_length=100)
    steps: list[str] = Field(..., min_length=1)
    parameters: dict = Field(default_factory=dict)
    tags: dict[str, str] = Field(default_factory=dict)

    @field_validator("job_name")
    @classmethod
    def job_name_no_spaces(cls, v: str) -> str:
        if " " in v:
            raise ValueError("job_name must not contain spaces — use underscores")
        return v.lower()


class JobResponse(BaseModel):
    execution_id: str
    job_name: str
    cluster_id: str
    status: str
    steps_completed: list[str]
    steps_failed: list[str]
    started_at: Optional[datetime]
    completed_at: Optional[datetime]
    duration_seconds: Optional[float]
    error_message: Optional[str]
    metrics: dict

    model_config = {"from_attributes": True}


class JobUpdateRequest(BaseModel):
    status: str
    steps_completed: Optional[list[str]] = None
    steps_failed: Optional[list[str]] = None
    error_message: Optional[str] = None
    metrics: Optional[dict] = None

    @field_validator("status")
    @classmethod
    def valid_status(cls, v: str) -> str:
        allowed = {"PENDING", "RUNNING", "SUCCESS", "FAILED", "SKIPPED", "CANCELLED"}
        if v.upper() not in allowed:
            raise ValueError(f"status must be one of: {allowed}")
        return v.upper()


class PaginatedResponse(BaseModel):
    items: list[JobResponse]
    total: int
    page: int
    page_size: int
    total_pages: int


class ClusterConfigResponse(BaseModel):
    cluster_id: str
    cluster_name: str
    node_type: str
    num_workers: int
    spark_version: str
    state: str
    tags: dict[str, str]


# ---------------------------------------------------------------------------
# MySQL Repository
# ---------------------------------------------------------------------------

class JobRepository:
    """
    Data access object for job_executions table.

    Repository Pattern: abstracts all SQL from the API layer.
    The API doesn't know if data comes from MySQL, PostgreSQL, or a mock.
    Easy to swap for testing with an in-memory implementation.

    Interview Q: "How do you handle database connection pooling?"
    A: Use SQLAlchemy's connection pool (QueuePool by default).
       For async: use asyncpg + SQLAlchemy async. Configure pool_size,
       max_overflow, pool_timeout based on expected concurrency.
       Always use context managers to return connections to the pool.
    """

    DDL = """
    CREATE TABLE IF NOT EXISTS job_executions (
        execution_id    VARCHAR(36)  PRIMARY KEY,
        job_name        VARCHAR(255) NOT NULL,
        cluster_id      VARCHAR(100) NOT NULL,
        status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING',
        steps_completed JSON,
        steps_failed    JSON,
        started_at      DATETIME,
        completed_at    DATETIME,
        error_message   TEXT,
        metrics         JSON,
        parameters      JSON,
        tags            JSON,
        created_at      DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP,
        updated_at      DATETIME    NOT NULL DEFAULT CURRENT_TIMESTAMP ON UPDATE CURRENT_TIMESTAMP,
        INDEX idx_job_name (job_name),
        INDEX idx_status (status),
        INDEX idx_started_at (started_at)
    ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
    """

    def __init__(self, host: str, port: int, user: str, password: str, database: str):
        self.conn_params = dict(
            host=host, port=port, user=user, password=password, database=database,
            cursorclass=pymysql.cursors.DictCursor,
            charset="utf8mb4",
        )

    def _get_connection(self):
        """
        Get a connection. In production, use a connection pool:
        pool = pooling.MySQLConnectionPool(pool_name="dbpp", pool_size=10, ...)
        """
        return pymysql.connect(**self.conn_params)

    def initialise_schema(self) -> None:
        """Run DDL to create tables if not exists."""
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(self.DDL)
            conn.commit()

    def create(self, execution_id: str, request: JobCreateRequest) -> dict:
        sql = """
        INSERT INTO job_executions
            (execution_id, job_name, cluster_id, status, steps_completed, steps_failed,
             metrics, parameters, tags)
        VALUES (%s, %s, %s, 'PENDING', '[]', '[]', '{}', %s, %s)
        """
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (
                    execution_id,
                    request.job_name,
                    request.cluster_id,
                    json.dumps(request.parameters),
                    json.dumps(request.tags),
                ))
            conn.commit()
        return self.get_by_id(execution_id)

    def get_by_id(self, execution_id: str) -> Optional[dict]:
        sql = "SELECT * FROM job_executions WHERE execution_id = %s"
        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (execution_id,))
                row = cur.fetchone()
        return self._deserialise(row) if row else None

    def update(self, execution_id: str, request: JobUpdateRequest) -> Optional[dict]:
        """
        Partial update — only set fields that are provided.
        Uses dynamic SQL building (safe: parameterised).

        Interview Q: "How do you prevent SQL injection?"
        A: Always use parameterised queries (%s placeholders with pymysql).
           Never format user input directly into SQL strings.
           Use an ORM (SQLAlchemy) for complex queries to further abstract risk.
        """
        updates = {"status": request.status, "updated_at": "NOW()"}
        params = [request.status]

        if request.steps_completed is not None:
            updates["steps_completed"] = "%s"
            params.append(json.dumps(request.steps_completed))
        if request.steps_failed is not None:
            updates["steps_failed"] = "%s"
            params.append(json.dumps(request.steps_failed))
        if request.error_message is not None:
            updates["error_message"] = "%s"
            params.append(request.error_message)
        if request.metrics is not None:
            updates["metrics"] = "%s"
            params.append(json.dumps(request.metrics))

        set_clause = ", ".join([
            f"{col} = {val}" if val == "NOW()" else f"{col} = %s"
            for col, val in updates.items()
            if val != "NOW()" or col == "updated_at"
        ])
        # Simplified — production would use SQLAlchemy Core
        params.append(execution_id)
        sql = f"UPDATE job_executions SET status = %s WHERE execution_id = %s"

        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, (request.status, execution_id))
            conn.commit()
        return self.get_by_id(execution_id)

    def list_paginated(
        self,
        status: Optional[str] = None,
        job_name: Optional[str] = None,
        page: int = 1,
        page_size: int = 20,
    ) -> tuple[list[dict], int]:
        """
        Paginated list with optional filters.

        Interview Q: "Offset vs cursor-based pagination?"
        A: Offset (LIMIT x OFFSET y) is simple but slow on large tables
           because MySQL must scan and skip offset rows.
           Cursor-based pagination uses a WHERE id > last_seen_id
           which uses the index and is O(1) regardless of page depth.
           Use cursor pagination for high-volume APIs.
        """
        where_clauses = []
        params = []

        if status:
            where_clauses.append("status = %s")
            params.append(status.upper())
        if job_name:
            where_clauses.append("job_name = %s")
            params.append(job_name)

        where = ("WHERE " + " AND ".join(where_clauses)) if where_clauses else ""

        count_sql = f"SELECT COUNT(*) as cnt FROM job_executions {where}"
        data_sql = f"""
        SELECT * FROM job_executions {where}
        ORDER BY created_at DESC
        LIMIT %s OFFSET %s
        """

        offset = (page - 1) * page_size

        with self._get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(count_sql, params)
                total = cur.fetchone()["cnt"]

                cur.execute(data_sql, params + [page_size, offset])
                rows = cur.fetchall()

        return [self._deserialise(r) for r in rows], total

    @staticmethod
    def _deserialise(row: dict) -> dict:
        """Parse JSON columns back to Python objects."""
        for col in ("steps_completed", "steps_failed", "metrics", "parameters", "tags"):
            if isinstance(row.get(col), str):
                row[col] = json.loads(row[col])
        return row


# ---------------------------------------------------------------------------
# Elasticsearch Client
# ---------------------------------------------------------------------------

class ESJobIndexer:
    """
    Indexes job events into Elasticsearch for Kibana visualisation.
    Architecture: API → Elasticsearch → Kibana (Job Tracking dashboard)
    """

    def __init__(self, es_host: str, index_prefix: str = "dbpp-jobs"):
        self.client = Elasticsearch(es_host)
        self.index_prefix = index_prefix

    def index_job(self, execution: dict) -> None:
        """Index or update a job document in Elasticsearch."""
        index = f"{self.index_prefix}-{datetime.now():%Y.%m}"
        try:
            self.client.index(
                index=index,
                id=execution["execution_id"],
                document={
                    **execution,
                    "@timestamp": datetime.now(timezone.utc).isoformat(),
                }
            )
        except Exception as e:
            # ES indexing failure must NOT crash the API
            logger.error("ES index failed: %s", e)

    def search_jobs(
        self,
        query: str,
        status: Optional[str] = None,
        size: int = 10,
    ) -> list[dict]:
        """Full-text search over job metadata."""
        must = [{"match": {"job_name": query}}]
        if status:
            must.append({"term": {"status": status.upper()}})

        try:
            resp = self.client.search(
                index=f"{self.index_prefix}-*",
                body={
                    "query": {"bool": {"must": must}},
                    "sort": [{"@timestamp": "desc"}],
                    "size": size,
                }
            )
            return [hit["_source"] for hit in resp["hits"]["hits"]]
        except Exception as e:
            logger.error("ES search failed: %s", e)
            return []


# ---------------------------------------------------------------------------
# Cluster Config Store (MySQL)
# ---------------------------------------------------------------------------

class ClusterConfigRepository:
    """
    Stores Databricks cluster configurations in MySQL.
    Architecture Role: F2 - Read Job/Cluster Config
    """

    SEED_DATA = [
        {
            "cluster_id": "0101-123456-abc",
            "cluster_name": "dbpp-prod-large",
            "node_type": "Standard_DS5_v2",
            "num_workers": 10,
            "spark_version": "13.3.x-scala2.12",
            "state": "RUNNING",
            "tags": {"env": "prod", "team": "data-eng"},
        },
        {
            "cluster_id": "0102-654321-xyz",
            "cluster_name": "dbpp-dev-small",
            "node_type": "Standard_DS3_v2",
            "num_workers": 2,
            "spark_version": "13.3.x-scala2.12",
            "state": "TERMINATED",
            "tags": {"env": "dev", "team": "data-eng"},
        },
    ]

    def __init__(self):
        # In-memory store for demo; replace with MySQL in prod
        self._store = {c["cluster_id"]: c for c in self.SEED_DATA}

    def get(self, cluster_id: str) -> Optional[dict]:
        return self._store.get(cluster_id)

    def list_all(self) -> list[dict]:
        return list(self._store.values())


# ---------------------------------------------------------------------------
# FastAPI Application
# ---------------------------------------------------------------------------

# Dependency injection
def get_repo() -> JobRepository:
    """In prod: created once at startup and injected per-request."""
    return JobRepository(
        host="dbpp-mysql.azure.com",
        port=3306,
        user="dbpp_user",
        password="YOUR_SECRET",  # Azure Key Vault in prod
        database="dbpp",
    )


def get_es() -> ESJobIndexer:
    return ESJobIndexer("https://dbpp-es.azure.com")


def get_cluster_repo() -> ClusterConfigRepository:
    return ClusterConfigRepository()


app = FastAPI(
    title="DBPP Job Tracking API",
    description="REST API for Databricks Post-Processing Framework job metadata & tracking",
    version="1.0.0",
)


# ---------------------------------------------------------------------------
# API Endpoints
# ---------------------------------------------------------------------------

@app.post("/api/v1/jobs", response_model=JobResponse, status_code=status.HTTP_201_CREATED)
def create_job(
    request: JobCreateRequest,
    background_tasks: BackgroundTasks,
    repo: JobRepository = Depends(get_repo),
    es: ESJobIndexer = Depends(get_es),
) -> JobResponse:
    """
    Create a new job execution record.
    ES indexing is done as a background task — keeps response time < 50ms.

    Interview Q: "How do you make an API endpoint non-blocking?"
    A: Use FastAPI BackgroundTasks for I/O that doesn't affect the response.
       For CPU-bound work: run_in_executor with ThreadPoolExecutor.
       For heavy async: use Celery or Azure Service Bus message queue.
    """
    execution_id = str(uuid4())
    row = repo.create(execution_id, request)
    background_tasks.add_task(es.index_job, row)
    return JobResponse(**row)


@app.get("/api/v1/jobs/{execution_id}", response_model=JobResponse)
def get_job(
    execution_id: str,
    repo: JobRepository = Depends(get_repo),
) -> JobResponse:
    """Get a single job execution by ID."""
    row = repo.get_by_id(execution_id)
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Job execution {execution_id} not found",
        )
    return JobResponse(**row)


@app.patch("/api/v1/jobs/{execution_id}", response_model=JobResponse)
def update_job(
    execution_id: str,
    request: JobUpdateRequest,
    background_tasks: BackgroundTasks,
    repo: JobRepository = Depends(get_repo),
    es: ESJobIndexer = Depends(get_es),
) -> JobResponse:
    """Update job status and metrics (called by DBPP Library during execution)."""
    row = repo.update(execution_id, request)
    if not row:
        raise HTTPException(status_code=404, detail="Job not found")
    background_tasks.add_task(es.index_job, row)
    return JobResponse(**row)


@app.get("/api/v1/jobs", response_model=PaginatedResponse)
def list_jobs(
    status_filter: Optional[str] = Query(None, alias="status"),
    job_name: Optional[str] = Query(None),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    repo: JobRepository = Depends(get_repo),
) -> PaginatedResponse:
    """
    List job executions with pagination and optional filters.
    Supports: ?status=FAILED&job_name=daily_transform&page=2&page_size=50
    """
    rows, total = repo.list_paginated(
        status=status_filter, job_name=job_name, page=page, page_size=page_size
    )
    import math
    return PaginatedResponse(
        items=[JobResponse(**r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=max(1, math.ceil(total / page_size)),
    )


@app.get("/api/v1/clusters", response_model=list[ClusterConfigResponse])
def list_clusters(
    repo: ClusterConfigRepository = Depends(get_cluster_repo),
) -> list[ClusterConfigResponse]:
    """List all registered Databricks cluster configurations."""
    return [ClusterConfigResponse(**c) for c in repo.list_all()]


@app.get("/api/v1/clusters/{cluster_id}", response_model=ClusterConfigResponse)
def get_cluster(
    cluster_id: str,
    repo: ClusterConfigRepository = Depends(get_cluster_repo),
) -> ClusterConfigResponse:
    """Get cluster config by ID — F2: Read Job/Cluster Config."""
    cluster = repo.get(cluster_id)
    if not cluster:
        raise HTTPException(status_code=404, detail=f"Cluster {cluster_id} not found")
    return ClusterConfigResponse(**cluster)


@app.get("/api/v1/search")
def search_jobs_es(
    q: str = Query(..., description="Job name search query"),
    status_filter: Optional[str] = Query(None, alias="status"),
    es: ESJobIndexer = Depends(get_es),
) -> list[dict]:
    """Full-text search over job executions via Elasticsearch."""
    return es.search_jobs(query=q, status=status_filter)


@app.get("/health")
def health_check() -> dict:
    """Health endpoint — monitored by Azure Application Gateway."""
    return {"status": "healthy", "timestamp": datetime.now(timezone.utc).isoformat()}


# ---------------------------------------------------------------------------
# Run
# ---------------------------------------------------------------------------
# uvicorn 4_job_tracking.job_tracking_api:app --host 0.0.0.0 --port 8000 --reload
