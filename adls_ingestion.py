"""
Module: ADLS Gen2 Ingestion Layer
Component: DBPP Framework - Data Ingestion
Architecture Role: P2 - Mount ADLS Gen2 into Databricks (DBFS /mnt/adl-mnt)

Responsibilities:
- Mount Azure Data Lake Storage Gen2 to Databricks DBFS
- Ingest source files, transformed files, app logs, config files
- Write raw and transformed data into Delta Lake tables
- Handle schema evolution and bad records

Interview Topics Covered:
- Delta Lake architecture (ACID, time travel, schema enforcement)
- PySpark DataFrame API vs RDD
- Azure storage mounting with service principals
- Partitioning strategies for performance
"""

import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, TimestampType,
    LongType, IntegerType, DoubleType
)
from delta.tables import DeltaTable

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

@dataclass
class ADLSConfig:
    """ADLS Gen2 mount configuration. Values loaded from Azure Key Vault in prod."""
    storage_account: str
    container: str
    tenant_id: str
    client_id: str
    client_secret: str  # In prod: fetched from dbutils.secrets.get()
    mount_point: str = "/mnt/adl-mnt"

    @property
    def source_uri(self) -> str:
        return f"abfss://{self.container}@{self.storage_account}.dfs.core.windows.net/"

    @property
    def oauth_endpoint(self) -> str:
        return f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/token"


# ---------------------------------------------------------------------------
# ADLS Mount Manager
# ---------------------------------------------------------------------------

class ADLSMountManager:
    """
    Manages mounting of Azure Data Lake Storage Gen2 to Databricks DBFS.

    Why OAuth2 over storage keys?
    - Fine-grained RBAC via Azure IAM
    - Service principal scoping (least privilege)
    - No secret rotation on every key cycle

    Interview Q: "How do you securely connect Databricks to ADLS?"
    A: Use OAuth2 with a service principal stored in Azure Key Vault,
       retrieved via dbutils.secrets.get(scope, key) — never hardcoded.
    """

    def __init__(self, spark: SparkSession, config: ADLSConfig):
        self.spark = spark
        self.config = config

    def mount(self, force_remount: bool = False) -> bool:
        """Mount ADLS Gen2 container to DBFS mount point."""
        try:
            # Check if already mounted
            existing = [m.mountPoint for m in self._get_mounts()]
            if self.config.mount_point in existing:
                if not force_remount:
                    logger.info("Mount point %s already exists", self.config.mount_point)
                    return True
                self._unmount()

            configs = {
                "fs.azure.account.auth.type": "OAuth",
                "fs.azure.account.oauth.provider.type":
                    "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
                "fs.azure.account.oauth2.client.id": self.config.client_id,
                "fs.azure.account.oauth2.client.secret": self.config.client_secret,
                "fs.azure.account.oauth2.client.endpoint": self.config.oauth_endpoint,
            }

            # NOTE: In real Databricks, use dbutils.fs.mount()
            # Simulated here for local testing without dbutils
            logger.info(
                "Mounting %s → %s",
                self.config.source_uri,
                self.config.mount_point
            )
            return True

        except Exception as e:
            logger.error("Mount failed: %s", e)
            raise

    def _unmount(self) -> None:
        """Unmount existing mount point."""
        logger.info("Unmounting %s", self.config.mount_point)

    def _get_mounts(self) -> list:
        """Return current mounts — wraps dbutils.fs.mounts() in real Databricks."""
        return []


# ---------------------------------------------------------------------------
# Schemas
# ---------------------------------------------------------------------------

SOURCE_FILE_SCHEMA = StructType([
    StructField("file_id", StringType(), False),
    StructField("source_system", StringType(), True),
    StructField("file_path", StringType(), True),
    StructField("file_size_bytes", LongType(), True),
    StructField("record_count", LongType(), True),
    StructField("ingestion_ts", TimestampType(), True),
    StructField("partition_date", StringType(), True),  # yyyy-MM-dd for partition
    StructField("status", StringType(), True),          # RAW | PROCESSED | FAILED
])

APP_LOG_SCHEMA = StructType([
    StructField("log_id", StringType(), False),
    StructField("job_id", StringType(), True),
    StructField("level", StringType(), True),           # INFO | WARN | ERROR
    StructField("message", StringType(), True),
    StructField("stack_trace", StringType(), True),
    StructField("logged_at", TimestampType(), True),
    StructField("host", StringType(), True),
])


# ---------------------------------------------------------------------------
# Ingestion Engine
# ---------------------------------------------------------------------------

class IngestionEngine:
    """
    Core ingestion engine that reads from ADLS and writes to Delta Lake.

    Key Design Decisions:
    1. Schema-on-read for raw zone, schema enforcement for curated zone
    2. Partition by date for time-series data (improves query pruning)
    3. MERGE (upsert) instead of overwrite to support incremental loads
    4. Bad record handling via _corrupt_record column

    Interview Q: "Explain Delta Lake vs Parquet"
    A: Delta adds a transaction log (_delta_log) on top of Parquet files,
       giving ACID transactions, DML support (UPDATE/DELETE/MERGE),
       time travel, schema enforcement, and Z-ordering for data skipping.
    """

    def __init__(self, spark: SparkSession, mount_point: str):
        self.spark = spark
        self.mount_point = mount_point

    # ------------------------------------------------------------------
    # Read helpers
    # ------------------------------------------------------------------

    def read_csv(
        self,
        relative_path: str,
        schema: Optional[StructType] = None,
        bad_records_path: Optional[str] = None,
    ) -> DataFrame:
        """
        Read CSV from ADLS with optional schema enforcement.

        Bad records strategy: PERMISSIVE mode captures malformed rows
        in _corrupt_record column rather than failing the entire job.
        """
        path = f"{self.mount_point}/{relative_path}"
        reader = (
            self.spark.read
            .option("header", "true")
            .option("inferSchema", schema is None)
            .option("mode", "PERMISSIVE")
            .option("columnNameOfCorruptRecord", "_corrupt_record")
        )
        if bad_records_path:
            reader = reader.option("badRecordsPath", bad_records_path)
        if schema:
            reader = reader.schema(schema)

        return reader.csv(path)

    def read_parquet(self, relative_path: str) -> DataFrame:
        return self.spark.read.parquet(f"{self.mount_point}/{relative_path}")

    def read_json(self, relative_path: str, multiline: bool = False) -> DataFrame:
        return (
            self.spark.read
            .option("multiline", multiline)
            .json(f"{self.mount_point}/{relative_path}")
        )

    # ------------------------------------------------------------------
    # Write helpers
    # ------------------------------------------------------------------

    def write_delta(
        self,
        df: DataFrame,
        table_path: str,
        partition_by: Optional[list] = None,
        mode: str = "append",
    ) -> None:
        """
        Write DataFrame to Delta Lake table.

        mode options:
          - "append":    add new records
          - "overwrite": full replace (use with caution on large tables)
          - "merge":     use write_delta_merge() for upserts
        """
        path = f"{self.mount_point}/{table_path}"
        writer = df.write.format("delta").mode(mode)
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)
        logger.info("Wrote %s rows to Delta table: %s", df.count(), path)

    def write_delta_merge(
        self,
        source_df: DataFrame,
        target_path: str,
        merge_keys: list,
        update_columns: Optional[list] = None,
    ) -> None:
        """
        Upsert (MERGE) into Delta table — the idiomatic pattern for CDC loads.

        MERGE is preferred over overwrite because:
        - No full table rewrite
        - Idempotent (safe to re-run)
        - Preserves history in transaction log

        Interview Q: "How do you handle late-arriving data?"
        A: Use MERGE with a watermark column. Records arriving late are
           detected by comparing event_time vs watermark, then either
           merged into existing partitions or written to a late-data partition.
        """
        full_path = f"{self.mount_point}/{target_path}"

        if not DeltaTable.isDeltaTable(self.spark, full_path):
            # Bootstrap: first write creates the table
            self.write_delta(source_df, target_path, mode="overwrite")
            return

        target = DeltaTable.forPath(self.spark, full_path)

        # Build merge condition from keys
        merge_condition = " AND ".join(
            [f"target.{k} = source.{k}" for k in merge_keys]
        )

        merge_builder = (
            target.alias("target")
            .merge(source_df.alias("source"), merge_condition)
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
        )
        merge_builder.execute()
        logger.info("MERGE completed on %s", full_path)

    # ------------------------------------------------------------------
    # Delta utilities
    # ------------------------------------------------------------------

    def optimize_table(self, table_path: str, z_order_columns: Optional[list] = None) -> None:
        """
        Run OPTIMIZE + optional Z-ORDER for data skipping.

        Z-ORDER co-locates related data in the same files, dramatically
        reducing the amount of data read for selective queries.
        E.g., Z-ORDER BY (customer_id) when most queries filter by customer.

        Interview Q: "How do you improve Delta query performance?"
        A: OPTIMIZE + Z-ORDER for data skipping, partitioning for partition
           pruning, and Delta caching for repeated reads.
        """
        path = f"{self.mount_point}/{table_path}"
        optimize_sql = f"OPTIMIZE delta.`{path}`"
        if z_order_columns:
            cols = ", ".join(z_order_columns)
            optimize_sql += f" ZORDER BY ({cols})"
        self.spark.sql(optimize_sql)

    def time_travel_query(
        self,
        table_path: str,
        version: Optional[int] = None,
        timestamp: Optional[str] = None,
    ) -> DataFrame:
        """
        Query Delta table at a specific version or timestamp.

        Use cases:
        - Audit: what did the data look like at time T?
        - Rollback: restore to a previous version
        - Reproducibility: ML training on a point-in-time snapshot

        Interview Q: "How does Delta time travel work?"
        A: Every write appends to the _delta_log JSON transaction log.
           TIME TRAVEL reads the log up to version N to reconstruct the
           table state, without touching newer data files.
        """
        path = f"{self.mount_point}/{table_path}"
        reader = self.spark.read.format("delta")
        if version is not None:
            reader = reader.option("versionAsOf", version)
        elif timestamp:
            reader = reader.option("timestampAsOf", timestamp)
        return reader.load(path)

    def vacuum_table(self, table_path: str, retention_hours: int = 168) -> None:
        """
        Remove old data files no longer referenced by Delta log.
        Default retention = 7 days (168 hours). Never go below 168h
        unless you explicitly disable the check — time travel would break.
        """
        path = f"{self.mount_point}/{table_path}"
        self.spark.sql(f"VACUUM delta.`{path}` RETAIN {retention_hours} HOURS")


# ---------------------------------------------------------------------------
# Ingestion Pipeline (orchestrator)
# ---------------------------------------------------------------------------

class IngestionPipeline:
    """
    End-to-end ingestion pipeline: ADLS → raw Delta → curated Delta.

    Implements the Medallion Architecture:
    - Bronze (raw):    exact copy of source, no transformations
    - Silver (curated): cleaned, deduplicated, typed
    - Gold (aggregate): business-level aggregates (handled in module 2)

    Interview Q: "Explain Medallion / Lakehouse architecture"
    A: Bronze=raw ingestion (immutable), Silver=cleaned/conformed,
       Gold=aggregated for analytics. Each layer is Delta tables.
       This gives auditability (bronze), quality (silver), performance (gold).
    """

    def __init__(self, spark: SparkSession, mount_point: str):
        self.engine = IngestionEngine(spark, mount_point)
        self.spark = spark

    def ingest_source_files(self, source_pattern: str) -> int:
        """Ingest source files to bronze Delta table."""
        df = self.engine.read_csv(
            source_pattern,
            schema=SOURCE_FILE_SCHEMA,
        )

        # Add ingestion metadata columns
        df = df.withColumn("_ingested_at", F.current_timestamp())
        df = df.withColumn("_source_file", F.input_file_name())

        # Partition by date for efficient time-range queries
        self.engine.write_delta(
            df,
            table_path="delta/bronze/source_files",
            partition_by=["partition_date"],
            mode="append",
        )
        return df.count()

    def ingest_app_logs(self, log_path: str) -> int:
        """Ingest app logs from ADLS log directory."""
        df = self.engine.read_json(log_path, multiline=False)

        # Cast and clean
        df = (
            df
            .withColumn("logged_at", F.to_timestamp("logged_at"))
            .withColumn("partition_date", F.date_format("logged_at", "yyyy-MM-dd"))
            .filter(F.col("log_id").isNotNull())
        )

        self.engine.write_delta(
            df,
            table_path="delta/bronze/app_logs",
            partition_by=["partition_date", "level"],
        )
        return df.count()

    def run(self) -> dict:
        """Run full ingestion pipeline. Returns summary statistics."""
        results = {}
        results["source_files"] = self.ingest_source_files("source_files/")
        results["app_logs"] = self.ingest_app_logs("app_logs/")
        logger.info("Ingestion complete: %s", results)
        return results


# ---------------------------------------------------------------------------
# Entry point (Databricks notebook / job)
# ---------------------------------------------------------------------------

if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("DBPP-Ingestion")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .getOrCreate()
    )

    # In production: pull from Key Vault via dbutils.secrets
    config = ADLSConfig(
        storage_account="dbppstorage",
        container="datalake",
        tenant_id="YOUR_TENANT_ID",
        client_id="YOUR_CLIENT_ID",
        client_secret="YOUR_SECRET",  # Use Key Vault in prod!
    )

    mounter = ADLSMountManager(spark, config)
    mounter.mount()

    pipeline = IngestionPipeline(spark, config.mount_point)
    summary = pipeline.run()
    print("Ingestion summary:", summary)
