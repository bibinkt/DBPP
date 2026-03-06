"""
Module: PySpark Transformation Engine
Component: DBPP Framework - Silver/Gold Layer Transformations
Architecture Role: F4 - Read/Write Delta Tables via Spark

Responsibilities:
- Transform bronze Delta tables → silver (cleaned, typed)
- Build gold aggregates for analytics
- Apply data quality rules and SLA checks
- Demonstrate advanced PySpark patterns for senior interviews

Interview Topics Covered:
- Spark execution model (DAG, stages, tasks, shuffles)
- Broadcast joins vs sort-merge joins
- Window functions
- Repartitioning strategies
- UDFs vs built-in functions (and why built-ins win)
- Handling skewed data
"""

import logging
from abc import ABC, abstractmethod
from dataclasses import dataclass
from functools import wraps
from typing import Callable, Optional

from pyspark.sql import SparkSession, DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    TimestampType, LongType, DoubleType, BooleanType
)

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# Decorators for cross-cutting concerns
# ---------------------------------------------------------------------------

def log_transform(func: Callable) -> Callable:
    """
    Decorator that logs row counts before/after a transformation.

    Interview Q: "How do you debug slow Spark jobs?"
    A: Add count() checkpoints to isolate which stage has data explosion
       or unexpected filtering. Use explain() to inspect physical plan.
       Check Spark UI for shuffle read/write sizes and stage durations.
    """
    @wraps(func)
    def wrapper(self, df: DataFrame, *args, **kwargs) -> DataFrame:
        logger.info("[%s] Input rows: %d", func.__name__, df.count())
        result = func(self, df, *args, **kwargs)
        logger.info("[%s] Output rows: %d", func.__name__, result.count())
        return result
    return wrapper


def cache_if_large(threshold_rows: int = 1_000_000):
    """Decorator: cache DataFrame if it exceeds threshold (avoids recomputation)."""
    def decorator(func: Callable) -> Callable:
        @wraps(func)
        def wrapper(self, df: DataFrame, *args, **kwargs) -> DataFrame:
            result = func(self, df, *args, **kwargs)
            # In practice: check df.count() but that triggers an action
            # Production: estimate via storageLevel or stats
            return result
        return wrapper
    return decorator


# ---------------------------------------------------------------------------
# Data Quality Framework
# ---------------------------------------------------------------------------

@dataclass
class DQRule:
    """A single data quality rule."""
    name: str
    condition: str          # Spark SQL expression that should be TRUE for valid rows
    severity: str = "ERROR" # ERROR | WARN


class DataQualityChecker:
    """
    Validates DataFrames against a set of DQ rules.

    Interview Q: "How do you implement data quality in a pipeline?"
    A: Define rules as SQL expressions, apply them to flag bad rows
       (soft fail), or raise exceptions (hard fail). Write failures to
       a quarantine table for investigation rather than silently dropping.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def check(self, df: DataFrame, rules: list[DQRule]) -> tuple[DataFrame, DataFrame]:
        """
        Apply rules and split into (clean_df, quarantine_df).
        Returns both so pipeline can write quarantine separately.
        """
        # Add a column per rule (True = pass)
        checked = df
        rule_cols = []
        for rule in rules:
            col_name = f"_dq_{rule.name}"
            checked = checked.withColumn(col_name, F.expr(rule.condition))
            rule_cols.append(col_name)

        # Rows passing ALL rules
        all_pass = " AND ".join(rule_cols)
        clean_df = checked.filter(F.expr(all_pass)).drop(*rule_cols)

        # Rows failing ANY rule
        any_fail = " OR ".join([f"NOT {c}" for c in rule_cols])
        quarantine_df = (
            checked
            .filter(F.expr(any_fail))
            .withColumn("_dq_failed_rules",
                F.concat_ws(",", *[
                    F.when(~F.col(c), F.lit(c.replace("_dq_", ""))).otherwise(F.lit(None))
                    for c in rule_cols
                ])
            )
            .drop(*rule_cols)
        )

        logger.info(
            "DQ: %d clean, %d quarantined",
            clean_df.count(), quarantine_df.count()
        )
        return clean_df, quarantine_df


# ---------------------------------------------------------------------------
# Base Transformer
# ---------------------------------------------------------------------------

class BaseTransformer(ABC):
    """
    Abstract base class for all transformers.
    Enforces the transform() contract across all pipeline stages.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    @abstractmethod
    def transform(self, df: DataFrame) -> DataFrame:
        """Apply transformations. Must return a new DataFrame (immutable)."""
        ...

    def explain_plan(self, df: DataFrame) -> None:
        """Print physical execution plan — useful during optimisation."""
        df.explain(extended=True)


# ---------------------------------------------------------------------------
# Silver Layer Transformers
# ---------------------------------------------------------------------------

class SourceFileTransformer(BaseTransformer):
    """
    Bronze → Silver transformation for source_files table.

    Transformations:
    1. Deduplicate by file_id (keep latest)
    2. Standardise status values
    3. Derive file size category
    4. Type cast and null handling
    """

    @log_transform
    def transform(self, df: DataFrame) -> DataFrame:
        # Step 1: Deduplicate — keep latest record per file_id
        # Window function: partition by key, order by timestamp desc
        window = Window.partitionBy("file_id").orderBy(F.desc("ingestion_ts"))
        deduplicated = (
            df
            .withColumn("_row_num", F.row_number().over(window))
            .filter(F.col("_row_num") == 1)
            .drop("_row_num")
        )

        # Step 2: Standardise status
        deduplicated = deduplicated.withColumn(
            "status",
            F.when(F.col("status").isin("raw", "RAW", "Raw"), F.lit("RAW"))
             .when(F.col("status").isin("processed", "PROCESSED"), F.lit("PROCESSED"))
             .when(F.col("status").isin("failed", "FAILED", "ERROR"), F.lit("FAILED"))
             .otherwise(F.lit("UNKNOWN"))
        )

        # Step 3: Derive file size category (avoid UDF — use built-in when/otherwise)
        # WHY: Python UDFs serialize data to Python process — 10-100x slower than
        # built-in Spark functions that run in JVM/native code.
        # Interview Q: "When would you use a UDF?" → Only when no built-in equivalent.
        deduplicated = deduplicated.withColumn(
            "size_category",
            F.when(F.col("file_size_bytes") < 1_048_576, F.lit("SMALL"))        # < 1MB
             .when(F.col("file_size_bytes") < 104_857_600, F.lit("MEDIUM"))     # < 100MB
             .when(F.col("file_size_bytes") < 1_073_741_824, F.lit("LARGE"))    # < 1GB
             .otherwise(F.lit("XLARGE"))
        )

        # Step 4: Fill nulls with meaningful defaults
        return deduplicated.fillna({
            "source_system": "UNKNOWN",
            "record_count": 0,
            "status": "UNKNOWN",
        })


class AppLogTransformer(BaseTransformer):
    """
    Bronze → Silver transformation for app_logs.
    Enriches logs with parsed fields, session windows.
    """

    @log_transform
    def transform(self, df: DataFrame) -> DataFrame:
        transformed = (
            df
            # Normalise log level
            .withColumn("level", F.upper(F.col("level")))
            # Extract job_id prefix for grouping (e.g. "job_abc_001" → "job_abc")
            .withColumn(
                "job_family",
                F.regexp_extract(F.col("job_id"), r"^(job_[a-z]+)", 1)
            )
            # Flag error logs
            .withColumn("is_error", F.col("level").isin("ERROR", "FATAL"))
            # Truncate stack_trace for storage efficiency
            .withColumn(
                "stack_trace",
                F.when(
                    F.length(F.col("stack_trace")) > 2000,
                    F.concat(F.substring(F.col("stack_trace"), 1, 2000), F.lit("...[truncated]"))
                ).otherwise(F.col("stack_trace"))
            )
        )
        return transformed


# ---------------------------------------------------------------------------
# Gold Layer: Aggregation Engine
# ---------------------------------------------------------------------------

class AggregationEngine:
    """
    Builds Gold-layer aggregates consumed by dashboards and APIs.

    Interview Q: "How do you optimise aggregations in Spark?"
    A: 1. Filter early (push predicates down).
       2. Use built-in agg functions (not Python UDFs).
       3. Repartition before groupBy to reduce shuffle size.
       4. For large dimensions, consider pre-aggregating and broadcasting.
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def job_summary_by_date(self, logs_df: DataFrame) -> DataFrame:
        """
        Daily job execution summary — backbone of the Kibana dashboard.
        Gold table: gold/job_daily_summary
        """
        return (
            logs_df
            .filter(F.col("partition_date").isNotNull())
            .groupBy("partition_date", "job_family", "level")
            .agg(
                F.count("*").alias("event_count"),
                F.countDistinct("job_id").alias("unique_jobs"),
                F.min("logged_at").alias("first_event"),
                F.max("logged_at").alias("last_event"),
            )
            .orderBy("partition_date", "job_family")
        )

    def error_rate_by_hour(self, logs_df: DataFrame) -> DataFrame:
        """
        Hourly error rate — used to trigger PagerDuty alerts via Kibana.
        Demonstrates window functions over time.
        """
        hourly = logs_df.withColumn(
            "hour_bucket",
            F.date_trunc("hour", F.col("logged_at"))
        )

        totals = hourly.groupBy("hour_bucket").agg(
            F.count("*").alias("total_events")
        )
        errors = (
            hourly
            .filter(F.col("is_error"))
            .groupBy("hour_bucket")
            .agg(F.count("*").alias("error_events"))
        )

        return (
            totals
            .join(errors, "hour_bucket", "left")
            .withColumn("error_events", F.coalesce(F.col("error_events"), F.lit(0)))
            .withColumn(
                "error_rate_pct",
                F.round(
                    F.col("error_events") / F.col("total_events") * 100,
                    2
                )
            )
            .orderBy("hour_bucket")
        )

    def file_ingestion_stats(self, files_df: DataFrame) -> DataFrame:
        """
        Aggregated file ingestion KPIs by source system.
        Gold table consumed by the Job Tracking API.
        """
        return (
            files_df
            .groupBy("source_system", "size_category", "partition_date")
            .agg(
                F.count("*").alias("file_count"),
                F.sum("file_size_bytes").alias("total_bytes"),
                F.sum("record_count").alias("total_records"),
                F.countDistinct(
                    F.when(F.col("status") == "FAILED", F.col("file_id"))
                ).alias("failed_files"),
            )
        )


# ---------------------------------------------------------------------------
# Join Strategies — critical for performance interviews
# ---------------------------------------------------------------------------

class JoinOptimiser:
    """
    Demonstrates different join strategies and when to use each.

    Interview Deep-Dive: Spark Join Strategies
    ==========================================
    1. Broadcast Hash Join (BHJ):
       - One table fits in memory (~10MB default, configurable)
       - Driver broadcasts small table to all executors
       - No shuffle needed → very fast
       - Set: spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "50MB")

    2. Sort-Merge Join (SMJ):
       - Both tables are large
       - Data is sorted on join key, then merged
       - Requires shuffle — expensive but scalable

    3. Shuffle Hash Join:
       - One side is small enough to build a hash table
       - Spark auto-selects when stats are available

    4. Skew Handling:
       - Skewed keys → one task handles disproportionate data
       - Solutions: salting, skew hints, AQE (Adaptive Query Execution)
    """

    def __init__(self, spark: SparkSession):
        self.spark = spark

    def broadcast_join_example(
        self,
        large_df: DataFrame,
        small_df: DataFrame,
        join_key: str,
    ) -> DataFrame:
        """Force broadcast join for small lookup tables."""
        return large_df.join(
            F.broadcast(small_df),  # Hint to Spark: broadcast this side
            join_key,
            "left"
        )

    def handle_skewed_join(
        self,
        left_df: DataFrame,
        right_df: DataFrame,
        skewed_key: str,
        salt_buckets: int = 10,
    ) -> DataFrame:
        """
        Salting technique to handle data skew on join key.

        Problem: If 80% of rows have job_id = "batch_001", one task
        handles 80% of the data → OOM or straggler task.

        Solution: Add random salt [0-9] to left key, explode right key
        across all salts → distribute work evenly.

        Interview Q: "You have a Spark job with one very slow stage, what do you do?"
        A: Check Spark UI for task time distribution. If one task >> others,
           suspect data skew. Investigate key cardinality, then apply salting
           or use AQE (spark.sql.adaptive.skewJoin.enabled = true).
        """
        left_salted = left_df.withColumn(
            f"{skewed_key}_salted",
            F.concat(
                F.col(skewed_key).cast(StringType()),
                F.lit("_"),
                (F.rand() * salt_buckets).cast("int").cast(StringType())
            )
        )

        # Explode right side across all salt values
        right_exploded = right_df.crossJoin(
            self.spark.range(salt_buckets).select(
                F.col("id").alias("salt")
            )
        ).withColumn(
            f"{skewed_key}_salted",
            F.concat(
                F.col(skewed_key).cast(StringType()),
                F.lit("_"),
                F.col("salt").cast(StringType())
            )
        ).drop("salt")

        return left_salted.join(
            right_exploded,
            f"{skewed_key}_salted",
            "inner"
        ).drop(f"{skewed_key}_salted")


# ---------------------------------------------------------------------------
# Streaming Transformer (Spark Structured Streaming)
# ---------------------------------------------------------------------------

class StreamingTransformer:
    """
    Real-time log processing using Spark Structured Streaming.

    Architecture: Event Hub / Kafka → Spark Streaming → Delta Lake sink

    Interview Q: "How does Spark Structured Streaming differ from Spark Streaming?"
    A: Structured Streaming uses micro-batches (or continuous mode) on DataFrames,
       with exactly-once semantics via checkpointing. Legacy DStream API operates
       on RDDs with less fault tolerance. Structured Streaming integrates with
       Delta (trigger.Once, foreachBatch) for reliable writes.

    Interview Q: "Explain watermarking in Structured Streaming"
    A: Watermark defines how late data can arrive. With .withWatermark("ts", "10 minutes"),
       Spark holds state for 10 minutes past the latest event time, then drops
       late records to bound memory usage. Necessary for windowed aggregations.
    """

    def __init__(self, spark: SparkSession, checkpoint_path: str):
        self.spark = spark
        self.checkpoint_path = checkpoint_path

    def create_streaming_query(
        self,
        input_path: str,
        output_path: str,
        schema: StructType,
    ):
        """Read streaming files and write to Delta with windowed aggregation."""
        stream_df = (
            self.spark.readStream
            .schema(schema)
            .option("maxFilesPerTrigger", 100)  # Throttle ingestion rate
            .json(input_path)
        )

        # Apply watermark for late data handling
        windowed = (
            stream_df
            .withWatermark("logged_at", "10 minutes")
            .groupBy(
                F.window("logged_at", "5 minutes"),  # 5-min tumbling window
                "level",
                "job_family",
            )
            .agg(
                F.count("*").alias("event_count"),
                F.sum(F.col("is_error").cast("int")).alias("error_count"),
            )
        )

        query = (
            windowed.writeStream
            .outputMode("append")   # Only emit completed windows
            .format("delta")
            .option("checkpointLocation", f"{self.checkpoint_path}/streaming_logs")
            .trigger(processingTime="30 seconds")
            .start(output_path)
        )
        return query


# ---------------------------------------------------------------------------
# Pipeline Orchestrator
# ---------------------------------------------------------------------------

class TransformationPipeline:
    """
    Orchestrates all transformation steps: bronze → silver → gold.
    Each step reads from and writes to Delta Lake (no in-memory passing).
    This ensures fault tolerance — restart from any checkpoint.
    """

    def __init__(self, spark: SparkSession, mount_point: str):
        self.spark = spark
        self.mount = mount_point
        self.dq = DataQualityChecker(spark)
        self.file_transformer = SourceFileTransformer(spark)
        self.log_transformer = AppLogTransformer(spark)
        self.agg = AggregationEngine(spark)

    def _delta_path(self, relative: str) -> str:
        return f"{self.mount}/{relative}"

    def run_silver(self) -> None:
        """Bronze → Silver transformations with DQ checks."""

        # --- Source Files ---
        bronze_files = self.spark.read.format("delta").load(
            self._delta_path("delta/bronze/source_files")
        )

        dq_rules = [
            DQRule("file_id_not_null", "file_id IS NOT NULL"),
            DQRule("positive_size", "file_size_bytes >= 0"),
            DQRule("valid_status", "status IN ('RAW','PROCESSED','FAILED','UNKNOWN')", "WARN"),
        ]
        clean_files, quarantine_files = self.dq.check(bronze_files, dq_rules)
        silver_files = self.file_transformer.transform(clean_files)

        silver_files.write.format("delta").mode("overwrite").save(
            self._delta_path("delta/silver/source_files")
        )
        quarantine_files.write.format("delta").mode("append").save(
            self._delta_path("delta/quarantine/source_files")
        )

        # --- App Logs ---
        bronze_logs = self.spark.read.format("delta").load(
            self._delta_path("delta/bronze/app_logs")
        )
        silver_logs = self.log_transformer.transform(bronze_logs)
        silver_logs.write.format("delta").mode("overwrite").save(
            self._delta_path("delta/silver/app_logs")
        )

    def run_gold(self) -> None:
        """Silver → Gold aggregations."""
        silver_logs = self.spark.read.format("delta").load(
            self._delta_path("delta/silver/app_logs")
        )
        silver_files = self.spark.read.format("delta").load(
            self._delta_path("delta/silver/source_files")
        )

        # Write gold aggregates
        self.agg.job_summary_by_date(silver_logs).write.format("delta").mode("overwrite").save(
            self._delta_path("delta/gold/job_daily_summary")
        )
        self.agg.error_rate_by_hour(silver_logs).write.format("delta").mode("overwrite").save(
            self._delta_path("delta/gold/hourly_error_rates")
        )
        self.agg.file_ingestion_stats(silver_files).write.format("delta").mode("overwrite").save(
            self._delta_path("delta/gold/file_ingestion_stats")
        )

    def run(self) -> None:
        logger.info("Starting transformation pipeline...")
        self.run_silver()
        logger.info("Silver layer complete.")
        self.run_gold()
        logger.info("Gold layer complete.")
