"""Bronze: land raw CSV exactly as received (all columns as strings) plus ingestion metadata.

Idempotency: a file is identified by (path, modification time). Files already in the Bronze table are
skipped, so re-running the step adds nothing, while a factory re-uploading a corrected file under the
same name is picked up again. On Databricks this step can be swapped for Auto Loader
(`cloudFiles` + `trigger(availableNow=True)`), which tracks files in its own checkpoint.
"""

from __future__ import annotations

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from . import config as C
from .config import Env
from .io import append, read, table_exists

SOURCES = [
    (C.LANDING_FACTORIES, C.BRONZE_FACTORIES),
    (C.LANDING_SUPPLIERS, C.BRONZE_SUPPLIERS),
    (C.LANDING_WEIGH_TICKETS, C.BRONZE_WEIGH_TICKETS),
    (C.LANDING_STARCH_BATCHES, C.BRONZE_STARCH_BATCHES),
]


def ingest(spark: SparkSession, env: Env, landing_sub: str, table: str, run_id: str) -> int:
    try:
        raw = (
            spark.read.option("header", True)
            .option("mode", "PERMISSIVE")
            .csv(f"{env.landing(landing_sub)}/*.csv")
        )
    except AnalysisException:
        print(f"[bronze] {table}: no files under {env.landing(landing_sub)}")
        return 0

    raw = (
        raw.withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_modified_at", F.col("_metadata.file_modification_time"))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_run_id", F.lit(run_id))
    )
    if table_exists(spark, env, table):
        seen = read(spark, env, table).select("_source_file", "_source_modified_at").distinct()
        raw = raw.join(seen, ["_source_file", "_source_modified_at"], "left_anti")

    new_files = raw.select("_source_file").distinct().count()
    if new_files == 0:
        print(f"[bronze] {table}: nothing new")
        return 0
    append(raw, env, table)
    print(f"[bronze] {table}: ingested {new_files} new file(s)")
    return new_files


def run(spark: SparkSession, env: Env, run_id: str) -> dict[str, int]:
    return {table: ingest(spark, env, sub, table, run_id) for sub, table in SOURCES}
