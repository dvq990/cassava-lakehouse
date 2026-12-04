"""Table read/write helpers. Every write here is idempotent: re-running a step gives the same tables."""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .config import Env


def table_exists(spark: SparkSession, env: Env, name: str) -> bool:
    return spark.catalog.tableExists(env.table(name))


def read(spark: SparkSession, env: Env, name: str) -> DataFrame:
    return spark.table(env.table(name))


def append(df: DataFrame, env: Env, name: str) -> None:
    df.write.format(env.table_format).mode("append").saveAsTable(env.table(name))


def overwrite(df: DataFrame, env: Env, name: str) -> None:
    """Full refresh. Delta keeps the previous version (time travel); parquet needs the plan cut first
    because Spark refuses to overwrite a parquet table it is reading from in the same query."""
    if env.table_format != "delta":
        df = df.localCheckpoint()
    (
        df.write.format(env.table_format)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(env.table(name))
    )


def latest_per_key(df: DataFrame, keys: Sequence[str], order_cols: Sequence[str]) -> DataFrame:
    """Keep one row per business key: the one with the greatest order_cols (first wins on ties)."""
    w = Window.partitionBy(*keys).orderBy(*[F.col(c).desc_nulls_last() for c in order_cols])
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def upsert(df: DataFrame, env: Env, name: str, keys: Sequence[str], order_col: str) -> None:
    """Insert new keys, update existing keys only when the incoming row is strictly newer.

    Delta: a single MERGE statement (atomic, works on serverless / Spark Connect).
    Parquet (local tests only): the same semantics emulated with union + latest_per_key + overwrite.
    """
    spark = df.sparkSession
    target = env.table(name)
    if not spark.catalog.tableExists(target):
        df.write.format(env.table_format).saveAsTable(target)
        return

    if env.table_format == "delta":
        view = f"_src_{name}"
        df.createOrReplaceTempView(view)
        on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
        spark.sql(
            f"""
            MERGE INTO {target} AS t
            USING {view} AS s
            ON {on}
            WHEN MATCHED AND s.`{order_col}` > t.`{order_col}` THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
            """
        )
        spark.catalog.dropTempView(view)
        return

    existing = spark.table(target)
    combined = existing.withColumn("_prio", F.lit(1)).unionByName(
        df.select(*existing.columns).withColumn("_prio", F.lit(0))
    )
    merged = latest_per_key(combined, keys, [order_col, "_prio"]).drop("_prio")
    overwrite(merged, env, name)
