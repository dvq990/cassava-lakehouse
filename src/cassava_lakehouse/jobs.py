"""Entry points for the Databricks job tasks (python_wheel_task) and for a local end-to-end run."""

from __future__ import annotations

import argparse
import json
import os
import shutil
import sys
import tempfile
import uuid

from pyspark.sql import SparkSession

from . import bronze, gold, silver
from .config import Env
from .generate import generate_batch


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser()
    p.add_argument("--catalog", default=None, help="Unity Catalog catalog (omit locally)")
    p.add_argument("--schema", required=True)
    p.add_argument("--landing", default=None, help="Defaults to /Volumes/<catalog>/<schema>/landing")
    p.add_argument("--format", default="delta", choices=["delta", "parquet"])
    p.add_argument("--run-id", default=None)
    p.add_argument("--batch", default="1", help="generate only: 1, 2 or all")
    p.add_argument("--price-spread-alert-pct", type=float, default=5.0)
    return p


def _env(args: argparse.Namespace) -> Env:
    landing = args.landing or f"/Volumes/{args.catalog}/{args.schema}/landing"
    return Env(
        schema=args.schema,
        landing_path=landing,
        catalog=args.catalog,
        table_format=args.format,
        price_spread_alert_pct=args.price_spread_alert_pct,
    )


def _spark() -> SparkSession:
    spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()
    spark.conf.set("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
    return spark


def _args(argv: list[str] | None) -> argparse.Namespace:
    args = _parser().parse_args(sys.argv[1:] if argv is None else argv)
    args.run_id = args.run_id or uuid.uuid4().hex[:12]
    return args


def generate_main(argv: list[str] | None = None) -> None:
    args = _args(argv)
    env = _env(args)
    if env.catalog:  # on Databricks: make sure the schema and the landing Volume exist
        spark = _spark()
        spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{env.catalog}`.`{env.schema}`")
        spark.sql(f"CREATE VOLUME IF NOT EXISTS `{env.catalog}`.`{env.schema}`.`landing`")
    batches = [1, 2] if args.batch == "all" else [int(args.batch)]
    for b in batches:
        print(f"[generate] batch {b}: {generate_batch(env.landing_path, b)}")


def bronze_main(argv: list[str] | None = None) -> None:
    args = _args(argv)
    print(json.dumps(bronze.run(_spark(), _env(args), args.run_id)))


def silver_main(argv: list[str] | None = None) -> None:
    args = _args(argv)
    print(json.dumps(silver.run(_spark(), _env(args), args.run_id)))


def gold_main(argv: list[str] | None = None) -> None:
    args = _args(argv)
    print(json.dumps(gold.run(_spark(), _env(args), args.run_id)))


# ---------- local ----------------------------------------------------------------------------------


def local_spark(warehouse: str, table_format: str = "parquet") -> SparkSession:
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("cassava-lakehouse-local")
        .config("spark.sql.warehouse.dir", warehouse)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.ansi.enabled", "true")  # serverless runs with ANSI on; fail the same way locally
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.ui.enabled", "false")
    )
    if table_format == "delta":
        from delta import configure_spark_with_delta_pip  # pip install delta-spark

        builder = configure_spark_with_delta_pip(
            builder.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension").config(
                "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
            )
        )
    return builder.getOrCreate()


def run_pipeline(spark: SparkSession, env: Env, run_id: str) -> dict:
    return {
        "bronze": bronze.run(spark, env, run_id),
        "silver": silver.run(spark, env, run_id),
        "gold": gold.run(spark, env, run_id),
    }


def local_main(argv: list[str] | None = None) -> None:
    """Generate both batches and run the whole pipeline locally, batch by batch, then once more to
    show the re-run changes nothing."""
    p = argparse.ArgumentParser()
    p.add_argument("--workdir", default=os.path.join(tempfile.gettempdir(), "cassava-lakehouse"))
    p.add_argument("--format", default="parquet", choices=["delta", "parquet"])
    a = p.parse_args(sys.argv[1:] if argv is None else argv)

    shutil.rmtree(a.workdir, ignore_errors=True)  # local catalog is in-memory: start clean
    spark = local_spark(os.path.join(a.workdir, "warehouse"), a.format)
    env = Env(schema="cassava_local", landing_path=os.path.join(a.workdir, "landing"), table_format=a.format)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {env.schema}")
    for batch in (1, 2):
        generate_batch(env.landing_path, batch)
        print(json.dumps(run_pipeline(spark, env, f"local-batch-{batch}"), indent=2))
    print(json.dumps(run_pipeline(spark, env, "local-rerun"), indent=2))
