"""End-to-end: generate batch 1, run Bronze->Silver->Gold, generate batch 2, run again, then re-run with
no new files. Asserts the properties a reviewer would check on a production pipeline."""

import csv
import datetime as dt
import glob

import pytest
from pyspark.sql import functions as F

from cassava_lakehouse import config as C
from cassava_lakehouse.config import Env
from cassava_lakehouse.generate import generate_batch
from cassava_lakehouse.io import read
from cassava_lakehouse.jobs import run_pipeline

ALL_TABLES = [
    C.BRONZE_WEIGH_TICKETS,
    C.BRONZE_STARCH_BATCHES,
    C.BRONZE_FACTORIES,
    C.BRONZE_SUPPLIERS,
    C.SILVER_RECEIPTS,
    C.SILVER_RECEIPTS_QUARANTINE,
    C.SILVER_STARCH_BATCHES,
    C.SILVER_FACTORIES,
    C.SILVER_SUPPLIERS,
    C.GOLD_DIM_DATE,
    C.GOLD_DIM_FACTORY,
    C.GOLD_DIM_SUPPLIER,
    C.GOLD_FACT_RECEIPT,
    C.GOLD_FACT_STARCH_QUALITY,
    C.GOLD_MART_PRICE_SPREAD,
]


def _checksum(df):
    return df.select(
        F.count("*").alias("n"), F.sum(F.xxhash64(*df.columns).cast("decimal(38,0)")).alias("h")
    ).first()


@pytest.fixture(scope="module")
def lake(spark, table_format, tmp_path_factory):
    env = Env(schema="e2e", landing_path=str(tmp_path_factory.mktemp("landing")), table_format=table_format)
    spark.sql("CREATE DATABASE IF NOT EXISTS e2e")
    for batch in (1, 2):
        generate_batch(env.landing_path, batch)
        run_pipeline(spark, env, f"batch-{batch}")
    before = {t: _checksum(read(spark, env, t)) for t in ALL_TABLES}
    run_pipeline(spark, env, "rerun")
    after = {t: _checksum(read(spark, env, t)) for t in ALL_TABLES}
    return env, before, after


def t(spark, env, name):
    return read(spark, env, name)


def test_rerun_with_no_new_files_changes_nothing(lake):
    _, before, after = lake
    assert before == after


def test_silver_has_one_row_per_ticket_and_no_bad_rows(spark, lake):
    env = lake[0]
    s = t(spark, env, C.SILVER_RECEIPTS)
    assert s.count() == s.select("ticket_id").distinct().count()
    assert s.filter("dq_status = 'QUARANTINE'").count() == 0


def test_duplicates_are_removed_between_bronze_and_silver(spark, lake):
    env = lake[0]
    bronze = t(spark, env, C.BRONZE_WEIGH_TICKETS).count()
    kept = t(spark, env, C.SILVER_RECEIPTS).count() + t(spark, env, C.SILVER_RECEIPTS_QUARANTINE).count()
    assert bronze > kept  # double-scraped rows and the re-sent file did not create extra rows


def test_quarantine_explains_every_rejected_row(spark, lake):
    env = lake[0]
    q = t(spark, env, C.SILVER_RECEIPTS_QUARANTINE)
    assert q.filter(F.size("dq_errors") == 0).count() == 0
    reasons = {r[0] for r in q.select(F.explode("dq_errors")).distinct().collect()}
    assert {"invalid_type:_raw_gross_kg", "net_weight_not_positive", "unknown_factory"} <= reasons


def test_late_price_corrections_win(spark, lake):
    env = lake[0]
    path = glob.glob(f"{env.landing_path}/weigh_tickets/*_corrections.csv")[0]
    with open(path, encoding="utf-8") as fh:
        corrections = {r["ticket_id"]: float(r["unit_price_vnd_per_kg"]) for r in csv.DictReader(fh)}
    s = t(spark, env, C.SILVER_RECEIPTS).filter(F.col("ticket_id").isin(list(corrections)))
    rows = s.select(
        "ticket_id",
        "unit_price_vnd_per_kg",
        F.date_format("updated_at", "yyyy-MM-dd HH:mm:ss").alias("updated_at"),
    ).collect()
    assert len(rows) == len(corrections) > 0
    for r in rows:
        assert r.unit_price_vnd_per_kg == corrections[r.ticket_id]
        assert r.updated_at == "2026-10-12 09:00:00"  # session time zone, independent of the machine


def test_unknown_supplier_is_kept_flagged_and_mapped_to_unknown_member(spark, lake):
    env = lake[0]
    s = t(spark, env, C.SILVER_RECEIPTS).filter("supplier_code = 'S999'")
    assert s.count() > 0
    assert s.filter(~F.array_contains("dq_warnings", "unknown_supplier")).count() == 0
    fact = t(spark, env, C.GOLD_FACT_RECEIPT).join(s.select("ticket_id"), "ticket_id")
    assert {r.supplier_key for r in fact.select("supplier_key").distinct().collect()} == {-1}


def test_scd2_supplier_history_and_point_in_time_join(spark, lake):
    env = lake[0]
    dim = t(spark, env, C.GOLD_DIM_SUPPLIER).filter("supplier_code = 'S010'").orderBy("valid_from").collect()
    assert [(d.sourcing_region, d.valid_to, d.is_current) for d in dim] == [
        ("North Central", dt.date(2026, 10, 15), False),
        ("Southeast", dt.date(9999, 12, 31), True),
    ]
    old_key, new_key = dim[0].supplier_key, dim[1].supplier_key
    fact = t(spark, env, C.GOLD_FACT_RECEIPT).filter(F.col("supplier_key").isin(old_key, new_key))
    by_period = {
        (r.date_key < 20261016, r.supplier_key) for r in fact.select("date_key", "supplier_key").collect()
    }
    assert by_period == {(True, old_key), (False, new_key)}


def test_fact_reconciles_with_silver(spark, lake):
    env = lake[0]
    s = (
        t(spark, env, C.SILVER_RECEIPTS)
        .agg(F.count("*"), F.sum("payable_weight_kg"), F.sum("amount_vnd"))
        .first()
    )
    f = (
        t(spark, env, C.GOLD_FACT_RECEIPT)
        .agg(F.count("*"), F.sum("payable_weight_kg"), F.sum("amount_vnd"))
        .first()
    )
    assert tuple(s) == tuple(f)


def test_star_schema_keys_are_unique_and_every_fact_key_resolves(spark, lake):
    env = lake[0]
    dims = {
        "factory_key": C.GOLD_DIM_FACTORY,
        "supplier_key": C.GOLD_DIM_SUPPLIER,
        "date_key": C.GOLD_DIM_DATE,
    }
    for key, dim_name in dims.items():
        dim = t(spark, env, dim_name)
        assert dim.count() == dim.select(key).distinct().count(), f"{dim_name}.{key} not unique"
        for fact_name in (C.GOLD_FACT_RECEIPT, C.GOLD_FACT_STARCH_QUALITY):
            fact = t(spark, env, fact_name)
            if key in fact.columns:
                orphans = fact.join(dim, key, "left_anti").count()
                assert orphans == 0, f"{fact_name}.{key} has {orphans} orphans"


def test_price_spread_mart_catches_the_overpaying_factory(spark, lake):
    env = lake[0]
    mart = t(spark, env, C.GOLD_MART_PRICE_SPREAD)
    alerts = mart.filter("is_alert").collect()
    assert alerts and {a.dearest_factory for a in alerts} == {"F07"}
    assert {a.date_key % 100 for a in alerts} <= {5, 10, 15, 20, 25, 30}

    # Recompute one alert by hand from the fact table.
    a = alerts[0]
    fact = (
        t(spark, env, C.GOLD_FACT_RECEIPT)
        .join(t(spark, env, C.GOLD_DIM_SUPPLIER).select("supplier_key", "supplier_code"), "supplier_key")
        .join(t(spark, env, C.GOLD_DIM_FACTORY).select("factory_key", "factory_code"), "factory_key")
        .filter((F.col("date_key") == a.date_key) & (F.col("supplier_code") == a.supplier_code))
    )
    prices = [
        r.p
        for r in fact.groupBy("factory_code")
        .agg(
            (
                F.sum(F.col("price_at_30pct_starch") * F.col("payable_weight_kg"))
                / F.sum("payable_weight_kg")
            ).alias("p")
        )
        .collect()
    ]
    assert round(max(prices)) == a.max_price_vnd_per_kg and round(min(prices)) == a.min_price_vnd_per_kg


def test_off_spec_starch_is_tagged_not_quarantined(spark, lake):
    env = lake[0]
    quality = t(spark, env, C.GOLD_FACT_STARCH_QUALITY)
    assert quality.filter("is_off_spec").count() > 0
    q = t(spark, env, C.SILVER_STARCH_BATCHES_QUARANTINE)
    assert (
        q.filter(F.array_contains("dq_errors", "range:ph")).count() > 0
    )  # pH 15.2 is impossible, not off-spec


def test_dq_log_records_every_silver_run(spark, lake):
    env = lake[0]
    log = t(spark, env, C.DQ_RUN_LOG).filter("rule = '__rows__'")
    runs = {(r.run_id, r.table_name) for r in log.collect()}
    for run in ("batch-1", "batch-2"):
        assert (run, C.SILVER_RECEIPTS) in runs and (run, C.SILVER_STARCH_BATCHES) in runs
