import datetime as dt

import pytest
from pyspark.sql import functions as F

from cassava_lakehouse import config as C
from cassava_lakehouse import silver as S

RECEIPTS = next(s for s in S.SPECS if s.name == "cassava_receipts")


def test_standardize_handles_vietnamese_exports(spark):
    df = spark.createDataFrame(
        [("28,5", "2026-10-01 07:15:00", " F01 "), ("abc", "01/10/2026 07:15", ""), ("", "not a date", None)],
        "starch_content_pct string, weigh_in_at string, factory_code string",
    )
    spec = S.SourceSpec(
        name="t",
        bronze="b",
        silver="s",
        quarantine="q",
        keys=("k",),
        order_col="o",
        columns={"starch_content_pct": "double", "weigh_in_at": "timestamp", "factory_code": "string"},
        rules=lambda: [],
    )
    # Compare wall-clock text in the Spark session time zone: collect() converts timestamps to the
    # machine's local zone, which differs between a laptop (UTC+7) and a CI runner (UTC).
    rows = (
        S.standardize(df, spec)
        .withColumn("weigh_in_local", F.date_format("weigh_in_at", "yyyy-MM-dd HH:mm"))
        .collect()
    )

    assert rows[0].starch_content_pct == 28.5  # comma decimal from Excel
    assert rows[0].factory_code == "F01"  # trimmed
    assert rows[1].starch_content_pct is None  # bad value -> NULL, no ANSI crash
    assert rows[0].weigh_in_local == rows[1].weigh_in_local == "2026-10-01 07:15"  # both formats
    assert rows[1].factory_code is None and rows[2].weigh_in_at is None


def test_missing_and_invalid_are_reported_once(spark):
    df = spark.createDataFrame([("abc",), ("",), ("10",)], "gross_kg string")
    spec = S.SourceSpec(
        name="t",
        bronze="b",
        silver="s",
        quarantine="q",
        keys=("k",),
        order_col="o",
        columns={"gross_kg": "double"},
        rules=lambda: [S.required("gross_kg")],
    )
    typed = S.standardize(df, spec)
    from cassava_lakehouse import quality as Q

    out = [r.dq_errors for r in Q.apply_rules(typed, S.cast_rules(spec) + spec.rules()).collect()]
    assert out == [["invalid_type:_raw_gross_kg"], ["missing:gross_kg"], []]


def test_contract_check_rejects_missing_columns(spark):
    bronze = spark.createDataFrame([("T1",)], "ticket_id string")
    with pytest.raises(S.SchemaContractError, match="gross_kg"):
        S.check_contract(bronze, RECEIPTS)


def test_row_hash_identifies_exact_duplicates(spark):
    df = spark.createDataFrame([("a", "1"), ("a", "1"), ("a", None)], "x string, y string")
    hashed = df.withColumn("h", S.row_hash(["x", "y"]))
    assert hashed.select("h").distinct().count() == 2
    assert hashed.dropDuplicates(["h"]).count() == 2


def test_receipt_enrichment_math(spark, tmp_path):
    from cassava_lakehouse.config import Env
    from cassava_lakehouse.io import overwrite

    env = Env(schema="unit_enrich", landing_path=str(tmp_path), table_format="parquet")
    spark.sql("CREATE DATABASE IF NOT EXISTS unit_enrich")
    overwrite(
        spark.createDataFrame([("F01", "Southeast")], "factory_code string, region string"),
        env,
        C.SILVER_FACTORIES,
    )
    overwrite(spark.createDataFrame([("S001",)], "supplier_code string"), env, C.SILVER_SUPPLIERS)
    df = (
        spark.createDataFrame(
            [("F01", "S001", 20000.0, 8000.0, 5.0, 25.0, 3000.0)],
            "factory_code string, supplier_code string, gross_kg double, tare_kg double, impurity_pct double, "
            "starch_content_pct double, unit_price_vnd_per_kg double",
        )
        .withColumn("weigh_in_at", F.lit(dt.datetime(2026, 10, 1, 7, 0)))
        .withColumn("weigh_out_at", F.lit(dt.datetime(2026, 10, 1, 7, 45)))
    )
    r = S.enrich_receipts(spark, env, df).first()
    assert r.net_weight_kg == 12000
    assert r.payable_weight_kg == 11400  # 5% impurity deducted
    assert r.amount_vnd == 11400 * 3000
    assert r.price_at_30pct_starch == 3600  # 3000 * 30 / 25
    assert r.weigh_minutes == 45 and r.factory_region == "Southeast" and r._supplier_known
