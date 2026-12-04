"""Gold: star schema + a purchase-price control mart.

    dim_date --+                        +-- dim_factory (SCD1)
               |                        |
       fact_cassava_receipt  (grain: one weighbridge ticket)
       fact_starch_batch_quality (grain: one production batch)
               |
          dim_supplier (SCD2: tier and sourcing region are tracked over time)

Surrogate keys are deterministic hashes (xxhash64), so rebuilding a table gives the same keys and
facts never need a key-lookup table. Every dimension has an "unknown" member (key -1) so facts with a
missing or late-arriving dimension still load and still add up.
"""

from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config as C
from .config import Env
from .io import overwrite, read, table_exists

UNKNOWN_KEY = -1
OPEN_END = date(9999, 12, 31)
HISTORY_START = date(1900, 1, 1)
SUPPLIER_TRACKED = ["supplier_name", "sourcing_region", "tier"]


# ---------- dimensions ------------------------------------------------------------------------------


def build_dim_factory(spark: SparkSession, env: Env) -> DataFrame:
    f = read(spark, env, C.SILVER_FACTORIES)
    dim = f.select(
        F.xxhash64("factory_code").alias("factory_key"),
        "factory_code",
        "factory_name",
        "province",
        "region",
        "capacity_tonnes_per_day",
    )
    unknown = spark.createDataFrame(
        [(UNKNOWN_KEY, "UNKNOWN", "Unknown factory", None, None, None)], dim.schema
    )
    return dim.unionByName(unknown)


def _scd2_row(df: DataFrame, valid_from) -> DataFrame:
    return df.select(
        "supplier_code",
        *SUPPLIER_TRACKED,
        F.lit(valid_from).cast("date").alias("valid_from"),
        F.lit(OPEN_END).cast("date").alias("valid_to"),
        F.lit(True).alias("is_current"),
        F.col("snapshot_date").alias("source_snapshot_date"),
    )


def _attr_hash(prefix: str = ""):
    return F.sha2(
        F.concat_ws("||", *[F.coalesce(F.col(f"{prefix}{c}"), F.lit("")) for c in SUPPLIER_TRACKED]), 256
    )


def apply_scd2_snapshot(dim: DataFrame | None, snapshot: DataFrame, snapshot_date: date) -> DataFrame:
    """Apply one supplier master snapshot to an SCD2 dimension (without surrogate keys).

    - first load: every supplier opens with valid_from = 1900-01-01 (covers older facts)
    - attributes changed: close the current version the day before, open a new one
    - new supplier: open a version from snapshot_date
    - unchanged, or absent from the snapshot: keep as is (absence is not treated as deletion)
    Applying the same snapshot twice changes nothing.
    """
    if dim is None:
        return _scd2_row(snapshot, HISTORY_START)

    history = dim.filter(~F.col("is_current"))
    current = dim.filter(F.col("is_current")).withColumn("_h", _attr_hash())
    snap = snapshot.withColumn("_h", _attr_hash())

    j = current.alias("c").join(snap.alias("s"), "supplier_code", "full_outer")
    changed = F.col("c._h").isNotNull() & F.col("s._h").isNotNull() & (F.col("c._h") != F.col("s._h"))
    is_new = F.col("c._h").isNull()

    cur_cols = [F.col(f"c.{c}").alias(c) for c in current.columns if c not in ("supplier_code", "_h")]
    keep = j.filter(~changed & ~is_new).select("supplier_code", *cur_cols)
    closed = (
        j.filter(changed)
        .select("supplier_code", *cur_cols)
        .withColumn("valid_to", F.lit(snapshot_date - timedelta(days=1)).cast("date"))
        .withColumn("is_current", F.lit(False))
    )
    s_cols = [F.col(f"s.{c}").alias(c) for c in (*SUPPLIER_TRACKED, "snapshot_date")]
    opened = _scd2_row(j.filter(changed | is_new).select("supplier_code", *s_cols), snapshot_date)
    return history.unionByName(keep).unionByName(closed).unionByName(opened)


def build_dim_supplier(spark: SparkSession, env: Env) -> DataFrame:
    snaps = read(spark, env, C.SILVER_SUPPLIERS)
    dim = None
    last_applied = None
    if table_exists(spark, env, C.GOLD_DIM_SUPPLIER):
        existing = read(spark, env, C.GOLD_DIM_SUPPLIER).filter(F.col("supplier_key") != UNKNOWN_KEY)
        dim = existing.drop("supplier_key")
        last_applied = existing.agg(F.max("source_snapshot_date")).first()[0]

    dates = [r[0] for r in snaps.select("snapshot_date").distinct().orderBy("snapshot_date").collect()]
    for d in dates:
        if last_applied is not None and d <= last_applied:
            continue
        dim = apply_scd2_snapshot(dim, snaps.filter(F.col("snapshot_date") == F.lit(d)), d)

    keyed = dim.withColumn("supplier_key", F.xxhash64("supplier_code", "valid_from"))
    unknown = spark.createDataFrame(
        [(UNKNOWN_KEY, "UNKNOWN", "Unknown supplier", None, None, HISTORY_START, OPEN_END, True, None)],
        "supplier_key long, supplier_code string, supplier_name string, sourcing_region string, tier string, "
        "valid_from date, valid_to date, is_current boolean, source_snapshot_date date",
    )
    return keyed.select(*unknown.columns).unionByName(unknown)


def build_dim_date(spark: SparkSession, env: Env) -> DataFrame:
    r = read(spark, env, C.SILVER_RECEIPTS).select(F.col("receipt_date").alias("d"))
    b = read(spark, env, C.SILVER_STARCH_BATCHES).select(F.col("production_date").alias("d"))
    bounds = r.unionByName(b).agg(F.min("d").alias("lo"), F.max("d").alias("hi"))
    days = bounds.select(F.explode(F.sequence("lo", "hi", F.expr("INTERVAL 1 DAY"))).alias("date"))
    m, y = F.month("date"), F.year("date")
    return days.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        y.alias("year"),
        F.quarter("date").alias("quarter"),
        m.alias("month"),
        F.weekofyear("date").alias("iso_week"),
        F.date_format("date", "E").alias("day_name"),
        F.dayofweek("date").isin(1, 7).alias("is_weekend"),
        # Cassava crop year runs September to August.
        F.when(m >= 9, F.concat(y.cast("string"), F.lit("/"), (y + 1).cast("string")))
        .otherwise(F.concat((y - 1).cast("string"), F.lit("/"), y.cast("string")))
        .alias("crop_year"),
    )


# ---------- facts -----------------------------------------------------------------------------------


def _date_key(col: str):
    return F.date_format(col, "yyyyMMdd").cast("int")


def build_fact_receipt(
    spark: SparkSession, env: Env, dim_factory: DataFrame, dim_supplier: DataFrame
) -> DataFrame:
    r = read(spark, env, C.SILVER_RECEIPTS).alias("r")
    f = dim_factory.select("factory_key", "factory_code").alias("f")
    s = dim_supplier.select("supplier_key", "supplier_code", "valid_from", "valid_to").alias("s")
    joined = r.join(F.broadcast(f), F.col("r.factory_code") == F.col("f.factory_code"), "left").join(
        F.broadcast(s),
        (F.col("r.supplier_code") == F.col("s.supplier_code"))
        & F.col("r.receipt_date").between(F.col("s.valid_from"), F.col("s.valid_to")),
        "left",
    )
    return joined.select(
        "r.ticket_id",
        _date_key("r.receipt_date").alias("date_key"),
        F.coalesce("f.factory_key", F.lit(UNKNOWN_KEY)).alias("factory_key"),
        F.coalesce("s.supplier_key", F.lit(UNKNOWN_KEY)).alias("supplier_key"),
        "r.truck_plate",
        "r.weigh_in_at",
        "r.weigh_out_at",
        "r.weigh_minutes",
        "r.net_weight_kg",
        "r.payable_weight_kg",
        "r.impurity_pct",
        "r.starch_content_pct",
        "r.unit_price_vnd_per_kg",
        "r.price_at_30pct_starch",
        "r.amount_vnd",
        "r.dq_status",
        "r.dq_warnings",
        "r.dq_tags",
    )


def build_fact_starch_quality(spark: SparkSession, env: Env, dim_factory: DataFrame) -> DataFrame:
    b = read(spark, env, C.SILVER_STARCH_BATCHES).alias("b")
    f = dim_factory.select("factory_key", "factory_code").alias("f")
    return b.join(F.broadcast(f), F.col("b.factory_code") == F.col("f.factory_code"), "left").select(
        "b.batch_id",
        _date_key("b.production_date").alias("date_key"),
        F.coalesce("f.factory_key", F.lit(UNKNOWN_KEY)).alias("factory_key"),
        "b.ph",
        "b.moisture_pct",
        "b.whiteness_pct",
        "b.fineness_pct",
        (F.size("b.dq_tags") > 0).alias("is_off_spec"),
        F.col("b.dq_tags").alias("off_spec_reasons"),
    )


# ---------- mart ------------------------------------------------------------------------------------


def build_price_spread_mart(
    fact: DataFrame, dim_factory: DataFrame, dim_supplier: DataFrame, threshold_pct: float
) -> DataFrame:
    """Same supplier, same day, two or more factories: how far apart were the prices we paid?

    Prices are compared at 30% starch content and weighted by payable weight, so a load with richer
    roots is not mistaken for overpaying.
    """
    per_factory = (
        fact.filter(F.col("supplier_key") != UNKNOWN_KEY)
        .join(dim_supplier.select("supplier_key", "supplier_code"), "supplier_key")
        .join(dim_factory.select("factory_key", "factory_code"), "factory_key")
        .groupBy("date_key", "supplier_code", "factory_code")
        .agg(
            (
                F.sum(F.col("price_at_30pct_starch") * F.col("payable_weight_kg"))
                / F.sum("payable_weight_kg")
            ).alias("p"),
            F.sum("payable_weight_kg").alias("kg"),
        )
    )
    return (
        per_factory.groupBy("date_key", "supplier_code")
        .agg(
            F.countDistinct("factory_code").alias("n_factories"),
            F.round(F.min("p"), 0).alias("min_price_vnd_per_kg"),
            F.round(F.max("p"), 0).alias("max_price_vnd_per_kg"),
            F.min_by("factory_code", "p").alias("cheapest_factory"),
            F.max_by("factory_code", "p").alias("dearest_factory"),
            F.round(F.sum("kg") / 1000, 1).alias("tonnes"),
        )
        .filter("n_factories >= 2")
        .withColumn(
            "spread_pct",
            F.round(
                (F.col("max_price_vnd_per_kg") - F.col("min_price_vnd_per_kg"))
                / F.col("min_price_vnd_per_kg")
                * 100,
                2,
            ),
        )
        .withColumn("is_alert", F.col("spread_pct") > F.lit(threshold_pct))
    )


def run(spark: SparkSession, env: Env, run_id: str) -> dict[str, int]:
    dim_factory = build_dim_factory(spark, env)
    overwrite(dim_factory, env, C.GOLD_DIM_FACTORY)
    overwrite(build_dim_supplier(spark, env), env, C.GOLD_DIM_SUPPLIER)
    overwrite(build_dim_date(spark, env), env, C.GOLD_DIM_DATE)

    dim_factory = read(spark, env, C.GOLD_DIM_FACTORY)
    dim_supplier = read(spark, env, C.GOLD_DIM_SUPPLIER)
    overwrite(build_fact_receipt(spark, env, dim_factory, dim_supplier), env, C.GOLD_FACT_RECEIPT)
    overwrite(build_fact_starch_quality(spark, env, dim_factory), env, C.GOLD_FACT_STARCH_QUALITY)

    fact = read(spark, env, C.GOLD_FACT_RECEIPT)
    mart = build_price_spread_mart(fact, dim_factory, dim_supplier, env.price_spread_alert_pct)
    overwrite(mart, env, C.GOLD_MART_PRICE_SPREAD)

    counts = {
        t: read(spark, env, t).count()
        for t in (
            C.GOLD_DIM_FACTORY,
            C.GOLD_DIM_SUPPLIER,
            C.GOLD_DIM_DATE,
            C.GOLD_FACT_RECEIPT,
            C.GOLD_FACT_STARCH_QUALITY,
            C.GOLD_MART_PRICE_SPREAD,
        )
    }
    for t, n in counts.items():
        print(f"[gold] {t}: {n} rows")
    return counts
