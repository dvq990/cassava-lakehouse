"""Silver: typed, validated, de-duplicated, enriched and tagged data.

Each source is described by a SourceSpec (its data contract). The same engine runs every source:

1. Contract check   - expected columns must exist in Bronze (schema drift stops the job).
2. Incremental read - only Bronze rows newer than what Silver/quarantine already hold.
3. Exact dedup      - same raw row twice (crawler double-scrape, re-sent file) -> kept once.
4. Standardize/cast - trim, comma decimals, two timestamp formats; try_cast so ANSI mode never crashes.
5. Enrich           - derived measures and lookups against reference data.
6. DQ rules         - ERROR -> quarantine, WARN/TAG -> flagged in Silver; counts go to ops_dq_run_log.
7. Business dedup   - one row per key, latest version wins.
8. MERGE            - upsert into Silver (newer version only) and into quarantine (by row hash).
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from . import config as C
from . import quality as Q
from .config import Env
from .io import append, latest_per_key, read, table_exists, upsert

META = ["_source_file", "_source_modified_at", "_ingested_at", "_run_id"]


class SchemaContractError(Exception):
    pass


@dataclass(frozen=True)
class SourceSpec:
    name: str
    bronze: str
    silver: str
    quarantine: str
    keys: tuple[str, ...]
    order_col: str
    columns: dict[str, str]  # raw column -> string | double | int | timestamp | date
    rules: Callable[[], list[Q.Rule]]
    enrich: Callable[[SparkSession, Env, DataFrame], DataFrame] | None = None
    drop_after: tuple[str, ...] = ()


# ---------- standardization -------------------------------------------------------------------------


def _typed(col: str, kind: str):
    if kind == "string":
        c = F.trim(F.col(col))
        return F.when(c == "", F.lit(None)).otherwise(c)
    if kind == "double":
        return F.expr(f"try_cast(regexp_replace(trim(`{col}`), ',', '.') AS DOUBLE)")
    if kind == "int":
        return F.expr(f"try_cast(trim(`{col}`) AS INT)")
    if kind == "timestamp":
        return F.coalesce(
            F.expr(f"try_to_timestamp(trim(`{col}`), 'yyyy-MM-dd HH:mm:ss')"),
            F.expr(f"try_to_timestamp(trim(`{col}`), 'dd/MM/yyyy HH:mm')"),
        )
    if kind == "date":
        return F.to_date(F.expr(f"try_to_timestamp(trim(`{col}`), 'yyyy-MM-dd')"))
    raise ValueError(f"Unsupported type {kind} for {col}")


def standardize(df: DataFrame, spec: SourceSpec) -> DataFrame:
    for col, kind in spec.columns.items():
        df = df.withColumn(f"_raw_{col}", F.col(col)).withColumn(col, _typed(f"_raw_{col}", kind))
    return df


def cast_rules(spec: SourceSpec) -> list[Q.Rule]:
    return [Q.cast_ok(f"_raw_{c}", c) for c, k in spec.columns.items() if k != "string"]


def check_contract(bronze: DataFrame, spec: SourceSpec) -> None:
    missing = set(spec.columns) - set(bronze.columns)
    if missing:
        raise SchemaContractError(f"{spec.bronze} is missing contract columns: {sorted(missing)}")
    extra = set(bronze.columns) - set(spec.columns) - set(META)
    if extra:
        print(f"[silver] {spec.name}: new columns not in contract (ignored): {sorted(extra)}")


def required(col: str) -> Q.Rule:
    """The source sent no value. A value that is present but cannot be cast is reported once, by
    invalid_type, not a second time here."""
    raw = f"_raw_{col}"
    return Q.Rule(
        f"missing:{col}",
        lambda: F.col(raw).isNotNull() & (F.trim(F.col(raw)) != ""),
        Q.ERROR,
        f"{col} is required",
    )


def row_hash(cols: list[str]):
    return F.sha2(F.concat_ws("\u0001", *[F.coalesce(F.col(c), F.lit("\u0000")) for c in cols]), 256)


# ---------- enrichment ------------------------------------------------------------------------------


def _require(spark: SparkSession, env: Env, table: str) -> DataFrame:
    if not table_exists(spark, env, table):
        raise RuntimeError(f"{env.table(table)} must be built first (run reference sources before facts)")
    return read(spark, env, table)


def _factory_lookup(spark: SparkSession, env: Env) -> DataFrame:
    return _require(spark, env, C.SILVER_FACTORIES).select(
        "factory_code", F.col("region").alias("factory_region")
    )


def enrich_receipts(spark: SparkSession, env: Env, df: DataFrame) -> DataFrame:
    suppliers = (
        _require(spark, env, C.SILVER_SUPPLIERS)
        .select("supplier_code")
        .distinct()
        .withColumn("_supplier_known", F.lit(True))
    )
    df = df.join(F.broadcast(_factory_lookup(spark, env)), "factory_code", "left").join(
        F.broadcast(suppliers), "supplier_code", "left"
    )
    net = F.col("gross_kg") - F.col("tare_kg")
    payable = F.round(net * (1 - F.col("impurity_pct") / 100), 1)
    return (
        df.withColumn("net_weight_kg", net)
        .withColumn("payable_weight_kg", payable)
        .withColumn("amount_vnd", F.round(payable * F.col("unit_price_vnd_per_kg"), 0))
        # Roots with more starch cost more; normalising to 30% makes prices comparable across loads.
        .withColumn(
            "price_at_30pct_starch",
            F.round(F.col("unit_price_vnd_per_kg") * 30 / F.col("starch_content_pct"), 0),
        )
        .withColumn("receipt_date", F.to_date("weigh_in_at"))
        .withColumn(
            "weigh_minutes",
            ((F.unix_timestamp("weigh_out_at") - F.unix_timestamp("weigh_in_at")) / 60).cast("int"),
        )
    )


def enrich_starch_batches(spark: SparkSession, env: Env, df: DataFrame) -> DataFrame:
    return df.join(F.broadcast(_factory_lookup(spark, env)), "factory_code", "left")


def enrich_suppliers(spark: SparkSession, env: Env, df: DataFrame) -> DataFrame:
    return df.withColumn(
        "snapshot_date",
        F.to_date(F.regexp_extract("_source_file", r"suppliers_(\d{4}-\d{2}-\d{2})\.csv", 1)),
    )


# ---------- contracts -------------------------------------------------------------------------------


def _receipt_rules() -> list[Q.Rule]:
    cols = [
        "ticket_id",
        "factory_code",
        "supplier_code",
        "weigh_in_at",
        "weigh_out_at",
        "gross_kg",
        "tare_kg",
        "starch_content_pct",
        "unit_price_vnd_per_kg",
        "updated_at",
    ]
    return [required(c) for c in cols] + [
        Q.expr("unknown_factory", "factory_code IS NULL OR factory_region IS NOT NULL"),
        Q.expr("net_weight_not_positive", "net_weight_kg > 0"),
        Q.expr("weigh_out_before_in", "weigh_out_at >= weigh_in_at"),
        Q.between("impurity_pct", 0, 40),
        Q.between("starch_content_pct", 10, 45),
        Q.between("unit_price_vnd_per_kg", 500, 10000),
        Q.expr(
            "unknown_supplier",
            "supplier_code IS NULL OR coalesce(_supplier_known, false)",
            Q.WARN,
            "supplier not yet in master data",
        ),
        Q.expr("long_weighing", "weigh_minutes <= 480", Q.WARN, "truck stayed over 8 hours"),
        Q.expr("low_starch_roots", "starch_content_pct >= 26", Q.TAG),
    ]


def _starch_rules() -> list[Q.Rule]:
    cols = [
        "batch_id",
        "factory_code",
        "production_date",
        "ph",
        "moisture_pct",
        "whiteness_pct",
        "fineness_pct",
    ]
    return [required(c) for c in cols] + [
        Q.expr("unknown_factory", "factory_code IS NULL OR factory_region IS NOT NULL"),
        Q.between("ph", 0, 14),
        Q.between("moisture_pct", 0, 100),
        Q.between("whiteness_pct", 0, 100),
        Q.between("fineness_pct", 0, 100),
        # Product specification: valid measurements, out-of-spec product -> TAG, not quarantine.
        Q.between("ph", 5.0, 7.0, Q.TAG, "off_spec_ph"),
        Q.expr("off_spec_moisture", "moisture_pct <= 13.0", Q.TAG),
        Q.expr("off_spec_whiteness", "whiteness_pct >= 90", Q.TAG),
        Q.expr("off_spec_fineness", "fineness_pct >= 95", Q.TAG),
    ]


SPECS: list[SourceSpec] = [
    SourceSpec(
        name="factories",
        bronze=C.BRONZE_FACTORIES,
        silver=C.SILVER_FACTORIES,
        quarantine=C.SILVER_FACTORIES_QUARANTINE,
        keys=("factory_code",),
        order_col="_ingested_at",
        columns={
            "factory_code": "string",
            "factory_name": "string",
            "province": "string",
            "region": "string",
            "capacity_tonnes_per_day": "int",
        },
        rules=lambda: [
            required("factory_code"),
            required("region"),
            Q.expr("capacity_not_positive", "capacity_tonnes_per_day > 0"),
        ],
    ),
    SourceSpec(
        name="suppliers",
        bronze=C.BRONZE_SUPPLIERS,
        silver=C.SILVER_SUPPLIERS,
        quarantine=C.SILVER_SUPPLIERS_QUARANTINE,
        keys=("supplier_code", "snapshot_date"),
        order_col="_ingested_at",
        columns={
            "supplier_code": "string",
            "supplier_name": "string",
            "sourcing_region": "string",
            "tier": "string",
        },
        rules=lambda: [
            required("supplier_code"),
            Q.not_null("snapshot_date"),
            Q.expr("invalid_tier", "tier IN ('A', 'B', 'C')"),
        ],
        enrich=enrich_suppliers,
    ),
    SourceSpec(
        name="cassava_receipts",
        bronze=C.BRONZE_WEIGH_TICKETS,
        silver=C.SILVER_RECEIPTS,
        quarantine=C.SILVER_RECEIPTS_QUARANTINE,
        keys=("ticket_id",),
        order_col="updated_at",
        columns={
            "ticket_id": "string",
            "factory_code": "string",
            "supplier_code": "string",
            "truck_plate": "string",
            "weigh_in_at": "timestamp",
            "weigh_out_at": "timestamp",
            "gross_kg": "double",
            "tare_kg": "double",
            "impurity_pct": "double",
            "starch_content_pct": "double",
            "unit_price_vnd_per_kg": "double",
            "updated_at": "timestamp",
        },
        rules=_receipt_rules,
        enrich=enrich_receipts,
        drop_after=("_supplier_known",),
    ),
    SourceSpec(
        name="starch_batches",
        bronze=C.BRONZE_STARCH_BATCHES,
        silver=C.SILVER_STARCH_BATCHES,
        quarantine=C.SILVER_STARCH_BATCHES_QUARANTINE,
        keys=("batch_id",),
        order_col="_ingested_at",
        columns={
            "batch_id": "string",
            "factory_code": "string",
            "production_date": "date",
            "ph": "double",
            "moisture_pct": "double",
            "whiteness_pct": "double",
            "fineness_pct": "double",
        },
        rules=_starch_rules,
        enrich=enrich_starch_batches,
    ),
]


# ---------- engine ----------------------------------------------------------------------------------


def _watermark(spark: SparkSession, env: Env, spec: SourceSpec):
    seen = [
        read(spark, env, t).select("_ingested_at")
        for t in (spec.silver, spec.quarantine)
        if table_exists(spark, env, t)
    ]
    if not seen:
        return None
    df = seen[0] if len(seen) == 1 else seen[0].unionByName(seen[1])
    return df.agg(F.max("_ingested_at")).first()[0]


def process(spark: SparkSession, env: Env, spec: SourceSpec, run_id: str) -> dict[str, int]:
    if not table_exists(spark, env, spec.bronze):
        print(f"[silver] {spec.name}: no bronze table yet")
        return {"read": 0, "valid": 0, "quarantined": 0}
    bronze = read(spark, env, spec.bronze)
    check_contract(bronze, spec)

    wm = _watermark(spark, env, spec)
    if wm is not None:
        bronze = bronze.filter(F.col("_ingested_at") > F.lit(wm))

    df = bronze.select(*spec.columns, *META)
    df = df.withColumn("_row_hash", row_hash(list(spec.columns))).dropDuplicates(["_row_hash"])
    df = standardize(df, spec)
    if spec.enrich:
        df = spec.enrich(spark, env, df)
    checked = Q.apply_rules(df, cast_rules(spec) + spec.rules()).drop(*spec.drop_after)

    n_read = checked.count()
    if n_read == 0:
        print(f"[silver] {spec.name}: nothing new since {wm}")
        return {"read": 0, "valid": 0, "quarantined": 0}
    append(Q.summarize(checked, spec.silver, run_id), env, C.DQ_RUN_LOG)

    valid, bad = Q.split(checked)
    raw_cols = [f"_raw_{c}" for c in spec.columns]
    valid = latest_per_key(valid, spec.keys, [spec.order_col, "_ingested_at"]).drop(*raw_cols, "dq_errors")
    n_bad = bad.count()
    upsert(valid, env, spec.silver, spec.keys, spec.order_col)
    upsert(bad, env, spec.quarantine, ["_row_hash"], "_ingested_at")
    print(f"[silver] {spec.name}: read {n_read}, quarantined {n_bad}")
    return {"read": n_read, "valid": n_read - n_bad, "quarantined": n_bad}


def run(spark: SparkSession, env: Env, run_id: str) -> dict[str, dict[str, int]]:
    # Reference data first: fact enrichment looks up factories and suppliers.
    return {spec.name: process(spark, env, spec, run_id) for spec in SPECS}
