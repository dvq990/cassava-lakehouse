"""A small declarative data-quality engine.

Each Rule returns a boolean Column (True = pass). Severity decides what happens to a failing row:

* ERROR -> row goes to the quarantine table with the list of failed rules (bad data).
* WARN  -> row stays in Silver, flagged in `dq_warnings` (suspicious data worth a look).
* TAG   -> row stays, labelled in `dq_tags` (valid data that is a business exception, e.g. off-spec
           starch). Keeping tags apart from warnings stops "the data is wrong" being confused with
           "the product is out of specification".

A rule whose expression evaluates to NULL counts as passed: null-handling belongs to explicit
`not_null` rules, so each failure has exactly one reason.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import dataclass

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

ERROR, WARN, TAG = "ERROR", "WARN", "TAG"


@dataclass(frozen=True)
class Rule:
    name: str
    check: Callable[[], Column]
    severity: str = ERROR
    description: str = ""


def not_null(col: str, severity: str = ERROR) -> Rule:
    return Rule(f"not_null:{col}", lambda: F.col(col).isNotNull(), severity, f"{col} is required")


def between(col: str, lo: float, hi: float, severity: str = ERROR, name: str | None = None) -> Rule:
    return Rule(
        name or f"range:{col}",
        lambda: F.col(col).between(lo, hi),
        severity,
        f"{col} must be within [{lo}, {hi}]",
    )


def expr(name: str, sql: str, severity: str = ERROR, description: str = "") -> Rule:
    return Rule(name, lambda: F.expr(sql), severity, description or sql)


def cast_ok(raw_col: str, typed_col: str) -> Rule:
    """Schema validation at value level: a non-empty raw value that failed to cast is an error."""
    return Rule(
        f"invalid_type:{raw_col}",
        lambda: F.col(raw_col).isNull() | (F.trim(F.col(raw_col)) == "") | F.col(typed_col).isNotNull(),
        ERROR,
        f"{raw_col} could not be cast",
    )


def _failed(rules: Sequence[Rule]) -> Column:
    if not rules:
        return F.array().cast("array<string>")
    flags = [F.when(~F.coalesce(r.check(), F.lit(True)), F.lit(r.name)) for r in rules]
    return F.filter(F.array(*flags), lambda x: x.isNotNull())


def apply_rules(df: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    by = {s: [r for r in rules if r.severity == s] for s in (ERROR, WARN, TAG)}
    unknown = {r.severity for r in rules} - set(by)
    if unknown:
        raise ValueError(f"Unknown severity: {unknown}")
    return (
        df.withColumn("dq_errors", _failed(by[ERROR]))
        .withColumn("dq_warnings", _failed(by[WARN]))
        .withColumn("dq_tags", _failed(by[TAG]))
        .withColumn(
            "dq_status",
            F.when(F.size("dq_errors") > 0, F.lit("QUARANTINE"))
            .when(F.size("dq_warnings") > 0, F.lit("WARN"))
            .otherwise(F.lit("PASS")),
        )
    )


def split(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(valid rows, quarantined rows)."""
    return df.filter("dq_status != 'QUARANTINE'"), df.filter("dq_status = 'QUARANTINE'")


def summarize(checked: DataFrame, table: str, run_id: str) -> DataFrame:
    """One row per (rule, severity) with the failing count, plus a __rows__ total. Appended to the DQ log."""
    spark = checked.sparkSession
    total = checked.count()
    exploded = checked.select(
        F.explode(
            F.concat(
                F.transform("dq_errors", lambda r: F.struct(r.alias("rule"), F.lit(ERROR).alias("severity"))),
                F.transform(
                    "dq_warnings", lambda r: F.struct(r.alias("rule"), F.lit(WARN).alias("severity"))
                ),
                F.transform("dq_tags", lambda r: F.struct(r.alias("rule"), F.lit(TAG).alias("severity"))),
            )
        ).alias("f")
    ).select("f.rule", "f.severity")
    counts = exploded.groupBy("rule", "severity").agg(F.count("*").alias("failed_rows"))
    total_row = spark.createDataFrame(
        [("__rows__", "INFO", total)], "rule string, severity string, failed_rows long"
    )
    return (
        counts.unionByName(total_row)
        .withColumn("table_name", F.lit(table))
        .withColumn("run_id", F.lit(run_id))
        .withColumn("total_rows", F.lit(total).cast("long"))
        .withColumn("logged_at", F.current_timestamp())
        .select("run_id", "table_name", "rule", "severity", "failed_rows", "total_rows", "logged_at")
    )
