import datetime as dt

from cassava_lakehouse.gold import apply_scd2_snapshot

SCHEMA = "supplier_code string, supplier_name string, sourcing_region string, tier string, snapshot_date date"
D1, D2 = dt.date(2026, 10, 1), dt.date(2026, 10, 16)


def _snap(spark, rows, d):
    return spark.createDataFrame([(*r, d) for r in rows], SCHEMA)


def _versions(df):
    return sorted((r.supplier_code, r.tier, r.valid_from, r.valid_to, r.is_current) for r in df.collect())


def test_first_load_backfills_history(spark):
    dim = apply_scd2_snapshot(None, _snap(spark, [("S1", "n1", "R1", "A")], D1), D1)
    assert _versions(dim) == [("S1", "A", dt.date(1900, 1, 1), dt.date(9999, 12, 31), True)]


def test_change_closes_old_version_and_opens_new(spark):
    v1 = apply_scd2_snapshot(None, _snap(spark, [("S1", "n1", "R1", "A"), ("S2", "n2", "R1", "B")], D1), D1)
    v2 = apply_scd2_snapshot(
        v1, _snap(spark, [("S1", "n1", "R1", "C"), ("S2", "n2", "R1", "B"), ("S3", "n3", "R2", "A")], D2), D2
    )
    assert _versions(v2) == [
        ("S1", "A", dt.date(1900, 1, 1), dt.date(2026, 10, 15), False),
        ("S1", "C", D2, dt.date(9999, 12, 31), True),
        ("S2", "B", dt.date(1900, 1, 1), dt.date(9999, 12, 31), True),
        ("S3", "A", D2, dt.date(9999, 12, 31), True),
    ]


def test_reapplying_a_snapshot_is_a_no_op(spark):
    snap2 = [("S1", "n1", "R1", "C")]
    v1 = apply_scd2_snapshot(None, _snap(spark, [("S1", "n1", "R1", "A")], D1), D1)
    v2 = apply_scd2_snapshot(v1, _snap(spark, snap2, D2), D2)
    v3 = apply_scd2_snapshot(v2, _snap(spark, snap2, D2), D2)
    assert _versions(v3) == _versions(v2)


def test_supplier_missing_from_snapshot_is_kept(spark):
    v1 = apply_scd2_snapshot(None, _snap(spark, [("S1", "n1", "R1", "A"), ("S2", "n2", "R1", "B")], D1), D1)
    v2 = apply_scd2_snapshot(v1, _snap(spark, [("S1", "n1", "R1", "A")], D2), D2)
    assert _versions(v2) == _versions(v1)
