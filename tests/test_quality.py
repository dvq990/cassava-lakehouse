from cassava_lakehouse import quality as Q


def test_severity_routing_and_status(spark):
    df = spark.createDataFrame(
        [("a", 5.0, 30.0), ("b", -1.0, 30.0), ("c", 5.0, 22.0), ("d", None, 30.0)],
        "id string, net double, starch double",
    )
    rules = [
        Q.expr("net_not_positive", "net > 0"),
        Q.expr("low_starch", "starch >= 26", Q.TAG),
        Q.expr("tiny_load", "net >= 1", Q.WARN),
    ]
    out = {r.id: r for r in Q.apply_rules(df, rules).collect()}

    assert out["a"].dq_status == "PASS" and out["a"].dq_errors == []
    assert out["b"].dq_status == "QUARANTINE" and out["b"].dq_errors == ["net_not_positive"]
    # A business tag does not downgrade the row: it stays PASS.
    assert out["c"].dq_status == "PASS" and out["c"].dq_tags == ["low_starch"]
    # NULL is not a failure of a range/expression rule; not_null rules own that case.
    assert out["d"].dq_status == "PASS"


def test_cast_ok_flags_bad_values_but_not_blanks(spark):
    df = spark.createDataFrame([("abc", None), ("", None), ("12", 12.0)], "raw string, typed double")
    out = Q.apply_rules(df, [Q.cast_ok("raw", "typed")]).select("raw", "dq_errors").collect()
    errors = {r.raw: r.dq_errors for r in out}
    assert errors == {"abc": ["invalid_type:raw"], "": [], "12": []}


def test_split_and_summary(spark):
    df = spark.createDataFrame([(1,), (-1,), (-2,)], "x int")
    checked = Q.apply_rules(df, [Q.expr("negative", "x > 0")])
    valid, bad = Q.split(checked)
    assert (valid.count(), bad.count()) == (1, 2)

    summary = {r.rule: r.failed_rows for r in Q.summarize(checked, "t", "run1").collect()}
    assert summary == {"negative": 2, "__rows__": 3}
