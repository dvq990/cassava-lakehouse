"""Daily cassava pipeline, orchestrated by Airflow (runs on a laptop, free).

    generate_landing ──> check_landing ──> dbt_build ──> price_alert_report
    build_rag_index   (runs in parallel: documents do not depend on the CSV files)

Every task can be re-run: the generator rewrites the same files, dbt rebuilds the same tables, the RAG
index only re-chunks changed documents. That is what makes retries and backfills safe.
"""

from __future__ import annotations

import csv
import os
import time
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG, task

REPO = Path(os.environ.get("CASSAVA_REPO", Path(__file__).resolve().parents[2]))
LANDING = os.environ.get("CASSAVA_LANDING", str(REPO / "data" / "landing"))
DUCKDB = os.environ.get("CASSAVA_DUCKDB", str(REPO / "data" / "cassava.duckdb"))
REPORTS = Path(os.environ.get("CASSAVA_REPORTS", REPO / "data" / "reports"))
DBT_BIN = os.environ.get("DBT_BIN", "dbt")
MAX_FILE_AGE_HOURS = float(os.environ.get("CASSAVA_MAX_FILE_AGE_HOURS", "24"))

ENV = {"CASSAVA_LANDING": LANDING, "CASSAVA_DUCKDB": DUCKDB, "PATH": os.environ.get("PATH", "")}

with DAG(
    dag_id="cassava_daily",
    description="Landing CSV -> dbt (DuckDB) star schema + price alerts; RAG index in parallel",
    schedule="30 6 * * *",  # 06:30 every morning, after the factories' weighbridge export
    start_date=pendulum.datetime(2026, 10, 1, tz="Asia/Ho_Chi_Minh"),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=2)},
    tags=["cassava", "dbt", "duckdb", "rag"],
) as dag:
    # In production this step is the crawler; here it writes the synthetic files.
    generate_landing = BashOperator(
        task_id="generate_landing",
        bash_command=f"python -m cassava_lakehouse.generate --landing '{LANDING}' --batch all",
        env=ENV,
    )

    @task
    def check_landing() -> int:
        """Fail early (and retry) if today's files are missing or stale, instead of building
        reports on yesterday's data."""
        files = list(Path(LANDING, "weigh_tickets").glob("*.csv"))
        if not files:
            raise FileNotFoundError(f"No weighbridge files under {LANDING}")
        age_h = (time.time() - max(f.stat().st_mtime for f in files)) / 3600
        if age_h > MAX_FILE_AGE_HOURS:
            raise RuntimeError(f"Newest weighbridge file is {age_h:.1f} h old (limit {MAX_FILE_AGE_HOURS} h)")
        return len(files)

    dbt_build = BashOperator(
        task_id="dbt_build",
        # build = run models + run tests in dependency order; a failed test stops what depends on it
        bash_command=f"cd '{REPO / 'dbt'}' && {DBT_BIN} build --profiles-dir .",
        env=ENV,
    )

    @task
    def price_alert_report() -> str:
        """Write the price-spread alerts to a CSV the purchasing team can open."""
        import duckdb

        con = duckdb.connect(DUCKDB, read_only=True)
        rows = con.sql(
            "select date_key, supplier_code, dearest_factory, cheapest_factory, spread_pct, tonnes "
            "from mart_supplier_price_spread where is_alert order by date_key, spread_pct desc"
        ).fetchall()
        con.close()
        REPORTS.mkdir(parents=True, exist_ok=True)
        out = REPORTS / "price_alerts.csv"
        with out.open("w", newline="", encoding="utf-8") as fh:
            w = csv.writer(fh)
            w.writerow(
                ["date_key", "supplier_code", "dearest_factory", "cheapest_factory", "spread_pct", "tonnes"]
            )
            w.writerows(rows)
        print(f"{len(rows)} alerts written to {out}")
        return str(out)

    build_rag_index = BashOperator(
        task_id="build_rag_index",
        bash_command="python -m cassava_lakehouse.rag build",
        env=ENV,
    )

    generate_landing >> check_landing() >> dbt_build >> price_alert_report()
