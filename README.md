# Cassava Starch Lakehouse on Databricks

A medallion lakehouse (Bronze → Silver → Gold) for a cassava-starch manufacturer with 12 factories,
built with **PySpark + Delta Lake**, packaged and deployed with **Databricks Asset Bundles**, tested and
shipped through **GitHub Actions**.

It answers two questions operations managers actually ask:

1. **Are we paying the same supplier different prices at different factories on the same day?**
   Factories buy fresh roots from overlapping regions, and one supplier can deliver to several
   factories in a day. The Gold mart compares prices at a common 30% starch content, weighted by
   payable weight, and raises an alert when the spread exceeds a threshold (5% by default).
2. **Which starch batches are out of specification, and where?** pH, moisture, whiteness and
   fineness per production batch, tagged against the product spec.

> The data is synthetic (`src/cassava_lakehouse/generate.py`), shaped like the CSV exports the
> factory crawlers produce, including their defects. No company data is used.

## Architecture

```mermaid
flowchart LR
    subgraph Landing["UC Volume: landing/"]
        A1[weigh_tickets_*.csv]
        A2[starch_batches_*.csv]
        A3[reference/factories.csv]
        A4[reference/suppliers_DATE.csv]
    end
    subgraph Bronze["Bronze (raw, strings)"]
        B[4 tables<br/>+ _source_file, _ingested_at, _run_id]
    end
    subgraph Silver["Silver (typed, validated)"]
        S1[receipts / starch batches /<br/>factories / supplier snapshots]
        Q[(quarantine tables)]
        L[(ops_dq_run_log)]
    end
    subgraph Gold["Gold (star schema)"]
        D[dim_date · dim_factory · dim_supplier SCD2]
        F[fact_cassava_receipt<br/>fact_starch_batch_quality]
        M[mart_supplier_price_spread]
    end
    Landing -->|append new files only| Bronze
    Bronze -->|incremental, MERGE| S1
    Bronze --> Q
    S1 --> L
    S1 -->|rebuild| D
    S1 --> F
    D --> F --> M
```

The Databricks job runs four serverless tasks in sequence: `generate_sample_data → bronze → silver → gold`.

| Layer | What happens | Idempotency |
| --- | --- | --- |
| Bronze | CSV landed as strings with file path, file modification time, ingestion time and run id | Files already ingested (same path + mtime) are skipped |
| Silver | Contract check, exact dedup, standardize and `try_cast`, enrichment, DQ rules, latest version per key | Watermark on `_ingested_at`; `MERGE` only when the incoming row is newer |
| Gold | SCD2 supplier dimension, SCD1 factory dimension, date dimension, two facts, one mart | Full rebuild with deterministic `xxhash64` surrogate keys |

## Data quality

Rules are declared per source in `silver.py` (`SourceSpec`) and run by `quality.py`.

| Severity | Effect | Examples |
| --- | --- | --- |
| `ERROR` | Row goes to the quarantine table with every failed rule listed | `invalid_type:gross_kg` ("abc", "12.5t"), `missing:supplier_code`, `net_weight_not_positive` (tare > gross), `unknown_factory`, `range:ph` (pH 15.2) |
| `WARN` | Row stays in Silver, listed in `dq_warnings` | `unknown_supplier` (not yet in master data), `long_weighing` (> 8 h on site) |
| `TAG` | Row stays, labelled in `dq_tags` | `off_spec_moisture`, `off_spec_ph`, `low_starch_roots` |

`TAG` exists so that "the data is wrong" is never confused with "the product is out of spec": an
off-spec batch is valid data the quality team needs to see, not something to quarantine.

Standardization covers what real exports contain: comma decimals from Excel (`28,5`), two timestamp
formats from different weighbridges, blank strings, double-scraped rows, a re-sent file and late price
corrections. Casting uses `try_cast` / `try_to_timestamp`, so the pipeline behaves the same with ANSI
mode on (the serverless default). Counts per rule and run are appended to `ops_dq_run_log`.

## Star schema

```mermaid
erDiagram
    dim_date ||--o{ fact_cassava_receipt : date_key
    dim_factory ||--o{ fact_cassava_receipt : factory_key
    dim_supplier ||--o{ fact_cassava_receipt : supplier_key
    dim_date ||--o{ fact_starch_batch_quality : date_key
    dim_factory ||--o{ fact_starch_batch_quality : factory_key
    fact_cassava_receipt {
        string ticket_id "grain: one weighbridge ticket"
        double payable_weight_kg
        double price_at_30pct_starch
        double amount_vnd
    }
    dim_supplier {
        long supplier_key "xxhash64(code, valid_from)"
        string tier "SCD2 tracked"
        string sourcing_region "SCD2 tracked"
        date valid_from
        date valid_to
    }
```

- Facts join `dim_supplier` **point-in-time** (`receipt_date BETWEEN valid_from AND valid_to`), so a
  receipt keeps the supplier tier and region that applied on that day.
- Each dimension has an unknown member (key `-1`), so a receipt from a supplier missing in master data
  still loads and totals still reconcile.

## Run it locally

Requires Python 3.10+ and Java 17.

```bash
pip install -e ".[dev]"
pytest              # Spark tests (about 70 s) + RAG tests; Airflow tests skip unless Airflow is installed
cassava-local       # generate both batches, run the pipeline twice, print table counts
```

Local runs use the parquet format so no Delta jars are downloaded; the `delta-integration` CI job runs
the same tests against real Delta tables (`TABLE_FORMAT=delta`, needs `pip install delta-spark==3.2.1`).

## Free local stack: dbt + DuckDB, Airflow, data for AI

The same pipeline also runs on a laptop with free tools and no server: dbt builds the star schema in a
single DuckDB file, Airflow schedules it, and a small RAG pipeline turns internal documents into
searchable chunks. Everything below was run end to end before it was committed.

```bash
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -e ".[local]"

# 1. Data: synthetic crawler exports (no Spark needed)
python -m cassava_lakehouse.generate --landing data/landing

# 2. dbt on DuckDB: 13 models + 22 tests (unique, relationships, SCD2 overlap, reconciliation, ...)
cd dbt
export CASSAVA_LANDING=../data/landing CASSAVA_DUCKDB=../data/cassava.duckdb   # PowerShell: $env:CASSAVA_LANDING="../data/landing"
dbt build --profiles-dir .
dbt docs generate --profiles-dir . && dbt docs serve --profiles-dir .          # lineage graph in the browser
cd ..

# 3. Data for AI: build the index, ask, evaluate retrieval
python -m cassava_lakehouse.rag build
python -m cassava_lakehouse.rag ask "Độ ẩm tối đa của tinh bột là bao nhiêu?"
python -m cassava_lakehouse.rag eval
```

| Layer | Local tool | What it shows |
| --- | --- | --- |
| `dbt/models/staging` | dbt views on `read_csv` | typing with `try_cast`, two timestamp formats, exact-duplicate removal |
| `dbt/models/intermediate` | dbt views | the same ERROR / WARN / TAG rules as the Spark pipeline, as SQL lists |
| `dbt/models/marts` | dbt tables | SCD2 supplier dimension from snapshot history, facts, price-spread mart |
| `dbt/tests` | dbt tests | reconciliation, no overlapping SCD2 versions, late corrections win, warn-level quarantine share |
| `airflow/dags/cassava_daily.py` | Airflow 3 | generate → check freshness → `dbt build` → alert report; RAG index in parallel; retries |
| `src/cassava_lakehouse/rag.py` | pure Python BM25 | normalize, chunk by section, metadata, incremental rebuild, hit@k / MRR evaluation |

The dbt models give the same results as the Spark pipeline on the same files (4,018 receipts, 66
supplier versions, 41 price alerts).

**Airflow** (Linux, macOS, or WSL2 on Windows):

```bash
pip install -e ".[local,airflow]"
export AIRFLOW_HOME=$PWD/airflow_home AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER=$PWD/airflow/dags
airflow db migrate
airflow dags test cassava_daily          # one full run in the terminal
airflow standalone                       # UI at http://localhost:8080 (password printed in the terminal)
```

**RAG retrieval quality.** Keyword search finds the right section for 16 of 18 questions; the two
misses use everyday words ("ướt", "đếm lại hàng") that the documents do not contain. A business
glossary (`rag/glossary.json`) maps them to the documents' terms and brings it to 18 of 18. The
glossary was written against this question set, so expect lower numbers on new questions; that is
the point of keeping an evaluation set. To generate full answers, install [Ollama](https://ollama.com)
(free, local), pull a small model and add `--ollama <model>` to `ask` (this path was not run in CI).

## Deploy to Databricks (Free Edition works)

```bash
# 1. Databricks CLI: https://docs.databricks.com/dev-tools/cli/install
databricks auth login --host https://<your-workspace>.cloud.databricks.com
# 2. Put the same host in databricks.yml (targets.dev.workspace.host), then:
pip install build
databricks bundle validate -t dev
databricks bundle deploy -t dev
databricks bundle run -t dev cassava_medallion --params generate_batch=1
databricks bundle run -t dev cassava_medallion --params generate_batch=2
```

Then, in a SQL editor:

```sql
-- Alerts: same supplier, same day, price spread above 5%
SELECT * FROM workspace.cassava_dev.gold_mart_supplier_price_spread
WHERE is_alert ORDER BY spread_pct DESC;

-- Why rows were rejected
SELECT reason, COUNT(*) FROM workspace.cassava_dev.silver_cassava_receipts_quarantine
LATERAL VIEW explode(dq_errors) AS reason GROUP BY reason ORDER BY 2 DESC;

-- Delta history: batch 2 arrived as a MERGE
DESCRIBE HISTORY workspace.cassava_dev.silver_cassava_receipts;
```

## CI/CD

`.github/workflows/ci.yml`

1. **test**: Ruff lint and format check, pytest (local Spark, ANSI on), build the wheel.
2. **delta-integration**: the same tests on Delta Lake, which exercises the `MERGE` path.
3. **local-stack**: installs dbt-duckdb and Airflow, runs `dbt build`, the RAG evaluation and
   `airflow dags test cassava_daily` end to end.
4. **deploy-dev** (push to `main`, only when `DATABRICKS_HOST` and `DATABRICKS_TOKEN` secrets exist):
   `databricks bundle validate` and `databricks bundle deploy -t dev`.

## Design choices and what I would change at scale

- **Incremental Silver without a state table.** The watermark is the newest `_ingested_at` already in
  Silver or quarantine. At larger volume I would switch Bronze to Auto Loader and Silver to Delta
  Change Data Feed.
- **Gold is a full rebuild.** It is cheap at this size and makes the job trivially re-runnable. The
  fact table would move to `MERGE` by `ticket_id` once it reaches millions of rows a day.
- **Hash surrogate keys.** Deterministic keys mean facts and dimensions can be rebuilt independently.
  The trade-off is a theoretical collision risk, which is negligible at this cardinality.
- **Business rules stay in Gold.** Price comparison across factories needs all of a day's tickets, so
  it lives in the mart, not in the row-level Silver checks.

## Project layout

```text
databricks.yml                     bundle: artifacts, variables, dev/prod targets
resources/cassava_medallion.job.yml  serverless job: 4 python_wheel_task steps
src/cassava_lakehouse/
  generate.py   synthetic landing files with realistic defects
  bronze.py     raw ingestion with file-level idempotency
  quality.py    rule engine (ERROR / WARN / TAG), DQ summary
  silver.py     source contracts + standardize/enrich/validate/merge engine
  gold.py       SCD2, dimensions, facts, price-spread mart
  io.py         append / overwrite / MERGE upsert helpers
  jobs.py       CLI entry points used by the job and the local runner
  generate.py   also runs alone: python -m cassava_lakehouse.generate
  rag.py        data-for-AI pipeline: chunk, index, retrieve, evaluate
dbt/            dbt project on DuckDB: staging, intermediate, marts, tests
airflow/dags/   Airflow DAG for the local stack
rag/            sample documents, glossary and evaluation questions for the RAG pipeline
tests/          pytest: quality engine, standardization, SCD2, end-to-end, RAG, Airflow DAG
```
