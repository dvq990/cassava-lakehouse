"""Runtime configuration shared by every layer.

On Databricks the pipeline writes Delta tables into Unity Catalog (catalog.schema.table) and reads raw
files from a UC Volume. Locally (unit tests, `cassava-local`) it writes to a Spark warehouse database
(schema.table). Delta is the production format; `parquet` exists only so tests run without downloading
the Delta jars.
"""

from __future__ import annotations

from dataclasses import dataclass

# Table names, grouped by medallion layer.
BRONZE_WEIGH_TICKETS = "bronze_weigh_tickets"
BRONZE_STARCH_BATCHES = "bronze_starch_batches"
BRONZE_FACTORIES = "bronze_factories"
BRONZE_SUPPLIERS = "bronze_supplier_snapshots"

SILVER_RECEIPTS = "silver_cassava_receipts"
SILVER_RECEIPTS_QUARANTINE = "silver_cassava_receipts_quarantine"
SILVER_STARCH_BATCHES = "silver_starch_batches"
SILVER_STARCH_BATCHES_QUARANTINE = "silver_starch_batches_quarantine"
SILVER_FACTORIES = "silver_factories"
SILVER_FACTORIES_QUARANTINE = "silver_factories_quarantine"
SILVER_SUPPLIERS = "silver_supplier_snapshots"
SILVER_SUPPLIERS_QUARANTINE = "silver_supplier_snapshots_quarantine"

GOLD_DIM_DATE = "gold_dim_date"
GOLD_DIM_FACTORY = "gold_dim_factory"
GOLD_DIM_SUPPLIER = "gold_dim_supplier"
GOLD_FACT_RECEIPT = "gold_fact_cassava_receipt"
GOLD_FACT_STARCH_QUALITY = "gold_fact_starch_batch_quality"
GOLD_MART_PRICE_SPREAD = "gold_mart_supplier_price_spread"

DQ_RUN_LOG = "ops_dq_run_log"

# Landing sub-folders written by the crawlers (simulated by generate.py).
LANDING_WEIGH_TICKETS = "weigh_tickets"
LANDING_STARCH_BATCHES = "starch_batches"
LANDING_FACTORIES = "reference/factories"
LANDING_SUPPLIERS = "reference/suppliers"


@dataclass(frozen=True)
class Env:
    schema: str
    landing_path: str
    catalog: str | None = None
    table_format: str = "delta"
    # Business threshold for the purchase-price control mart (percent).
    price_spread_alert_pct: float = 5.0

    def table(self, name: str) -> str:
        if self.catalog:
            return f"{self.catalog}.{self.schema}.{name}"
        return f"{self.schema}.{name}"

    def landing(self, sub: str) -> str:
        return f"{self.landing_path.rstrip('/')}/{sub}"
