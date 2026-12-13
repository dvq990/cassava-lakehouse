"""Synthetic landing data shaped like the files the factory crawlers export.

No company data is used. Values are random but deterministic (fixed seed per batch), and each batch
injects the defects real exports have: type errors, comma decimals, two timestamp formats, unknown
codes, tare heavier than gross, double-scraped rows, re-sent files and late price corrections.

Batch 1 = 2026-10-01..15, batch 2 = 2026-10-16..31 (includes a supplier master change for SCD2).
"""

from __future__ import annotations

import csv
import os
import random
from datetime import date, datetime, timedelta

FACTORIES = [
    # code, name, province, region, capacity (tonnes starch/day)
    ("F01", "Factory 01", "Tay Ninh", "Southeast", 300),
    ("F02", "Factory 02", "Binh Phuoc", "Southeast", 220),
    ("F03", "Factory 03", "Dong Nai", "Southeast", 180),
    ("F04", "Factory 04", "Gia Lai", "Central Highlands", 250),
    ("F05", "Factory 05", "Kon Tum", "Central Highlands", 200),
    ("F06", "Factory 06", "Dak Lak", "Central Highlands", 240),
    ("F07", "Factory 07", "Phu Yen", "South Central Coast", 160),
    ("F08", "Factory 08", "Binh Dinh", "South Central Coast", 150),
    ("F09", "Factory 09", "Quang Ngai", "South Central Coast", 170),
    ("F10", "Factory 10", "Quang Nam", "South Central Coast", 140),
    ("F11", "Factory 11", "Thanh Hoa", "North Central", 130),
    ("F12", "Factory 12", "Nghe An", "North Central", 120),
]
REGIONS = sorted({f[3] for f in FACTORIES})
BASE_PRICE = {  # VND per kg of fresh roots at 30% starch content
    "Southeast": 3050,
    "Central Highlands": 2900,
    "South Central Coast": 2950,
    "North Central": 2850,
}

TICKET_COLUMNS = [
    "ticket_id",
    "factory_code",
    "supplier_code",
    "truck_plate",
    "weigh_in_at",
    "weigh_out_at",
    "gross_kg",
    "tare_kg",
    "impurity_pct",
    "starch_content_pct",
    "unit_price_vnd_per_kg",
    "updated_at",
]
BATCH_COLUMNS = [
    "batch_id",
    "factory_code",
    "production_date",
    "ph",
    "moisture_pct",
    "whiteness_pct",
    "fineness_pct",
]
FACTORY_COLUMNS = ["factory_code", "factory_name", "province", "region", "capacity_tonnes_per_day"]
SUPPLIER_COLUMNS = ["supplier_code", "supplier_name", "sourcing_region", "tier"]

BATCHES = {1: (date(2026, 10, 1), date(2026, 10, 15)), 2: (date(2026, 10, 16), date(2026, 10, 31))}


def _suppliers(rng: random.Random) -> list[list[str]]:
    rows = []
    for i in range(1, 61):
        region = REGIONS[(i - 1) % len(REGIONS)]
        rows.append([f"S{i:03d}", f"Supplier {i:03d}", region, rng.choice(["A", "B", "B", "C"])])
    return rows


def _supplier_change(rows: list[list[str]]) -> list[list[str]]:
    """Snapshot of 2026-10-16: four suppliers change tier/region, two new suppliers appear."""
    changed = [list(r) for r in rows]
    for code, field, value in [
        ("S003", 3, "A"),
        ("S010", 2, "Southeast"),
        ("S021", 3, "C"),
        ("S034", 2, "North Central"),
    ]:
        for r in changed:
            if r[0] == code:
                r[field] = value
    changed += [
        ["S061", "Supplier 061", "Central Highlands", "B"],
        ["S062", "Supplier 062", "Southeast", "C"],
    ]
    return changed


def _fmt_ts(ts: datetime, rng: random.Random) -> str:
    # ~2% of rows come from an older weighbridge that writes dd/MM/yyyy HH:mm
    return ts.strftime("%d/%m/%Y %H:%M") if rng.random() < 0.02 else ts.strftime("%Y-%m-%d %H:%M:%S")


def _fmt_dec(x: float, rng: random.Random) -> str:
    s = f"{x:.1f}"
    return s.replace(".", ",") if rng.random() < 0.03 else s  # Excel with Vietnamese locale


def _tickets_for_day(d: date, suppliers: list[list[str]], rng: random.Random) -> list[list[str]]:
    by_region: dict[str, list[str]] = {}
    for code, _, region, _ in suppliers:
        by_region.setdefault(region, []).append(code)
    rows = []
    for f_code, _, _, region, _ in FACTORIES:
        drift = 1 + 0.004 * (d - date(2026, 10, 1)).days  # prices rise as the season goes on
        for seq in range(1, rng.randint(9, 15)):
            supplier = rng.choice(by_region[region])
            gross = rng.uniform(14000, 32000)
            tare = rng.uniform(6000, 11000)
            starch = rng.uniform(24, 33)
            price = BASE_PRICE[region] * drift * starch / 30 * rng.uniform(0.985, 1.015)
            if f_code == "F07" and d.day % 5 == 0:
                price *= 1.10  # the anomaly the purchase-price control mart must catch
            w_in = datetime.combine(d, datetime.min.time()) + timedelta(minutes=rng.randint(6 * 60, 20 * 60))
            w_out = w_in + timedelta(
                minutes=rng.randint(20, 90) if rng.random() > 0.01 else rng.randint(500, 700)
            )
            row = [
                f"{f_code}-{d:%Y%m%d}-{seq:04d}",
                f_code,
                supplier,
                f"{rng.randint(47, 86)}C-{rng.randint(10000, 99999)}",
                _fmt_ts(w_in, rng),
                _fmt_ts(w_out, rng),
                f"{gross:.0f}",
                f"{tare:.0f}",
                _fmt_dec(rng.uniform(1, 6), rng),
                _fmt_dec(starch, rng),
                f"{price:.0f}",
                w_out.strftime("%Y-%m-%d %H:%M:%S"),
            ]
            r = rng.random()
            if r < 0.01:
                row[6] = rng.choice(["abc", "12.5t"])  # invalid type
            elif r < 0.015:
                row[7] = str(int(float(row[6])) + 500)  # tare heavier than gross
            elif r < 0.02:
                row[2] = "S999"  # supplier not in master data yet
            elif r < 0.023:
                row[1] = "F99"  # factory code typo
            rows.append(row)
            if rng.random() < 0.01:
                rows.append(list(row))  # crawler scraped the same row twice
    return rows


def _batches_for_day(d: date, rng: random.Random) -> list[list[str]]:
    rows = []
    for f_code, *_ in FACTORIES:
        for n in range(1, 4):
            vals = [
                rng.uniform(5.6, 6.8),
                rng.uniform(11.5, 12.9),
                rng.uniform(91, 95),
                rng.uniform(96, 99.5),
            ]
            if rng.random() < 0.08:  # off-spec product (valid data, business exception)
                k = rng.randrange(4)
                vals[k] = [
                    rng.uniform(4.2, 4.9),
                    rng.uniform(13.4, 14.5),
                    rng.uniform(86, 89.5),
                    rng.uniform(92, 94.5),
                ][k]
            row = [f"{f_code}-{d:%Y%m%d}-B{n}", f_code, d.isoformat()] + [f"{v:.2f}" for v in vals]
            r = rng.random()
            if r < 0.005:
                row[3] = "15.2"  # physically impossible pH
            elif r < 0.01:
                row[4] = "n/a"
            rows.append(row)
    return rows


def _write(path: str, header: list[str], rows: list[list[str]]) -> None:
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def _batch_rows(batch: int):
    """Deterministic rows for a batch: (suppliers, [(day, tickets, starch_batches), ...])."""
    rng = random.Random(20261000 + batch)
    base_suppliers = _suppliers(random.Random(7))
    suppliers = base_suppliers if batch == 1 else _supplier_change(base_suppliers)
    start, end = BATCHES[batch]
    days = []
    d = start
    while d <= end:
        days.append((d, _tickets_for_day(d, suppliers, rng), _batches_for_day(d, rng)))
        d += timedelta(days=1)
    return suppliers, days


def generate_batch(landing_path: str, batch: int) -> dict[str, int]:
    suppliers, days = _batch_rows(batch)
    counts = {"weigh_tickets": 0, "starch_batches": 0}

    _write(
        f"{landing_path}/reference/factories/factories.csv",
        FACTORY_COLUMNS,
        [list(map(str, f)) for f in FACTORIES],
    )
    _write(
        f"{landing_path}/reference/suppliers/suppliers_{days[0][0].isoformat()}.csv",
        SUPPLIER_COLUMNS,
        suppliers,
    )

    for d, tickets, batches in days:
        _write(f"{landing_path}/weigh_tickets/weigh_tickets_{d:%Y%m%d}.csv", TICKET_COLUMNS, tickets)
        _write(f"{landing_path}/starch_batches/starch_batches_{d:%Y%m%d}.csv", BATCH_COLUMNS, batches)
        counts["weigh_tickets"] += len(tickets)
        counts["starch_batches"] += len(batches)

    if batch == 2:
        # Factories F04 and F05 re-send their 2026-10-10 rows (exact duplicates of batch 1) and,
        # two days later, correct up to 20 of those prices (same ticket_id, newer updated_at).
        _, b1_days = _batch_rows(1)
        day10 = next(t for d, t, _ in b1_days if d == date(2026, 10, 10))
        resend = [r for r in day10 if r[1] in ("F04", "F05")]
        corrections = []
        for r in resend:
            if len(corrections) == 20:
                break
            if not r[10].isdigit() or not r[6].isdigit():
                continue
            c = list(r)
            c[10] = str(int(int(c[10]) * 0.97))
            c[11] = "2026-10-12 09:00:00"
            corrections.append(c)
        _write(f"{landing_path}/weigh_tickets/weigh_tickets_20261010_resend.csv", TICKET_COLUMNS, resend)
        _write(
            f"{landing_path}/weigh_tickets/weigh_tickets_20261010_corrections.csv",
            TICKET_COLUMNS,
            corrections,
        )
        counts["weigh_tickets"] += len(resend) + len(corrections)
    return counts


def main(argv: list[str] | None = None) -> None:
    """Pure-Python entry point (no Spark needed): python -m cassava_lakehouse.generate --landing data/landing"""
    import argparse

    p = argparse.ArgumentParser(description="Write synthetic landing CSV files")
    p.add_argument("--landing", default="data/landing")
    p.add_argument("--batch", default="all", help="1, 2 or all")
    a = p.parse_args(argv)
    for b in [1, 2] if a.batch == "all" else [int(a.batch)]:
        print(f"[generate] batch {b}: {generate_batch(a.landing, b)}")


if __name__ == "__main__":
    main()
