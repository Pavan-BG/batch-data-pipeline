"""
generate_sample_data.py
========================

Produces an Online Retail II-SHAPED synthetic dataset and writes it as monthly
CSV drops into data/incoming/<YYYY>-<MM>.csv — the format the ingestion worker
expects. Use this when you do not want to download the real dataset, or for a
fast end-to-end smoke test.

It deliberately reproduces the real dataset's messiness (Section 2):
    * negative quantities (returns)
    * missing Customer IDs (guest checkouts)
    * occasional duplicate invoice lines

By default it generates ~1.05M rows spread over 2010-12 .. 2011-12, satisfying
the >= 1,000,000 timestamped-records requirement.

    python scripts/generate_sample_data.py
    python scripts/generate_sample_data.py --rows 1050000 --out data/incoming

Requires: pandas, numpy   (pip install pandas numpy)
"""
from __future__ import annotations

import argparse
import os

import numpy as np
import pandas as pd

COUNTRIES = ["United Kingdom"] * 85 + ["Germany", "France", "EIRE", "Spain",
             "Netherlands", "Belgium", "Switzerland", "Portugal",
             "Australia", "Norway", "Italy", "Sweden", "Finland"]
DESCRIPTIONS = [
    "WHITE HANGING HEART T-LIGHT HOLDER", "REGENCY CAKESTAND 3 TIER",
    "JUMBO BAG RED RETROSPOT", "ASSORTED COLOUR BIRD ORNAMENT",
    "PARTY BUNTING", "LUNCH BAG RED RETROSPOT", "SET OF 3 CAKE TINS PANTRY",
    "PACK OF 72 RETROSPOT CAKE CASES", "POSTAGE", "HEART OF WICKER SMALL",
    "RABBIT NIGHT LIGHT", "PAPER CHAIN KIT 50'S CHRISTMAS",
    "SPOTTY BUNTING", "JAM MAKING SET WITH JARS", "GARDENERS KNEELING PAD",
]


def month_range(start="2010-12", end="2011-12"):
    return pd.period_range(start=start, end=end, freq="M")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rows", type=int, default=1_050_000)
    ap.add_argument("--out", default="data/incoming")
    ap.add_argument("--seed", type=int, default=42)
    args = ap.parse_args()

    rng = np.random.default_rng(args.seed)
    os.makedirs(args.out, exist_ok=True)

    months = month_range()
    rows_per_month = args.rows // len(months)
    n_stock = 4000
    stock_codes = np.array([f"{rng.integers(10000, 99999)}" for _ in range(n_stock)])
    stock_desc = {sc: DESCRIPTIONS[i % len(DESCRIPTIONS)] for i, sc in enumerate(stock_codes)}
    customer_pool = rng.integers(12000, 18500, size=6000)

    total = 0
    for period in months:
        n = rows_per_month
        start_ts = period.to_timestamp()
        end_ts = (period + 1).to_timestamp()
        span = (end_ts - start_ts).total_seconds()

        ts = start_ts + pd.to_timedelta(rng.uniform(0, span, n), unit="s")
        sc = rng.choice(stock_codes, n)
        qty = rng.integers(1, 25, n).astype(int)
        price = np.round(rng.uniform(0.42, 18.0, n), 2)
        cust = rng.choice(customer_pool, n).astype(object)
        invoices = 536000 + rng.integers(0, 90000, n)

        # ~12% guest checkouts -> missing Customer ID
        guest_mask = rng.random(n) < 0.12
        cust[guest_mask] = np.nan

        # ~3% returns -> negative quantity, "C"-prefixed invoice
        ret_mask = rng.random(n) < 0.03
        qty[ret_mask] = -qty[ret_mask]
        inv = np.where(ret_mask, np.array(["C"]) , np.array([""]))
        invoice_str = np.char.add(inv.astype(str), invoices.astype(str))

        df = pd.DataFrame({
            "Invoice": invoice_str,
            "StockCode": sc,
            "Description": [stock_desc[s] for s in sc],
            "Quantity": qty,
            "InvoiceDate": ts.strftime("%Y-%m-%d %H:%M:%S"),
            "Price": price,
            "Customer ID": cust,
            "Country": rng.choice(COUNTRIES, n),
        })

        # ~0.5% exact duplicate lines
        dup = df.sample(frac=0.005, random_state=args.seed)
        df = pd.concat([df, dup], ignore_index=True)

        path = os.path.join(args.out, f"{period.year:04d}-{period.month:02d}.csv")
        df.to_csv(path, index=False)
        total += len(df)
        print(f"wrote {len(df):>8,} rows -> {path}")

    print(f"\nDone. {total:,} total rows across {len(months)} monthly files.")


if __name__ == "__main__":
    main()
