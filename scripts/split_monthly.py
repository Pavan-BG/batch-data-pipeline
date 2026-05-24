"""
split_monthly.py
================

Splits the REAL Online Retail II dataset into monthly CSV drops under
data/incoming/<YYYY>-<MM>.csv so the ingestion worker can pick them up one
month at a time.

Download the dataset first (free, ~45 MB):
    * Kaggle:  https://www.kaggle.com/datasets/lakshmi25npathi/online-retail-dataset
    * UCI:     https://archive.ics.uci.edu/dataset/502/online+retail+ii

The UCI file is an .xlsx with two sheets (2009-2010, 2010-2011); the Kaggle
mirror is usually a single .csv. This script accepts either.

    python scripts/split_monthly.py --input online_retail_II.xlsx
    python scripts/split_monthly.py --input online_retail_II.csv --out data/incoming

Requires: pandas, openpyxl (for .xlsx)   (pip install pandas openpyxl)
"""
from __future__ import annotations

import argparse
import os

import pandas as pd

RENAME = {"Customer ID": "Customer ID", "InvoiceNo": "Invoice",
          "UnitPrice": "Price", "CustomerID": "Customer ID"}


def load(input_path: str) -> pd.DataFrame:
    if input_path.lower().endswith((".xlsx", ".xls")):
        frames = pd.read_excel(input_path, sheet_name=None)  # all sheets
        df = pd.concat(frames.values(), ignore_index=True)
    else:
        df = pd.read_csv(input_path, encoding="ISO-8859-1")
    df = df.rename(columns={k: v for k, v in RENAME.items() if k in df.columns})
    return df


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True, help="Path to the downloaded dataset.")
    ap.add_argument("--out", default="data/incoming")
    args = ap.parse_args()

    os.makedirs(args.out, exist_ok=True)
    df = load(args.input)
    df["InvoiceDate"] = pd.to_datetime(df["InvoiceDate"], errors="coerce")
    df = df.dropna(subset=["InvoiceDate"])

    written = 0
    for (yr, mo), grp in df.groupby([df["InvoiceDate"].dt.year,
                                     df["InvoiceDate"].dt.month]):
        path = os.path.join(args.out, f"{int(yr):04d}-{int(mo):02d}.csv")
        grp.to_csv(path, index=False)
        written += len(grp)
        print(f"wrote {len(grp):>8,} rows -> {path}")

    print(f"\nDone. {written:,} rows split into monthly files in {args.out}.")


if __name__ == "__main__":
    main()
