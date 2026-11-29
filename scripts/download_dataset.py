#!/usr/bin/env python3
"""Fetch the original UCI Online Retail Excel file and convert it to CSV."""
from pathlib import Path
from urllib.request import urlretrieve
import pandas as pd

OUT = Path("data/raw")
OUT.mkdir(parents=True, exist_ok=True)
url = "https://archive.ics.uci.edu/static/public/352/online+retail.xlsx"
xlsx = OUT / "online-retail-original.xlsx"
csv = OUT / "online-retail.csv"

print("Downloading original UCI Online Retail dataset...")
urlretrieve(url, xlsx)
print("Converting original workbook to CSV (no rows are generated)...")
df = pd.read_excel(xlsx, engine="openpyxl")
df.to_csv(csv, index=False, encoding="utf-8")
print(f"Saved {len(df):,} original transaction-line records to {csv}")
print("Original columns:", ", ".join(df.columns.astype(str)))
print("Dataset currency is GBP (UnitPrice); it is not INR.")
