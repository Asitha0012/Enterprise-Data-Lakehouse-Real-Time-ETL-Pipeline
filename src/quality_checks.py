"""Validate the Silver layer after the cleansing/transformation stage."""
import sys
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data" / "silver" / "sales"
con = duckdb.connect()
issues = []

null_customer = con.execute(f"SELECT COUNT(*) FROM read_parquet(\'{DATA}/**/*.parquet\') WHERE customer_id IS NULL OR customer_id = ''").fetchone()[0]
if null_customer:
    issues.append(f"Silver rows with missing customer_id: {null_customer}")

bad_qty = con.execute(f"SELECT COUNT(*) FROM read_parquet(\'{DATA}/**/*.parquet\') WHERE quantity <= 0").fetchone()[0]
if bad_qty:
    issues.append(f"Silver rows with non-positive quantity: {bad_qty}")

unknown_product = con.execute(f"SELECT COUNT(*) FROM read_parquet(\'{DATA}/**/*.parquet\') WHERE product_name IS NULL").fetchone()[0]
if unknown_product:
    issues.append(f"Silver rows with unknown products: {unknown_product}")

if issues:
    print("SILVER DATA QUALITY: FAILED")
    for issue in issues:
        print(" -", issue)
    sys.exit(1)

count = con.execute(f"SELECT COUNT(*) FROM read_parquet(\'{DATA}/**/*.parquet\')").fetchone()[0]
print(f"SILVER DATA QUALITY: PASSED - {count} clean rows")
