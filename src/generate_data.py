"""Generate a small, realistic retail source dataset for the portfolio project."""
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "data" / "source"
SRC.mkdir(parents=True, exist_ok=True)
random.seed(42)

products = [
    ("P1001", "Laptop", "Electronics", 245000.0),
    ("P1002", "Headphones", "Electronics", 18500.0),
    ("P1003", "Rice 5kg", "Grocery", 2350.0),
    ("P1004", "Coffee 500g", "Grocery", 2100.0),
    ("P1005", "Blender", "Home", 18900.0),
    ("P1006", "T-Shirt", "Fashion", 4200.0),
    ("P1007", "Running Shoes", "Fashion", 16500.0),
    ("P1008", "Backpack", "Fashion", 7600.0),
]
branches = [("B01", "Colombo"), ("B02", "Kandy"), ("B03", "Galle"), ("B04", "Jaffna")]

rows = []
start = datetime(2026, 8, 1, tzinfo=timezone.utc)
for i in range(1, 501):
    p = random.choice(products)
    b = random.choice(branches)
    ts = start + timedelta(minutes=random.randint(0, 24 * 31 * 60 - 1))
    rows.append({
        "transaction_id": f"T{i:06d}",
        "customer_id": f"C{random.randint(1, 180):05d}",
        "product_id": p[0],
        "branch_id": b[0],
        "quantity": random.randint(1, 4),
        "unit_price": p[3],
        "transaction_ts": ts.isoformat(),
        "payment_method": random.choice(["CARD", "CASH", "MOBILE"]),
    })

# Intentionally inject a few data-quality issues for the validation stage.
rows[32]["quantity"] = 0
rows[77]["product_id"] = "P9999"
rows[125]["customer_id"] = ""

with open(SRC / "transactions.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=rows[0].keys())
    writer.writeheader()
    writer.writerows(rows)

with open(SRC / "products.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["product_id", "product_name", "category", "standard_price"])
    writer.writerows(products)

with open(SRC / "branches.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.writer(f)
    writer.writerow(["branch_id", "branch_name"])
    writer.writerows(branches)

print(f"Generated {len(rows)} transaction rows in {SRC}")
