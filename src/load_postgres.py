"""Load a small source-system table into PostgreSQL."""
import csv
from pathlib import Path
import psycopg

ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT / "data" / "source" / "customers.csv"

customers = []
for i in range(1, 181):
    customers.append((f"C{i:05d}", f"Customer {i}", ["Colombo", "Kandy", "Galle", "Jaffna"][i % 4]))
CSV_PATH.parent.mkdir(parents=True, exist_ok=True)
with open(CSV_PATH, "w", newline="", encoding="utf-8") as f:
    w = csv.writer(f)
    w.writerow(["customer_id", "customer_name", "city"])
    w.writerows(customers)

conninfo = "host=localhost port=5432 dbname=retail_source user=deuser password=depass"
with psycopg.connect(conninfo) as conn:
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS customers")
        cur.execute("""
            CREATE TABLE customers (
                customer_id VARCHAR(20) PRIMARY KEY,
                customer_name VARCHAR(100) NOT NULL,
                city VARCHAR(100) NOT NULL,
                updated_at TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP
            )
        """)
        cur.executemany(
            "INSERT INTO customers(customer_id, customer_name, city) VALUES (%s, %s, %s)",
            customers,
        )
    conn.commit()

print("Loaded 180 customers into PostgreSQL.")
