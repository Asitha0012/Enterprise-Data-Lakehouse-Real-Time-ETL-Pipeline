from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]
GOLD = ROOT / "data" / "gold" / "sales_by_branch_category"
con = duckdb.connect(str(ROOT / "retail_analytics.duckdb"))

query = f"""
SELECT branch_name, category,
       ROUND(revenue, 2) AS revenue,
       units_sold,
       unique_customers
FROM read_parquet('{GOLD}/*.parquet')
ORDER BY revenue DESC
"""
print(con.execute(query).df().to_string(index=False))
