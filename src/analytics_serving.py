import duckdb

def get_duckdb_connection():
    con = duckdb.connect()
    con.execute("""
        INSTALL httpfs;
        LOAD httpfs;
        SET s3_endpoint='localhost:9000';
        SET s3_access_key_id='minioadmin';
        SET s3_secret_access_key='minioadmin123';
        SET s3_use_ssl=false;
        SET s3_url_style='path';
    """)
    return con

def main():
    con = get_duckdb_connection()
    
    print("\n--- 1. Sample Silver Layer Sales ---")
    query_sample = """
        SELECT transaction_id, customer_id, branch_name, line_amount, category 
        FROM read_parquet('s3://retail-lake/silver/sales/*/*.parquet') 
        LIMIT 5;
    """
    print(con.execute(query_sample).df())

    print("\n--- 2. Total Revenue & Transactions by Category ---")
    query_category = """
        SELECT 
            category,
            COUNT(transaction_id) AS total_transactions,
            ROUND(SUM(line_amount), 2) AS total_revenue,
            ROUND(AVG(line_amount), 2) AS avg_order_value
        FROM read_parquet('s3://retail-lake/silver/sales/*/*.parquet')
        GROUP BY category
        ORDER BY total_revenue DESC;
    """
    print(con.execute(query_category).df())

if __name__ == "__main__":
    main()