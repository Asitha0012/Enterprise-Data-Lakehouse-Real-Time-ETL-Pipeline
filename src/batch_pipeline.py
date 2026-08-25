"""Bronze -> Silver -> Gold batch transformation using local Spark."""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, when, sum as _sum, countDistinct, round as _round

ROOT = Path(__file__).resolve().parents[1]
SOURCE = str(ROOT / "data" / "source")
BRONZE = str(ROOT / "data" / "bronze")
SILVER = str(ROOT / "data" / "silver")
GOLD = str(ROOT / "data" / "gold")

spark = (
    SparkSession.builder
    .appName("OctaveRetailBatchPipeline")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.executor.memory", "1g")
    .config("spark.sql.shuffle.partitions", "4")
    .config("spark.ui.enabled", "true")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Bronze: copy source files into a raw, reproducible layer.
transactions = spark.read.option("header", True).csv(f"{SOURCE}/transactions.csv")
products = spark.read.option("header", True).csv(f"{SOURCE}/products.csv")
branches = spark.read.option("header", True).csv(f"{SOURCE}/branches.csv")
customers = spark.read.option("header", True).csv(f"{SOURCE}/customers.csv")

transactions.write.mode("overwrite").parquet(f"{BRONZE}/transactions")
products.write.mode("overwrite").parquet(f"{BRONZE}/products")
branches.write.mode("overwrite").parquet(f"{BRONZE}/branches")
customers.write.mode("overwrite").parquet(f"{BRONZE}/customers")

# Silver: explicit types, quality rules, joins, and derived values.
tx = (
    transactions
    .withColumn("quantity", col("quantity").cast("int"))
    .withColumn("unit_price", col("unit_price").cast("double"))
    .withColumn("transaction_ts", to_timestamp("transaction_ts"))
    .filter(col("customer_id").isNotNull() & (col("customer_id") != ""))
    .filter(col("quantity") > 0)
    .withColumn("line_amount", _round(col("quantity") * col("unit_price"), 2))
)
products_t = products.withColumn("standard_price", col("standard_price").cast("double"))
branches_t = branches

silver = (
    tx.join(products_t, "product_id", "left")
      .join(branches_t, "branch_id", "left")
      .filter(col("product_name").isNotNull() & col("branch_name").isNotNull())
      .select("transaction_id", "customer_id", "product_id", "product_name", "category",
              "branch_id", "branch_name", "quantity", "unit_price", "line_amount",
              "payment_method", "transaction_ts")
)

silver.write.mode("overwrite").partitionBy("category").parquet(f"{SILVER}/sales")

# Gold: a business-facing sales summary.
gold = (
    silver.groupBy("branch_id", "branch_name", "category")
    .agg(
        _sum("line_amount").alias("revenue"),
        _sum("quantity").alias("units_sold"),
        countDistinct("customer_id").alias("unique_customers"),
    )
    .orderBy(col("revenue").desc())
)
gold.write.mode("overwrite").parquet(f"{GOLD}/sales_by_branch_category")

gold.show(20, truncate=False)
spark.stop()
