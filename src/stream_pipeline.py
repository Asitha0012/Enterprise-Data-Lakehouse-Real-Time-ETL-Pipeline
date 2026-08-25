"""Kafka -> Spark Structured Streaming -> Parquet/Gold for near-real-time ETL."""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp, sum as _sum
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

ROOT = Path(__file__).resolve().parents[1]
OUT = str(ROOT / "data" / "gold" / "realtime_sales")
CHECKPOINT = str(ROOT / "checkpoints" / "realtime_sales")

schema = StructType([
    StructField("event_id", StringType()),
    StructField("transaction_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("product_id", StringType()),
    StructField("branch_id", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("event_ts", StringType()),
])

spark = (
    SparkSession.builder
    .appName("OctaveRetailRealtimePipeline")
    .master("local[2]")
    .config("spark.driver.memory", "1g")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "retail_transactions")
    .option("startingOffsets", "earliest")
    .load()
)

events = (
    raw.select(from_json(col("value").cast("string"), schema).alias("x"))
       .select("x.*")
       .withColumn("event_time", to_timestamp("event_ts"))
       .filter(col("quantity") > 0)
       .withColumn("amount", col("quantity") * col("unit_price"))
)

query = (
    events.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", OUT)
    .option("checkpointLocation", CHECKPOINT)
    .trigger(processingTime="5 seconds")
    .start()
)

print("Streaming pipeline is running. Press Ctrl+C to stop.")
query.awaitTermination()
