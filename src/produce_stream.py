"""Produce near-real-time retail events to Kafka."""
import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    linger_ms=5,
)

products = ["P1001", "P1002", "P1003", "P1004", "P1005", "P1006", "P1007", "P1008"]
branches = ["B01", "B02", "B03", "B04"]

for i in range(1, 151):
    event = {
        "event_id": f"E{i:06d}",
        "transaction_id": f"RT{i:06d}",
        "customer_id": f"C{random.randint(1, 180):05d}",
        "product_id": random.choice(products),
        "branch_id": random.choice(branches),
        "quantity": random.randint(1, 3),
        "unit_price": round(random.uniform(1500, 45000), 2),
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }
    producer.send("retail_transactions", event)
    producer.flush()
    print(event)
    time.sleep(2)

producer.close()
