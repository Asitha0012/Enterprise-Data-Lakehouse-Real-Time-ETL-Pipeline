"""Upload local lake Parquet files into MinIO using the S3-compatible API."""
from pathlib import Path
import boto3
from botocore.client import Config

ROOT = Path(__file__).resolve().parents[1]
ENDPOINT = "http://localhost:9000"
ACCESS = "minioadmin"
SECRET = "minioadmin123"
BUCKET = "retail-lake"

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=ACCESS,
    aws_secret_access_key=SECRET,
    region_name="us-east-1",
    config=Config(signature_version="s3v4"),
)

buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
if BUCKET not in buckets:
    s3.create_bucket(Bucket=BUCKET)

for layer in ["bronze", "silver", "gold"]:
    base = ROOT / "data" / layer
    if not base.exists():
        continue
    for path in base.rglob("*.parquet"):
        key = f"{layer}/{path.relative_to(base).as_posix()}"
        s3.upload_file(str(path), BUCKET, key)
        print(f"uploaded s3://{BUCKET}/{key}")

print(f"MinIO lake bucket ready: http://localhost:9001")
