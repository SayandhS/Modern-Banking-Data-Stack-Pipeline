"""
Consumes Debezium change events from Kafka and writes them to MinIO as Parquet files.

Run from your host machine (not inside Docker):
    python kafka_to_minio.py

Required .env values (host-side addresses):
    KAFKA_BOOTSTRAP=localhost:29092
    KAFKA_GROUP=minio-writer
    MINIO_ENDPOINT=http://localhost:9000
    MINIO_ACCESS_KEY=<your MINIO_ROOT_USER>
    MINIO_SECRET_KEY=<your MINIO_ROOT_PASSWORD>
    MINIO_BUCKET=bronze            # lowercase, no underscores

Behavior:
  * Buffers rows per table and flushes every BATCH_SIZE rows OR every FLUSH_INTERVAL_SECONDS.
  * Kafka offsets are committed only AFTER all buffered data is uploaded, so a crash
    re-reads (duplicates at worst) instead of losing data.
  * Each row carries _op (c/u/d/r) and _ts_ms so downstream models can keep the latest
    version of each row and handle deletes.
"""
import io
import json
import os
import sys
import time
from datetime import datetime, timezone

import boto3
import pandas as pd
from botocore.client import Config
from botocore.exceptions import ClientError
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

# -----------------------------
# Configuration
# -----------------------------
TOPICS = [
    "banking_server.public.customers",
    "banking_server.public.accounts",
    "banking_server.public.transactions",
]
BATCH_SIZE = 50
FLUSH_INTERVAL_SECONDS = 30
POLL_TIMEOUT_MS = 1000

# -----------------------------
# Env validation
# -----------------------------
REQUIRED_ENV = [
    "KAFKA_BOOTSTRAP", "KAFKA_GROUP",
    "MINIO_ENDPOINT", "MINIO_ACCESS_KEY", "MINIO_SECRET_KEY", "MINIO_BUCKET",
]
missing = [k for k in REQUIRED_ENV if not os.getenv(k)]
if missing:
    sys.exit(
        f"Missing environment variables: {', '.join(missing)}. Check your .env file.")

BUCKET = os.getenv("MINIO_BUCKET")


# -----------------------------
# Clients
# -----------------------------
def safe_json(raw: bytes):
    """Deserialize a message value; returns None for tombstones or bad JSON."""
    if raw is None:
        return None
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, UnicodeDecodeError):
        return None


consumer = KafkaConsumer(
    *TOPICS,
    bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP"),
    group_id=os.getenv("KAFKA_GROUP"),
    auto_offset_reset="earliest",
    enable_auto_commit=False,  # we commit manually, after a successful upload
    value_deserializer=safe_json,
)

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("MINIO_ENDPOINT"),
    aws_access_key_id=os.getenv("MINIO_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("MINIO_SECRET_KEY"),
    region_name="us-east-1",
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
)


def ensure_bucket() -> None:
    try:
        s3.head_bucket(Bucket=BUCKET)
    except ClientError as e:
        code = e.response.get("Error", {}).get("Code", "")
        if code in ("404", "NoSuchBucket", "NotFound"):
            s3.create_bucket(Bucket=BUCKET)
            print(f"Created bucket '{BUCKET}'.")
        else:
            sys.exit(f"Cannot access bucket '{BUCKET}': {e}")


# -----------------------------
# Buffering and upload
# -----------------------------
buffers: dict[str, list[dict]] = {topic: [] for topic in TOPICS}
last_flush = time.time()


def event_to_row(event: dict) -> dict | None:
    """Turn a Debezium envelope into a flat row with _op and _ts_ms columns."""
    # With VALUE_CONVERTER_SCHEMAS_ENABLE=false the envelope is the message itself;
    # with schemas enabled it is wrapped in "payload". This handles both.
    payload = event.get("payload", event)
    op = payload.get("op")
    row = payload.get("after") if op != "d" else payload.get("before")
    if not row:
        return None
    row = dict(row)
    row["_op"] = op
    row["_ts_ms"] = payload.get("ts_ms")
    return row


def upload(table: str, rows: list[dict]) -> None:
    df = pd.DataFrame(rows)
    buf = io.BytesIO()
    df.to_parquet(buf, engine="pyarrow", index=False)

    now = datetime.now(timezone.utc)
    key = f"{table}/date={now:%Y-%m-%d}/{table}_{now:%H%M%S%f}.parquet"
    s3.put_object(Bucket=BUCKET, Key=key, Body=buf.getvalue())
    print(f"Uploaded {len(rows)} rows to s3://{BUCKET}/{key}")


def flush_all() -> None:
    """Upload every non-empty buffer, then commit Kafka offsets."""
    global last_flush
    for topic, rows in buffers.items():
        if rows:
            upload(topic.split(".")[-1], rows)
            buffers[topic] = []
    consumer.commit()  # safe: everything polled so far has been uploaded
    last_flush = time.time()


def should_flush() -> bool:
    buffered = sum(len(rows) for rows in buffers.values())
    if buffered == 0:
        return False
    if any(len(rows) >= BATCH_SIZE for rows in buffers.values()):
        return True
    return time.time() - last_flush >= FLUSH_INTERVAL_SECONDS


# -----------------------------
# Main loop
# -----------------------------
def main() -> None:
    ensure_bucket()
    print("Connected to Kafka. Listening for messages (Ctrl+C to stop)...")

    try:
        while True:
            batches = consumer.poll(
                timeout_ms=POLL_TIMEOUT_MS, max_records=500)
            for _tp, messages in batches.items():
                for message in messages:
                    if message.value is None:
                        continue  # tombstone or unparseable message
                    row = event_to_row(message.value)
                    if row:
                        buffers[message.topic].append(row)

            if should_flush():
                flush_all()
    except KeyboardInterrupt:
        print("\nInterrupted by user. Flushing remaining records...")
        flush_all()
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
