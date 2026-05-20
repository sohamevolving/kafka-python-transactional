#!/usr/bin/env python3
"""
=============================================================================
 STEP 1 — India Locations CSV → Kafka Topic  (Avro, Schema Registry)
=============================================================================
 Reads india_locations_2k.csv via Pandas and produces every row as an
 Avro-serialised record into:
   Topic : india-locations-raw
   SR    : http://localhost:8081

 Cities covered : Chennai · Punjab · Mumbai · Bengaluru · Kerala · Hyderabad

 Dependencies:
   pip install confluent-kafka[avro] fastavro requests pandas

 Run:
   python 01_dump_india_locations_to_kafka.py
=============================================================================
"""

import json
import logging
import sys
import time
from pathlib import Path
from typing import Any, Dict

import pandas as pd
import requests
from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringSerializer,
)

# ─────────────────────────────────────────────────────────────────────────────
#  Logging Setup
# ─────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  │  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler("dump_india_locations.log", mode="w"),
    ],
)
log = logging.getLogger("IndiaLocationsDumper")

# ─────────────────────────────────────────────────────────────────────────────
#  Configuration
# ─────────────────────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS   = "localhost:9092,localhost:9093,localhost:9094"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
TARGET_TOPIC        = "kolkata-locations-raw"
CSV_PATH            = Path(__file__).parent / "india_locations_2k.csv"

# Log a progress line every N records
LOG_EVERY           = 100
# Call producer.poll() every N produces to drain delivery callbacks
POLL_EVERY          = 50
# producer.flush() timeout in seconds
FLUSH_TIMEOUT       = 120

# ─────────────────────────────────────────────────────────────────────────────
#  Avro Schema  (subject: india-locations-raw-value)
# ─────────────────────────────────────────────────────────────────────────────
LOCATION_SCHEMA_STR = json.dumps(
    {
        "type": "record",
        "name": "KolkataLocation",
        "namespace": "com.kolkata.locations",
        "doc": "A named location within Kolkata city",
        "fields": [
            {"name": "id",        "type": "int"},
            {"name": "name",      "type": "string"},
            {"name": "zone",      "type": "string"},
            {"name": "district",  "type": "string"},
            {"name": "pincode",   "type": "string"},
            {"name": "latitude",  "type": "double"},
            {"name": "longitude", "type": "double"},
            {
                "name": "landmark",
                "type": ["null", "string"],
                "default": None
            },
            {
                "name": "ts_epoch",
                "type": "long"
            }
        ]
    }
)


# ─────────────────────────────────────────────────────────────────────────────
#  CSV → DataFrame loader + type coercion
# ─────────────────────────────────────────────────────────────────────────────
def load_csv() -> pd.DataFrame:
    """
    Read the locations CSV and enforce column types required by the Avro schema.

    Schema contract
    ───────────────
      id        → int   (Avro int)
      name      → str
      zone      → str
      district  → str
      pincode   → str   (kept as string — preserves leading zeros if any)
      latitude  → float (Avro double)
      longitude → float (Avro double)
      landmark  → str | None  (Avro ["null", "string"])
      ts_epoch  → int   (Avro long)
    """
    log.info("[CSV]  Reading CSV from: %s", CSV_PATH)

    if not CSV_PATH.exists():
        log.error("[CSV]  File not found: %s", CSV_PATH)
        sys.exit(1)

    df = pd.read_csv(
        CSV_PATH,
        dtype={
            "id":        "int32",
            "name":      "str",
            "zone":      "str",
            "district":  "str",
            "pincode":   "str",     # keep as string — pincodes may have leading zeros
            "latitude":  "float64",
            "longitude": "float64",
            "landmark":  "str",     # normalised to None below
            "ts_epoch":  "int64",
        },
    )

    # Validate all expected columns are present
    required_cols = {"id", "name", "zone", "district", "pincode",
                     "latitude", "longitude", "landmark", "ts_epoch"}
    missing = required_cols - set(df.columns)
    if missing:
        log.error("[CSV]  Missing columns: %s", missing)
        sys.exit(1)

    # Normalise landmark: blank strings / NaN → Python None
    # Required because Avro union ["null", "string"] must receive None, not ""
    df["landmark"] = df["landmark"].where(
        df["landmark"].notna() & (df["landmark"].str.strip() != ""),
        other=None,
    )

    log.info(
        "[CSV]  Loaded %d rows × %d columns | sample districts: %s",
        len(df), len(df.columns),
        sorted(df["district"].unique().tolist())[:8],
    )
    return df


# ─────────────────────────────────────────────────────────────────────────────
#  DataFrame row → plain dict matching the Avro schema
# ─────────────────────────────────────────────────────────────────────────────
def row_to_avro_dict(row: pd.Series) -> Dict[str, Any]:
    return {
        "id":        int(row["id"]),
        "name":      str(row["name"]),
        "zone":      str(row["zone"]),
        "district":  str(row["district"]),
        "pincode":   str(row["pincode"]),
        "latitude":  float(row["latitude"]),
        "longitude": float(row["longitude"]),

        # blank / nan already normalized
        "landmark":  row["landmark"],

        # IMPORTANT:
        # CSV has values like 1751012946025.0
        # Convert safely to Avro long
        "ts_epoch":  int(float(row["ts_epoch"])),
    }


# ─────────────────────────────────────────────────────────────────────────────
#  Delivery Report Callback
# ─────────────────────────────────────────────────────────────────────────────
def delivery_report(err, msg):
    if err is not None:
        log.error(
            "❌ Delivery FAILED  | topic=%s partition=%s | %s",
            msg.topic(), msg.partition(), err,
        )
    else:
        log.debug(
            "✅ Delivered        | topic=%-28s partition=%d offset=%d key=%s",
            msg.topic(), msg.partition(), msg.offset(),
            msg.key().decode() if msg.key() else "None",
        )


# ─────────────────────────────────────────────────────────────────────────────
#  Schema Registry health-check
# ─────────────────────────────────────────────────────────────────────────────
def wait_for_schema_registry(retries: int = 10, backoff: int = 3) -> None:
    log.info("[INIT] Checking Schema Registry at %s …", SCHEMA_REGISTRY_URL)
    for attempt in range(1, retries + 1):
        try:
            resp = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=5)
            resp.raise_for_status()
            log.info("[INIT] Schema Registry is UP ✓  (subjects: %s)", resp.json())
            return
        except Exception as exc:
            log.warning("[INIT] SR not ready (attempt %d/%d): %s", attempt, retries, exc)
            time.sleep(backoff)
    log.error("[INIT] Schema Registry unreachable after %d attempts. Aborting.", retries)
    sys.exit(1)


# ─────────────────────────────────────────────────────────────────────────────
#  Main
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    log.info("=" * 70)
    log.info("  India Locations Dumper → Kafka (Avro)")
    log.info("  CSV     : %s", CSV_PATH)
    log.info("  Topic   : %s", TARGET_TOPIC)
    log.info("  Brokers : %s", BOOTSTRAP_SERVERS)
    log.info("  SR URL  : %s", SCHEMA_REGISTRY_URL)
    log.info("=" * 70)

    # ── 1. Load CSV into DataFrame ────────────────────────────────────────────
    df    = load_csv()
    total = len(df)

    # ── 2. Wait for Schema Registry ───────────────────────────────────────────
    wait_for_schema_registry()

    # ── 3. Schema Registry client ─────────────────────────────────────────────
    log.info("[SR]   Creating SchemaRegistryClient …")
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})

    # ── 4. Avro Serialiser ────────────────────────────────────────────────────
    log.info("[SR]   Registering / resolving schema for subject '%s-value' …", TARGET_TOPIC)
    avro_serializer = AvroSerializer(
        schema_registry_client=sr_client,
        schema_str=LOCATION_SCHEMA_STR,
        to_dict=lambda obj, ctx: obj,       # dict passthrough — no transformation needed
    )
    log.info("[SR]   AvroSerializer ready ✓")

    string_serializer = StringSerializer("utf_8")

    # ── 5. Kafka Producer ─────────────────────────────────────────────────────
    log.info("[PROD] Building Kafka Producer (bootstrap: %s) …", BOOTSTRAP_SERVERS)
    producer = Producer(
        {
            "bootstrap.servers":  BOOTSTRAP_SERVERS,
            "acks":               "all",        # wait for full ISR acknowledgement
            "enable.idempotence": True,         # exactly-once within producer session
            "retries":            10,
            "retry.backoff.ms":   500,
            "compression.type":   "snappy",
            "linger.ms":          10,           # batch window for 2k rows
            "batch.size":         65536,        # 64 KB per batch
        }
    )
    log.info("[PROD] Producer created ✓")

    # ── 6. Produce every DataFrame row ────────────────────────────────────────
    log.info("[PROD] Starting to produce %d records to topic '%s' …", total, TARGET_TOPIC)

    produced = 0
    failed   = 0
    start_ts = time.time()

    for idx, row in df.iterrows():
        record = row_to_avro_dict(row)
        # Message key: "<district>-<id>"  e.g. "Chennai-1", "Hyderabad-1666"
        key = f"{record['district']}-{record['id']}"

        # Progress log every LOG_EVERY records
        if produced % LOG_EVERY == 0:
            log.info(
                "[PROD] Progress %5d / %d | id=%-5d zone=%-8s district=%-22s name=%s",
                produced, total,
                record["id"], record["zone"], record["district"], record["name"],
            )

        try:
            producer.produce(
                topic=TARGET_TOPIC,
                key=string_serializer(key),
                value=avro_serializer(
                    record,
                    SerializationContext(TARGET_TOPIC, MessageField.VALUE),
                ),
                on_delivery=delivery_report,
            )
            produced += 1
        except Exception as exc:
            log.error(
                "[PROD] ❌ Failed to enqueue row idx=%d id=%d | %s",
                idx, record["id"], exc,
            )
            failed += 1

        # Drain delivery-report queue periodically (non-blocking)
        if produced % POLL_EVERY == 0:
            producer.poll(0)

    # ── 7. Flush ──────────────────────────────────────────────────────────────
    log.info(
        "[PROD] All %d records enqueued (%d failed). Flushing … (timeout=%ds)",
        produced, failed, FLUSH_TIMEOUT,
    )
    remaining = producer.flush(timeout=FLUSH_TIMEOUT)
    if remaining:
        log.warning("[PROD] ⚠️  %d message(s) still pending after flush timeout!", remaining)
    else:
        log.info("[PROD] Flush complete — all messages acknowledged ✓")

    elapsed = time.time() - start_ts

    # ── 8. Summary ────────────────────────────────────────────────────────────
    log.info("=" * 70)
    log.info("  SUMMARY")
    log.info("  Topic      : %s", TARGET_TOPIC)
    log.info("  CSV rows   : %d", total)
    log.info("  Produced ✅ : %d", produced)
    log.info("  Failed   ❌ : %d", failed)
    log.info("  Elapsed    : %.2f s  (%.0f rec/s)", elapsed, produced / max(elapsed, 0.001))
    log.info("=" * 70)


if __name__ == "__main__":
    main()