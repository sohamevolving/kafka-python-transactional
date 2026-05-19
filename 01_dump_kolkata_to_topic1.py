#!/usr/bin/env python3
"""
=============================================================================
 STEP 1 — Kolkata Locations → Kafka Topic 1  (Avro, Schema Registry)
=============================================================================
 Produces ALL Kolkata locations (North + South) as Avro records into:
   Topic : kolkata-locations-raw   (Topic 1)
   SR    : http://localhost:8081

 Dependencies:
   pip install confluent-kafka[avro] fastavro requests

 Run:
   python 01_dump_kolkata_to_topic1.py
=============================================================================
"""

import json
import logging
import struct
import sys
import time
from typing import Any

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
        logging.FileHandler("dump_topic1.log", mode="w"),
    ],
)
log = logging.getLogger("KolkataDumper")

# ─────────────────────────────────────────────────────────────────────────────
#  Configuration
# ─────────────────────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
SCHEMA_REGISTRY_URL = "http://localhost:8081"
SOURCE_TOPIC = "kolkata-locations-raw"   # Topic 1

# ─────────────────────────────────────────────────────────────────────────────
#  Avro Schema  (registered under subject: kolkata-locations-raw-value)
# ─────────────────────────────────────────────────────────────────────────────
LOCATION_SCHEMA_STR = json.dumps(
    {
        "type": "record",
        "name": "KolkataLocation",
        "namespace": "com.kolkata.locations",
        "doc": "A named location within Kolkata city",
        "fields": [
            {"name": "id",         "type": "int",    "doc": "Unique location ID"},
            {"name": "name",       "type": "string", "doc": "Location / neighbourhood name"},
            {"name": "zone",       "type": "string", "doc": "North / South / Central / East / West"},
            {"name": "district",   "type": "string", "doc": "Sub-district / borough"},
            {"name": "pincode",    "type": "string", "doc": "6-digit postal code"},
            {"name": "latitude",   "type": "double", "doc": "GPS latitude"},
            {"name": "longitude",  "type": "double", "doc": "GPS longitude"},
            {"name": "landmark",   "type": ["null", "string"], "default": None,
             "doc": "Notable nearby landmark"},
            {"name": "ts_epoch",   "type": "long",   "doc": "Event timestamp (epoch ms)"},
        ],
    }
)

# ─────────────────────────────────────────────────────────────────────────────
#  Kolkata Locations Data
#  (North Kolkata + South Kolkata + Central + East + West)
# ─────────────────────────────────────────────────────────────────────────────
KOLKATA_LOCATIONS = [
    # ── North Kolkata ──────────────────────────────────────────────────────
    {"id": 1,  "name": "Shyambazar",        "zone": "North", "district": "North Kolkata",  "pincode": "700004", "latitude": 22.6093, "longitude": 88.3709, "landmark": "Shyambazar Five-Point Crossing"},
    {"id": 2,  "name": "Belgachia",         "zone": "North", "district": "North Kolkata",  "pincode": "700037", "latitude": 22.6048, "longitude": 88.3668, "landmark": "Belgachia Metro Station"},
    {"id": 3,  "name": "Shobhabazar",       "zone": "North", "district": "North Kolkata",  "pincode": "700005", "latitude": 22.5965, "longitude": 88.3631, "landmark": "Shobhabazar Rajbari"},
    {"id": 4,  "name": "Baranagar",         "zone": "North", "district": "North 24 Parganas", "pincode": "700036", "latitude": 22.6433, "longitude": 88.3762, "landmark": "Baranagar Municipality"},
    {"id": 5,  "name": "Dum Dum",           "zone": "North", "district": "North 24 Parganas", "pincode": "700028", "latitude": 22.6547, "longitude": 88.3954, "landmark": "Netaji Subhas Chandra Bose Airport"},
    {"id": 6,  "name": "Dunlop",            "zone": "North", "district": "North Kolkata",  "pincode": "700058", "latitude": 22.6377, "longitude": 88.3694, "landmark": "Dunlop Bridge"},
    {"id": 7,  "name": "Sinthi",            "zone": "North", "district": "North Kolkata",  "pincode": "700050", "latitude": 22.6238, "longitude": 88.3771, "landmark": "Sinthi More"},
    {"id": 8,  "name": "Ultadanga",         "zone": "North", "district": "North Kolkata",  "pincode": "700067", "latitude": 22.5948, "longitude": 88.3913, "landmark": "Ultadanga Metro Station"},
    {"id": 9,  "name": "Nager Bazar",       "zone": "North", "district": "North Kolkata",  "pincode": "700028", "latitude": 22.6410, "longitude": 88.3991, "landmark": "Nager Bazar Market"},
    {"id": 10, "name": "Kumartuli",         "zone": "North", "district": "North Kolkata",  "pincode": "700005", "latitude": 22.5998, "longitude": 88.3582, "landmark": "Kumartuli Idol-Makers Quarter"},
    {"id": 11, "name": "Jorasanko",         "zone": "North", "district": "North Kolkata",  "pincode": "700007", "latitude": 22.5880, "longitude": 88.3612, "landmark": "Jorasanko Thakur Bari (Tagore House)"},
    {"id": 12, "name": "Girish Park",       "zone": "North", "district": "North Kolkata",  "pincode": "700007", "latitude": 22.5917, "longitude": 88.3674, "landmark": "Girish Park Metro Station"},
    {"id": 13, "name": "Hatibagan",         "zone": "North", "district": "North Kolkata",  "pincode": "700006", "latitude": 22.5935, "longitude": 88.3714, "landmark": "Hatibagan Market"},
    {"id": 14, "name": "Maniktala",         "zone": "North", "district": "North Kolkata",  "pincode": "700054", "latitude": 22.5886, "longitude": 88.3818, "landmark": "Maniktala Market"},
    {"id": 15, "name": "Lake Town",         "zone": "North", "district": "North 24 Parganas", "pincode": "700089", "latitude": 22.6101, "longitude": 88.4018, "landmark": "Lake Town Block A-B-C"},
    {"id": 16, "name": "Bidhan Nagar (Salt Lake)", "zone": "North", "district": "North 24 Parganas", "pincode": "700091", "latitude": 22.5775, "longitude": 88.4312, "landmark": "Eco Park"},
    {"id": 17, "name": "Sinthee",           "zone": "North", "district": "North Kolkata",  "pincode": "700050", "latitude": 22.6215, "longitude": 88.3808, "landmark": "Sinthee Christian Cemetery"},
    {"id": 18, "name": "Cossipore",         "zone": "North", "district": "North Kolkata",  "pincode": "700002", "latitude": 22.6159, "longitude": 88.3648, "landmark": "Cossipore Gun & Shell Factory"},
    {"id": 19, "name": "Chitpur",           "zone": "North", "district": "North Kolkata",  "pincode": "700002", "latitude": 22.5984, "longitude": 88.3567, "landmark": "Chitpur Road"},
    {"id": 20, "name": "Bagbazar",          "zone": "North", "district": "North Kolkata",  "pincode": "700003", "latitude": 22.5960, "longitude": 88.3604, "landmark": "Bagbazar Sarbojanin Durgotsav"},

    # ── South Kolkata ──────────────────────────────────────────────────────
    {"id": 21, "name": "Ballygunge",        "zone": "South", "district": "South Kolkata",  "pincode": "700019", "latitude": 22.5253, "longitude": 88.3655, "landmark": "Ballygunge Phari"},
    {"id": 22, "name": "Alipore",           "zone": "South", "district": "South Kolkata",  "pincode": "700027", "latitude": 22.5331, "longitude": 88.3348, "landmark": "Alipore Zoo"},
    {"id": 23, "name": "Behala",            "zone": "South", "district": "South 24 Parganas", "pincode": "700034", "latitude": 22.4990, "longitude": 88.3070, "landmark": "Behala Chowrasta"},
    {"id": 24, "name": "Tollygunge",        "zone": "South", "district": "South Kolkata",  "pincode": "700033", "latitude": 22.5006, "longitude": 88.3469, "landmark": "Tollygunge Metro Station"},
    {"id": 25, "name": "Jadavpur",          "zone": "South", "district": "South Kolkata",  "pincode": "700032", "latitude": 22.4975, "longitude": 88.3696, "landmark": "Jadavpur University"},
    {"id": 26, "name": "Garia",             "zone": "South", "district": "South 24 Parganas", "pincode": "700084", "latitude": 22.4631, "longitude": 88.3876, "landmark": "Garia Metro Station"},
    {"id": 27, "name": "Dhakuria",          "zone": "South", "district": "South Kolkata",  "pincode": "700031", "latitude": 22.5107, "longitude": 88.3660, "landmark": "Dhakuria Lake"},
    {"id": 28, "name": "Regent Park",       "zone": "South", "district": "South Kolkata",  "pincode": "700040", "latitude": 22.4924, "longitude": 88.3787, "landmark": "Regent Park Housing"},
    {"id": 29, "name": "Narendrapur",       "zone": "South", "district": "South 24 Parganas", "pincode": "700103", "latitude": 22.4267, "longitude": 88.3970, "landmark": "Ramakrishna Mission Narendrapur"},
    {"id": 30, "name": "Baruipur",          "zone": "South", "district": "South 24 Parganas", "pincode": "743610", "latitude": 22.3592, "longitude": 88.4309, "landmark": "Baruipur Junction"},
    {"id": 31, "name": "New Alipore",       "zone": "South", "district": "South Kolkata",  "pincode": "700053", "latitude": 22.5154, "longitude": 88.3282, "landmark": "New Alipore Bus Depot"},
    {"id": 32, "name": "Kasba",             "zone": "South", "district": "South Kolkata",  "pincode": "700042", "latitude": 22.5166, "longitude": 88.3907, "landmark": "Kasba Industrial Estate"},
    {"id": 33, "name": "Netaji Nagar",      "zone": "South", "district": "South Kolkata",  "pincode": "700092", "latitude": 22.5017, "longitude": 88.3272, "landmark": "Netaji Nagar Colony"},
    {"id": 34, "name": "Mukundapur",        "zone": "South", "district": "South 24 Parganas", "pincode": "700099", "latitude": 22.4798, "longitude": 88.4098, "landmark": "Mukundapur Metro Station"},
    {"id": 35, "name": "Sonarpur",          "zone": "South", "district": "South 24 Parganas", "pincode": "700150", "latitude": 22.4319, "longitude": 88.4218, "landmark": "Sonarpur Junction Railway Station"},
    {"id": 36, "name": "Patuli",            "zone": "South", "district": "South 24 Parganas", "pincode": "700094", "latitude": 22.4792, "longitude": 88.3979, "landmark": "Patuli Floating Market"},
    {"id": 37, "name": "Rabindra Sarobar",  "zone": "South", "district": "South Kolkata",  "pincode": "700029", "latitude": 22.5100, "longitude": 88.3551, "landmark": "Rabindra Sarobar Lake"},
    {"id": 38, "name": "Lansdowne",         "zone": "South", "district": "South Kolkata",  "pincode": "700029", "latitude": 22.5227, "longitude": 88.3512, "landmark": "Lansdowne Market"},
    {"id": 39, "name": "Chetla",            "zone": "South", "district": "South Kolkata",  "pincode": "700027", "latitude": 22.5259, "longitude": 88.3399, "landmark": "Chetla Agrani Club"},
    {"id": 40, "name": "Kalighat",          "zone": "South", "district": "South Kolkata",  "pincode": "700026", "latitude": 22.5200, "longitude": 88.3434, "landmark": "Kalighat Kali Temple"},

    # ── Central Kolkata ────────────────────────────────────────────────────
    {"id": 41, "name": "Esplanade",         "zone": "Central", "district": "Central Kolkata", "pincode": "700001", "latitude": 22.5627, "longitude": 88.3500, "landmark": "Esplanade Metro Station"},
    {"id": 42, "name": "BBD Bagh",          "zone": "Central", "district": "Central Kolkata", "pincode": "700001", "latitude": 22.5691, "longitude": 88.3476, "landmark": "Writers' Building"},
    {"id": 43, "name": "Bowbazar",          "zone": "Central", "district": "Central Kolkata", "pincode": "700012", "latitude": 22.5703, "longitude": 88.3644, "landmark": "Bowbazar Jewellery Market"},
    {"id": 44, "name": "Park Street",       "zone": "Central", "district": "Central Kolkata", "pincode": "700016", "latitude": 22.5519, "longitude": 88.3518, "landmark": "Park Street Restaurant Row"},
    {"id": 45, "name": "Dharmatala",        "zone": "Central", "district": "Central Kolkata", "pincode": "700013", "latitude": 22.5600, "longitude": 88.3480, "landmark": "New Market (Hogg Market)"},

    # ── East Kolkata ───────────────────────────────────────────────────────
    {"id": 46, "name": "Phoolbagan",        "zone": "East",  "district": "East Kolkata",   "pincode": "700054", "latitude": 22.5789, "longitude": 88.3950, "landmark": "Phoolbagan Metro Station"},
    {"id": 47, "name": "Kankurgachi",       "zone": "East",  "district": "East Kolkata",   "pincode": "700054", "latitude": 22.5785, "longitude": 88.3876, "landmark": "Kankurgachi Park"},
    {"id": 48, "name": "Sealdah",           "zone": "East",  "district": "Central Kolkata","pincode": "700014", "latitude": 22.5656, "longitude": 88.3697, "landmark": "Sealdah Railway Station"},
    {"id": 49, "name": "Topsia",            "zone": "East",  "district": "East Kolkata",   "pincode": "700046", "latitude": 22.5380, "longitude": 88.3985, "landmark": "Topsia Road"},
    {"id": 50, "name": "Rajarhat",          "zone": "East",  "district": "North 24 Parganas","pincode": "700136","latitude": 22.5988, "longitude": 88.4788, "landmark": "New Town Action Area"},

    # ── West Kolkata (Howrah-adjacent) ─────────────────────────────────────
    {"id": 51, "name": "Garden Reach",      "zone": "West",  "district": "South Kolkata",  "pincode": "700024", "latitude": 22.5329, "longitude": 88.2999, "landmark": "Garden Reach Shipbuilders"},
    {"id": 52, "name": "Metiabruz",         "zone": "West",  "district": "South Kolkata",  "pincode": "700024", "latitude": 22.5272, "longitude": 88.2938, "landmark": "Metiabruz Imambara"},
    {"id": 53, "name": "Kidderpore",        "zone": "West",  "district": "South Kolkata",  "pincode": "700023", "latitude": 22.5322, "longitude": 88.3165, "landmark": "Kidderpore Docks"},
    {"id": 54, "name": "Watgunge",          "zone": "West",  "district": "South Kolkata",  "pincode": "700023", "latitude": 22.5287, "longitude": 88.3213, "landmark": "Watgunge Crossing"},
    {"id": 55, "name": "Taratala",          "zone": "West",  "district": "South Kolkata",  "pincode": "700088", "latitude": 22.5124, "longitude": 88.3077, "landmark": "Taratala Road Industrial Belt"},
]


# ─────────────────────────────────────────────────────────────────────────────
#  Delivery Report Callback
# ─────────────────────────────────────────────────────────────────────────────
def delivery_report(err, msg):
    if err is not None:
        log.error("❌ Delivery FAILED | topic=%s partition=%s | %s",
                  msg.topic(), msg.partition(), err)
    else:
        log.info(
            "✅ Delivered        | topic=%-30s partition=%d offset=%d key=%s",
            msg.topic(), msg.partition(), msg.offset(),
            msg.key().decode() if msg.key() else "None",
        )


# ─────────────────────────────────────────────────────────────────────────────
#  Main
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    log.info("=" * 70)
    log.info("  STEP 1 — Kolkata Location Dumper → Topic 1")
    log.info("=" * 70)

    # ── 1. Wait for Schema Registry ──────────────────────────────────────────
    log.info("[INIT] Checking Schema Registry at %s …", SCHEMA_REGISTRY_URL)
    for attempt in range(1, 11):
        try:
            resp = requests.get(f"{SCHEMA_REGISTRY_URL}/subjects", timeout=5)
            resp.raise_for_status()
            log.info("[INIT] Schema Registry is UP ✓  (subjects: %s)", resp.json())
            break
        except Exception as exc:
            log.warning("[INIT] SR not ready (attempt %d/10): %s", attempt, exc)
            time.sleep(3)
    else:
        log.error("[INIT] Schema Registry unreachable after 10 attempts. Aborting.")
        sys.exit(1)

    # ── 2. Build SchemaRegistryClient ────────────────────────────────────────
    log.info("[SR]   Connecting to Schema Registry …")
    sr_conf = {"url": SCHEMA_REGISTRY_URL}
    schema_registry_client = SchemaRegistryClient(sr_conf)
    log.info("[SR]   SchemaRegistryClient created ✓")

    # ── 3. Create AvroSerializer ─────────────────────────────────────────────
    log.info("[SR]   Registering / fetching Avro schema for subject '%s-value' …",
             SOURCE_TOPIC)
    avro_serializer = AvroSerializer(
        schema_registry_client,
        LOCATION_SCHEMA_STR,
        lambda obj, ctx: obj,          # passthrough (dict → Avro)
    )
    log.info("[SR]   AvroSerializer ready ✓")

    string_serializer = StringSerializer("utf_8")

    # ── 4. Build Producer ────────────────────────────────────────────────────
    log.info("[PROD] Building Kafka Producer (bootstrap: %s) …", BOOTSTRAP_SERVERS)
    producer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "acks": "all",                 # wait for all ISR replicas
        "enable.idempotence": True,    # exactly-once within producer session
        "retries": 10,
        "retry.backoff.ms": 500,
        "compression.type": "snappy",
        "linger.ms": 5,
        "batch.size": 32768,
    }
    producer = Producer(producer_conf)
    log.info("[PROD] Producer created ✓")

    # ── 5. Produce all locations ──────────────────────────────────────────────
    log.info("[PROD] Starting to produce %d Kolkata location records to topic '%s' …",
             len(KOLKATA_LOCATIONS), SOURCE_TOPIC)

    produced = 0
    failed = 0
    ts_now = int(time.time() * 1000)

    for loc in KOLKATA_LOCATIONS:
        record = {**loc, "ts_epoch": ts_now}
        key    = f"kolkata-loc-{loc['id']}"

        log.info(
            "[PROD] Producing record %02d/%02d | id=%-3d zone=%-8s name=%s",
            loc["id"], len(KOLKATA_LOCATIONS), loc["id"], loc["zone"], loc["name"],
        )

        try:
            producer.produce(
                topic   = SOURCE_TOPIC,
                key     = string_serializer(key),
                value   = avro_serializer(
                    record,
                    SerializationContext(SOURCE_TOPIC, MessageField.VALUE),
                ),
                on_delivery = delivery_report,
            )
            produced += 1
        except Exception as exc:
            log.error("[PROD] Failed to enqueue record %d: %s", loc["id"], exc)
            failed += 1

        # Poll delivery reports periodically
        producer.poll(0)

    # ── 6. Flush ──────────────────────────────────────────────────────────────
    log.info("[PROD] All %d records enqueued. Flushing … (waiting for brokers)", produced)
    remaining = producer.flush(timeout=60)
    if remaining:
        log.warning("[PROD] %d messages still pending after flush timeout!", remaining)
    else:
        log.info("[PROD] Flush complete — all messages acknowledged ✓")

    # ── 7. Summary ────────────────────────────────────────────────────────────
    log.info("=" * 70)
    log.info("  SUMMARY")
    log.info("  Topic   : %s", SOURCE_TOPIC)
    log.info("  Produced: %d ✅   Failed: %d ❌", produced, failed)
    log.info("=" * 70)


if __name__ == "__main__":
    main()