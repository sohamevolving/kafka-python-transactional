#!/usr/bin/env python3
"""
=============================================================================
 STEP 2 — Transactional Kafka Mirror  :  Topic 1  →  Topic 2
=============================================================================
 Reads Avro records from:
   Source Topic : kolkata-locations-raw   (Topic 1)
 Writes them transactionally to:
   Sink Topic   : kolkata-locations-mirror (Topic 2)

 Guarantees
 ─────────────────────────────────────────────────────────────────────────
  • Exactly-once semantics (EOS)
      – Transactional Producer  (transactional.id set)
      – Consumer read_committed isolation
      – send_offsets_to_transaction() commits consumer offsets atomically
        inside the producer transaction
  • Messages are either fully committed to Topic 2 AND offsets advanced on
    Topic 1, or neither — no partial writes.

 Dependencies:
   pip install confluent-kafka[avro] fastavro requests

 Run:
   python 02_transactional_mirror_topic1_to_topic2.py

 Stop:
   Ctrl-C  (the current transaction is aborted cleanly before exit)
=============================================================================
"""

import logging
import signal
import sys
import time
from typing import Dict

import requests
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringDeserializer,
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
        logging.FileHandler("mirror_topic2.log", mode="w"),
    ],
)
log = logging.getLogger("KolkataMirror")

# ─────────────────────────────────────────────────────────────────────────────
#  Configuration
# ─────────────────────────────────────────────────────────────────────────────
BOOTSTRAP_SERVERS      = "localhost:9092,localhost:9093,localhost:9094"
SCHEMA_REGISTRY_URL    = "http://localhost:8081"

SOURCE_TOPIC           = "kolkata-locations-raw"       # Topic 1  (source)
SINK_TOPIC             = "kolkata-locations-mirror"    # Topic 2  (destination)

CONSUMER_GROUP_ID      = "kolkata-mirror-consumer-group"
TRANSACTIONAL_ID       = "kolkata-mirror-txn-producer-001"

# How many messages to batch inside a single transaction
TRANSACTION_BATCH_SIZE = 10

# Max milliseconds to wait for a batch before committing a partial one
TRANSACTION_COMMIT_INTERVAL_MS = 5_000

# ─────────────────────────────────────────────────────────────────────────────
#  Avro Schema  (same schema as Topic 1; mirrored verbatim)
# ─────────────────────────────────────────────────────────────────────────────
import json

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
            {"name": "landmark",  "type": ["null", "string"], "default": None},
            {"name": "ts_epoch",  "type": "long"},
        ],
    }
)


# ─────────────────────────────────────────────────────────────────────────────
#  Graceful Shutdown Flag
# ─────────────────────────────────────────────────────────────────────────────
_running = True


def _handle_signal(sig, frame):  # noqa: ANN001
    global _running
    log.warning("[SIGNAL] Received signal %s — initiating graceful shutdown …", sig)
    _running = False


signal.signal(signal.SIGINT,  _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# ─────────────────────────────────────────────────────────────────────────────
#  Helper: wait for Schema Registry
# ─────────────────────────────────────────────────────────────────────────────
def _wait_for_schema_registry(url: str, max_attempts: int = 15) -> None:
    log.info("[INIT] Waiting for Schema Registry at %s …", url)
    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.get(f"{url}/subjects", timeout=5)
            resp.raise_for_status()
            log.info("[INIT] Schema Registry is UP ✓  (attempt %d)", attempt)
            return
        except Exception as exc:
            log.warning("[INIT] SR not ready (attempt %d/%d): %s",
                        attempt, max_attempts, exc)
            time.sleep(3)
    log.error("[INIT] Schema Registry unreachable. Aborting.")
    sys.exit(1)


# ─────────────────────────────────────────────────────────────────────────────
#  Build Consumer
# ─────────────────────────────────────────────────────────────────────────────
def _build_consumer(sr_client: SchemaRegistryClient) -> tuple:
    """Returns (consumer, avro_deserializer, string_deserializer)."""
    log.info("[CONSUMER] Building Kafka Consumer …")

    avro_deserializer   = AvroDeserializer(sr_client, LOCATION_SCHEMA_STR)
    string_deserializer = StringDeserializer("utf_8")

    consumer_conf = {
        "bootstrap.servers":  BOOTSTRAP_SERVERS,
        "group.id":           CONSUMER_GROUP_ID,
        "auto.offset.reset":  "earliest",

        # ── EOS: read only committed messages from Topic 1 ────────────────
        "isolation.level":    "read_committed",

        # ── Manual offset management — we commit inside the transaction ───
        "enable.auto.commit": False,

        # Session / heartbeat tuning
        "session.timeout.ms":           30_000,
        "heartbeat.interval.ms":         3_000,
        "max.poll.interval.ms":        300_000,
    }

    consumer = Consumer(consumer_conf)
    log.info("[CONSUMER] Consumer created ✓ (group=%s)", CONSUMER_GROUP_ID)
    return consumer, avro_deserializer, string_deserializer


# ─────────────────────────────────────────────────────────────────────────────
#  Build Transactional Producer
# ─────────────────────────────────────────────────────────────────────────────
def _build_txn_producer(sr_client: SchemaRegistryClient) -> tuple:
    """Returns (producer, avro_serializer, string_serializer)."""
    log.info("[PRODUCER] Building Transactional Kafka Producer …")

    avro_serializer   = AvroSerializer(sr_client, LOCATION_SCHEMA_STR, lambda o, c: o)
    string_serializer = StringSerializer("utf_8")

    producer_conf = {
        "bootstrap.servers":  BOOTSTRAP_SERVERS,

        # ── Exactly-once: transactional.id enables EOS ───────────────────
        "transactional.id":   TRANSACTIONAL_ID,

        # Idempotence is automatically enabled when transactional.id is set
        "enable.idempotence": True,
        "acks":               "all",

        "retries":            20,
        "retry.backoff.ms":   500,

        "compression.type":   "snappy",
        "linger.ms":          5,
        "batch.size":         32768,

        # Transaction timeout — keep longer than max poll interval
        "transaction.timeout.ms": 60_000,
    }

    producer = Producer(producer_conf)
    log.info("[PRODUCER] Initialising transactions on broker …")
    producer.init_transactions()
    log.info("[PRODUCER] Transactions initialised ✓ (transactional.id=%s)",
             TRANSACTIONAL_ID)
    return producer, avro_serializer, string_serializer


# ─────────────────────────────────────────────────────────────────────────────
#  Main Mirror Loop
# ─────────────────────────────────────────────────────────────────────────────
def main() -> None:
    log.info("=" * 70)
    log.info("  STEP 2 — Transactional Kafka Mirror")
    log.info("  Source : %s", SOURCE_TOPIC)
    log.info("  Sink   : %s", SINK_TOPIC)
    log.info("  EOS    : transactional.id=%s", TRANSACTIONAL_ID)
    log.info("=" * 70)

    _wait_for_schema_registry(SCHEMA_REGISTRY_URL)

    # ── Schema Registry client (shared) ─────────────────────────────────────
    log.info("[SR]   Connecting to Schema Registry …")
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    log.info("[SR]   SchemaRegistryClient created ✓")

    # ── Consumer ─────────────────────────────────────────────────────────────
    consumer, avro_deser, str_deser = _build_consumer(sr_client)

    log.info("[CONSUMER] Subscribing to topic '%s' …", SOURCE_TOPIC)
    consumer.subscribe([SOURCE_TOPIC])
    log.info("[CONSUMER] Subscribed ✓")

    # ── Transactional Producer ────────────────────────────────────────────────
    producer, avro_ser, str_ser = _build_txn_producer(sr_client)

    # ── Counters ──────────────────────────────────────────────────────────────
    total_consumed   = 0
    total_produced   = 0
    total_txn_ok     = 0
    total_txn_abort  = 0

    # ── Mirror Loop ───────────────────────────────────────────────────────────
    log.info("[MIRROR] Starting main mirror loop …")
    log.info("[MIRROR] Batch size=%d  Commit interval=%d ms",
             TRANSACTION_BATCH_SIZE, TRANSACTION_COMMIT_INTERVAL_MS)

    try:
        while _running:
            batch_messages   = []      # (msg_object, deserialized_value, key_str)
            batch_start_ms   = int(time.time() * 1000)

            # ── Gather a batch ────────────────────────────────────────────────
            log.info("[TXN]  Gathering next batch (max %d records, %d ms window) …",
                     TRANSACTION_BATCH_SIZE, TRANSACTION_COMMIT_INTERVAL_MS)

            while len(batch_messages) < TRANSACTION_BATCH_SIZE and _running:
                elapsed = int(time.time() * 1000) - batch_start_ms
                if elapsed >= TRANSACTION_COMMIT_INTERVAL_MS:
                    log.info("[TXN]  Commit interval elapsed (%d ms) — committing partial batch",
                             elapsed)
                    break

                poll_timeout = max(0.1, (TRANSACTION_COMMIT_INTERVAL_MS - elapsed) / 1000)
                msg = consumer.poll(timeout=poll_timeout)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        log.info("[CONSUMER] Reached end of partition %d @ offset %d",
                                 msg.partition(), msg.offset())
                        continue
                    else:
                        raise KafkaException(msg.error())

                # ── Deserialise ───────────────────────────────────────────────
                key_str = str_deser(msg.key()) if msg.key() else None
                value   = avro_deser(
                    msg.value(),
                    SerializationContext(SOURCE_TOPIC, MessageField.VALUE),
                )

                log.info(
                    "[CONSUMER] Consumed msg | topic=%s partition=%d offset=%d "
                    "key=%s id=%-3s zone=%-8s name=%s",
                    msg.topic(), msg.partition(), msg.offset(),
                    key_str,
                    value.get("id")   if value else "?",
                    value.get("zone") if value else "?",
                    value.get("name") if value else "?",
                )

                batch_messages.append((msg, value, key_str))
                total_consumed += 1

            # ── Skip empty batches ────────────────────────────────────────────
            if not batch_messages:
                if not _running:
                    break
                log.debug("[TXN]  Empty poll window — waiting …")
                time.sleep(0.5)
                continue

            # ══════════════════════════════════════════════════════════════════
            #  TRANSACTION  BEGIN
            # ══════════════════════════════════════════════════════════════════
            txn_id_label = (
                f"txn-{total_txn_ok + total_txn_abort + 1:05d}"
                f"  [{len(batch_messages)} records]"
            )
            log.info("[TXN]  ─── BEGIN TRANSACTION %s ───", txn_id_label)
            producer.begin_transaction()

            try:
                # ── Produce each message to sink topic ────────────────────────
                for msg_obj, value, key_str in batch_messages:
                    serialized_key   = str_ser(key_str) if key_str else None
                    serialized_value = avro_ser(
                        value,
                        SerializationContext(SINK_TOPIC, MessageField.VALUE),
                    )

                    log.info(
                        "[TXN]    Producing → %s | key=%s id=%-3s zone=%-8s name=%s",
                        SINK_TOPIC, key_str,
                        value.get("id")   if value else "?",
                        value.get("zone") if value else "?",
                        value.get("name") if value else "?",
                    )

                    producer.produce(
                        topic = SINK_TOPIC,
                        key   = serialized_key,
                        value = serialized_value,
                    )
                    total_produced += 1

                # ── Send consumer offsets to transaction ──────────────────────
                #    This atomically commits the offsets together with the
                #    produce — if the transaction aborts, offsets roll back too.
                log.info("[TXN]    Calling send_offsets_to_transaction …")
                consumer_positions: Dict[str, object] = {}
                for msg_obj, _, _ in batch_messages:
                    tp = msg_obj.topic_partition()
                    # Offset to commit = last consumed offset + 1
                    if tp not in consumer_positions or \
                            msg_obj.offset() + 1 > consumer_positions[tp].offset:
                        from confluent_kafka import TopicPartition
                        consumer_positions[tp] = TopicPartition(
                            tp.topic, tp.partition, msg_obj.offset() + 1
                        )

                offsets_to_commit = list(consumer_positions.values())
                log.info("[TXN]    Committing offsets atomically: %s",
                         [(o.topic, o.partition, o.offset) for o in offsets_to_commit])

                producer.send_offsets_to_transaction(
                    offsets_to_commit,
                    consumer.consumer_group_metadata(),
                )

                # ── Commit transaction ─────────────────────────────────────────
                log.info("[TXN]    Committing transaction …")
                producer.commit_transaction()
                total_txn_ok += 1
                log.info("[TXN]  ─── COMMITTED %s ✅ ───", txn_id_label)

            except KafkaException as kafka_exc:
                # ── Abort on any Kafka error ───────────────────────────────────
                log.error("[TXN]  KafkaException during transaction: %s", kafka_exc)
                log.warning("[TXN]  Aborting transaction %s …", txn_id_label)
                producer.abort_transaction()
                total_txn_abort += 1
                log.warning("[TXN]  ─── ABORTED %s ❌ ───", txn_id_label)
                time.sleep(1)   # Brief back-off before retry

            except Exception as exc:
                log.exception("[TXN]  Unexpected error: %s — aborting transaction", exc)
                try:
                    producer.abort_transaction()
                except Exception:
                    pass
                total_txn_abort += 1
                raise

    finally:
        # ── Cleanup ────────────────────────────────────────────────────────────
        log.info("[SHUTDOWN] Closing consumer …")
        consumer.close()
        log.info("[SHUTDOWN] Consumer closed ✓")

        log.info("[SHUTDOWN] Flushing producer …")
        producer.flush(timeout=30)
        log.info("[SHUTDOWN] Producer flushed ✓")

        log.info("=" * 70)
        log.info("  FINAL SUMMARY")
        log.info("  Source Topic  : %s", SOURCE_TOPIC)
        log.info("  Sink Topic    : %s", SINK_TOPIC)
        log.info("  Consumed msgs : %d", total_consumed)
        log.info("  Produced msgs : %d", total_produced)
        log.info("  Txn Committed : %d ✅", total_txn_ok)
        log.info("  Txn Aborted   : %d ❌", total_txn_abort)
        log.info("=" * 70)


if __name__ == "__main__":
    main()