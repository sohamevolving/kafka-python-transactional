#!/usr/bin/env python3
"""
+----------+              +-------------------------+              +------------------------+

|          |              |       Transaction       |              |  __transaction_state   |
| Producer |              |       Coordinator       |              |         Topic          |
+----+-----+              +------------+------------+              +-----------+------------+

     |                                 |                                       |
     | (1) InitProducerId              |                                       |
     |-------------------------------->|                                       |
     |                                 | (2) Log: Empty / Ongoing              |
     |                                 |-------------------------------------->|
     |                                 |                                       |
     | (3) AddPartitionsToTxnRequest   |                                       |
     |-------------------------------->|                                       |
     |                                 | (4) Log: Partitions Added             |
     |                                 |-------------------------------------->|
     |                                 |                                       |
     | (5) Produce Request             |                                       |
     |---------------------------------+------------------------------------> [ Kafka Topic Partitions ]

     |                                 |                                       |
     | (6) EndTxnRequest (Commit/Abort)|                                       |
     |-------------------------------->|                                       |
     |                                 | (7) Log: Prepare Commit/Abort         |
     |                                 |-------------------------------------->|
     |                                 |                                       |
     |                                 | (8) Write Control Markers             |
     |                                 |------------------------------------> [ Kafka Topic Partitions ]
     |                                 |                                       |
     |                                 | (9) Write Offsets Control Marker      |
     |                                 |------------------------------------> [ __consumer_offsets ]
     |                                 |                                       |
     |                                 | (10) Log: Complete Commit/Abort       |
     |                                 |-------------------------------------->|
     v                                 v                                       v


=============================================================================
 STEP 2 -- Transactional Kafka Mirror  :  Topic 1  ->  Topic 2
=============================================================================
 Reads Avro records from:
   Source Topic : kolkata-locations-raw    (Topic 1)
 Writes them transactionally to:
   Sink Topic   : kolkata-locations-mirror (Topic 2)

 Guarantees
 -------------------------------------------------------------------------
  * Exactly-once semantics (EOS)
      - Transactional Producer  (transactional.id set)
      - Consumer read_committed isolation
      - send_offsets_to_transaction() commits consumer offsets atomically
        inside the producer transaction
  * Messages are either fully committed to Topic 2 AND offsets advanced on
    Topic 1, or neither -- no partial writes.

 Transactional ID Strategy
 -------------------------------------------------------------------------
  * ID is derived from the ACTUAL partitions Kafka assigns to this consumer
    via the rebalance listener (on_assign callback).
  * Format:  kolkata-mirror-raw-p<N>.p<M>...
    e.g.     kolkata-mirror-raw-p0.p1   (if assigned partitions 0 and 1)
  * This ID is STABLE across restarts as long as Kafka reassigns the same
    partitions -- enabling proper zombie fencing.
  * On rebalance (partition revoke + reassign), the producer is cleanly
    torn down and rebuilt with the new partition-scoped ID.

 Fixes applied
 -------------------------------------------------------------------------
  * BUG 1 (AttributeError): confluent_kafka.cimpl.Message has no
    .topic_partition() method.  Fixed by using .topic(), .partition(),
    and .offset() individually; the offset-tracking dict is keyed on
    (topic, partition) tuples instead.

  * BUG 2 (COORDINATOR_LOAD_IN_PROGRESS / KafkaException on startup):
    init_transactions() was called inside on_assign(), which runs on the
    consumer poll thread.  When the Transaction Coordinator broker is still
    loading its __transaction_state log (common on fresh cluster start or
    broker restart), the blocking init_transactions() RPC exhausts its
    internal deadline and raises KafkaException right through consumer.poll(),
    crashing the process.

    Fix -- two-part:
      1. on_assign() now only RECORDS the assigned partitions in
         producer_state["pending_partitions"]; it does NOT call
         init_transactions() or build a Producer at all.
      2. The main loop detects pending_partitions, then calls
         _build_txn_producer_with_retry(), which retries the
         init_transactions() call (with configurable back-off) for
         COORDINATOR_LOAD_IN_PROGRESS and COORDINATOR_NOT_AVAILABLE --
         the two transient errors that occur during coordinator warm-up.
         All other KafkaExceptions are re-raised immediately.

 Running outside Docker
 -------------------------------------------------------------------------
  Bootstrap  : localhost:9092,localhost:9093,localhost:9094  (EXTERNAL)
  Schema Reg : http://localhost:8081

 Dependencies:
   pip install confluent-kafka[avro] fastavro requests

 Run (3 terminals, same command -- Kafka handles partition split):
   python 02_transactional_mirror_topic1_to_topic2.py

 Stop:
   Ctrl-C  (current transaction is aborted cleanly before exit)
=============================================================================
"""

import io
import json
import logging
import signal
import sys
import time
from typing import Dict, List, Optional

import requests
from confluent_kafka import (
    Consumer,
    KafkaError,
    KafkaException,
    Producer,
    TopicPartition,
)
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import (
    MessageField,
    SerializationContext,
    StringDeserializer,
    StringSerializer,
)

# -----------------------------------------------------------------------------
#  Logging
#  StreamHandler is wrapped with utf-8 to avoid UnicodeEncodeError on Windows
#  consoles that default to cp1252 (which cannot encode the pipe character).
# -----------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(name)s  |  %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
    handlers=[
        logging.StreamHandler(io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")),
        logging.FileHandler("mirror_topic2.log", mode="w", encoding="utf-8"),
    ],
)
log = logging.getLogger("KolkataMirror")

# -----------------------------------------------------------------------------
#  Configuration
#  Running OUTSIDE Docker -> EXTERNAL listeners (localhost + host ports)
#
#  docker-compose port map:
#    kafka-1  EXTERNAL -> localhost:9092
#    kafka-2  EXTERNAL -> localhost:9093
#    kafka-3  EXTERNAL -> localhost:9094
#    schema-registry-1  -> localhost:8081
# -----------------------------------------------------------------------------
BOOTSTRAP_SERVERS = "localhost:9092,localhost:9093,localhost:9094"
SCHEMA_REGISTRY_URL = "http://localhost:8081"

SOURCE_TOPIC = "kolkata-locations-raw"       # Topic 1  (source)
SINK_TOPIC = "kolkata-locations-mirror"      # Topic 2  (destination)

# All 3 instances share the same group -> Kafka splits partitions across them
CONSUMER_GROUP_ID = "kolkata-mirror-consumer-group"

# Transactional ID prefix -- suffix is built from assigned partition numbers
# after Kafka rebalance. Set in MirrorRebalanceListener.on_assign().
TXN_ID_PREFIX = "kolkata-mirror-raw"

# How many messages to batch inside a single transaction
TRANSACTION_BATCH_SIZE = 10

# Max milliseconds to wait for a batch before committing a partial one
TRANSACTION_COMMIT_INTERVAL_MS = 5_000

# -----------------------------------------------------------------------------
#  Retry tuning for init_transactions()
#  The Transaction Coordinator may be loading its __transaction_state log on
#  cluster/broker startup.  These two constants control how long we wait.
# -----------------------------------------------------------------------------
TXN_INIT_MAX_ATTEMPTS = 15    # total attempts before giving up
TXN_INIT_BACKOFF_S    = 3.0   # seconds between attempts

# -----------------------------------------------------------------------------
#  Avro Schema  (same schema as Topic 1; mirrored verbatim)
# -----------------------------------------------------------------------------
LOCATION_SCHEMA_STR = json.dumps(
    {
        "type": "record",
        "name": "KolkataLocation",
        "namespace": "com.kolkata.locations",
        "doc": "A named location within Kolkata city",
        "fields": [
            {"name": "id", "type": "int"},
            {"name": "name", "type": "string"},
            {"name": "zone", "type": "string"},
            {"name": "district", "type": "string"},
            {"name": "pincode", "type": "string"},
            {"name": "latitude", "type": "double"},
            {"name": "longitude", "type": "double"},
            {"name": "landmark", "type": ["null", "string"], "default": None},
            {"name": "ts_epoch", "type": "long"},
        ],
    }
)

# -----------------------------------------------------------------------------
#  Graceful Shutdown
# -----------------------------------------------------------------------------
_running = True


def _handle_signal(sig, frame):  # noqa: ANN001
    global _running
    log.warning("[SIGNAL] Received signal %s -- initiating graceful shutdown ...", sig)
    _running = False


signal.signal(signal.SIGINT, _handle_signal)
signal.signal(signal.SIGTERM, _handle_signal)


# -----------------------------------------------------------------------------
#  Helper: build stable transactional.id from partition list
# -----------------------------------------------------------------------------
def _build_transactional_id(partitions: List[TopicPartition]) -> str:
    """
    Derives a stable, deterministic transactional.id from assigned partitions.

    Examples:
      [P0, P1]  ->  'kolkata-mirror-raw-p0.p1'
      [P2, P3]  ->  'kolkata-mirror-raw-p2.p3'
      [P4, P5]  ->  'kolkata-mirror-raw-p4.p5'

    Why this is stable:
      * cooperative-sticky assignor tends to reassign same partitions to
        the same consumer instance on clean restarts.
      * Same partitions -> same ID -> broker fences the zombie from the
        previous run of this instance.
      * If partitions shift (e.g. scale-out), new ID correctly scopes
        the producer to the new partition set.
    """
    part_suffix = ".".join(
        f"p{tp.partition}"
        for tp in sorted(partitions, key=lambda x: x.partition)
    )
    return f"{TXN_ID_PREFIX}-{part_suffix}"


# -----------------------------------------------------------------------------
#  Helper: wait for Schema Registry
# -----------------------------------------------------------------------------
def _wait_for_schema_registry(url: str, max_attempts: int = 15) -> None:
    log.info("[INIT] Waiting for Schema Registry at %s ...", url)
    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.get(f"{url}/subjects", timeout=5)
            resp.raise_for_status()
            log.info("[INIT] Schema Registry is UP  (attempt %d)", attempt)
            return
        except Exception as exc:
            log.warning("[INIT] SR not ready (attempt %d/%d): %s",
                        attempt, max_attempts, exc)
            time.sleep(3)
    log.error("[INIT] Schema Registry unreachable. Aborting.")
    sys.exit(1)


# -----------------------------------------------------------------------------
#  Build Transactional Producer (low-level, single attempt)
# -----------------------------------------------------------------------------
def _build_txn_producer(
    sr_client: SchemaRegistryClient,
    transactional_id: str,
) -> tuple:
    """
    Creates a Producer, calls init_transactions() ONCE, and returns
    (producer, avro_serializer, string_serializer).

    Raises KafkaException on any broker-level failure -- callers that want
    retry behaviour should use _build_txn_producer_with_retry() instead.

    NOTE: Do NOT call this directly from a rebalance callback (on_assign /
    on_revoke).  Those callbacks run on the consumer poll thread and must
    return quickly.  A blocking init_transactions() that hits a coordinator
    that is still loading will raise KafkaException straight through
    consumer.poll(), crashing the process.  Use the deferred / retry
    pattern in the main loop instead.
    """
    log.info("[PRODUCER] Building Transactional Producer | txn.id='%s' ...",
             transactional_id)

    avro_serializer = AvroSerializer(sr_client, LOCATION_SCHEMA_STR, lambda o, c: o)
    string_serializer = StringSerializer("utf_8")

    producer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "transactional.id": transactional_id,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 20,
        "retry.backoff.ms": 500,
        "compression.type": "snappy",
        "linger.ms": 5,
        "batch.size": 32_768,
        # Must be longer than max.poll.interval.ms
        "transaction.timeout.ms": 60_000,
    }

    producer = Producer(producer_conf)
    log.info("[PRODUCER] Initialising transactions on broker ...")
    producer.init_transactions()
    log.info("[PRODUCER] Transactions initialised  txn.id='%s'", transactional_id)
    return producer, avro_serializer, string_serializer


# -----------------------------------------------------------------------------
#  Build Transactional Producer with retry  (FIX for BUG 2)
# -----------------------------------------------------------------------------
# Transient error codes that warrant a retry.
# COORDINATOR_LOAD_IN_PROGRESS  -- coordinator is replaying __transaction_state
# COORDINATOR_NOT_AVAILABLE     -- coordinator election not yet complete
# confluent-kafka's KafkaError constants are plain ints at the C level;
# kafka_err.code() also returns a plain int.  Coerce here so the `in` check
# works regardless of confluent-kafka version.
_RETRYABLE_TXN_INIT_CODES = frozenset([
    int(KafkaError.COORDINATOR_LOAD_IN_PROGRESS),
    int(KafkaError.COORDINATOR_NOT_AVAILABLE),
])


def _build_txn_producer_with_retry(
    sr_client: SchemaRegistryClient,
    transactional_id: str,
    max_attempts: int = TXN_INIT_MAX_ATTEMPTS,
    backoff_s: float = TXN_INIT_BACKOFF_S,
) -> tuple:
    """
    Wrapper around _build_txn_producer() that retries on transient
    coordinator errors (COORDINATOR_LOAD_IN_PROGRESS, COORDINATOR_NOT_AVAILABLE).

    These errors are normal on cluster start or after a broker restart:
    the Transaction Coordinator must finish replaying its __transaction_state
    log before it can issue a Producer ID.  rdkafka surfaces this as a
    KafkaException rather than retrying transparently forever, so we handle
    it here.

    All other KafkaExceptions are considered non-retryable and are re-raised
    immediately so the caller can take appropriate action.

    Returns:
        (producer, avro_serializer, string_serializer)  -- same as
        _build_txn_producer().

    Raises:
        KafkaException  -- non-retryable broker error.
        RuntimeError    -- max_attempts exhausted on a retryable error.
    """
    for attempt in range(1, max_attempts + 1):
        try:
            return _build_txn_producer(sr_client, transactional_id)

        except KafkaException as exc:
            kafka_err = exc.args[0]
            # kafka_err.code() returns a plain int in some confluent-kafka
            # builds (not an enum), so coerce to int before comparing and
            # avoid calling .name on it.
            err_code = int(kafka_err.code())
            if err_code in _RETRYABLE_TXN_INIT_CODES:
                log.warning(
                    "[PRODUCER] init_transactions attempt %d/%d failed "
                    "(code=%d: %s) -- retrying in %.1f s ...",
                    attempt, max_attempts,
                    err_code, kafka_err.str(),
                    backoff_s,
                )
                time.sleep(backoff_s)
            else:
                log.error(
                    "[PRODUCER] init_transactions failed with non-retryable "
                    "error on attempt %d/%d: %s",
                    attempt, max_attempts, exc,
                )
                raise  # non-retryable -- propagate immediately

    raise RuntimeError(
        f"Could not initialise transactions for txn.id='{transactional_id}' "
        f"after {max_attempts} attempts.  "
        f"Check broker health and __transaction_state replication."
    )


# -----------------------------------------------------------------------------
#  Rebalance Listener
#
#  FIX (BUG 2) -- producer creation is DEFERRED out of on_assign().
#
#  Previously on_assign() called _build_txn_producer() directly, which in
#  turn calls producer.init_transactions().  Because on_assign() runs on the
#  consumer poll thread, any exception raised inside it propagates out through
#  consumer.poll() and crashes the process.  When the Transaction Coordinator
#  is still loading (COORDINATOR_LOAD_IN_PROGRESS) this is exactly what
#  happened.
#
#  New contract:
#    on_assign  -> stores assigned TopicPartition list in
#                  producer_state["pending_partitions"] and clears the
#                  active producer.  Returns immediately -- no RPC.
#    on_revoke  -> aborts any in-flight transaction and clears the producer,
#                  exactly as before.
#
#  The main loop detects producer_state["pending_partitions"] != None and
#  calls _build_txn_producer_with_retry() there, safely outside the poll
#  thread, with full retry support.
# -----------------------------------------------------------------------------
class MirrorRebalanceListener:
    """
    on_assign  -> records pending partitions for deferred producer creation
    on_revoke  -> aborts in-flight txn and tears down producer

    Transactional ID per instance (6-partition topic, 3 instances):
      Instance-1 assigned [P0, P1]  ->  kolkata-mirror-raw-p0.p1
      Instance-2 assigned [P2, P3]  ->  kolkata-mirror-raw-p2.p3
      Instance-3 assigned [P4, P5]  ->  kolkata-mirror-raw-p4.p5

    Restart Instance-2:
      Kafka reassigns P2, P3 back to it (cooperative-sticky)
      -> same ID 'kolkata-mirror-raw-p2.p3'
      -> broker fences zombie from previous run
    """

    def __init__(self, sr_client: SchemaRegistryClient, state: dict):
        self._sr_client = sr_client
        self._state = state   # shared dict owned by main()

    def on_assign(self, consumer: Consumer, partitions: List[TopicPartition]) -> None:
        """
        Called by confluent-kafka on the poll thread when new partitions are
        assigned.  MUST return quickly -- no blocking RPCs here.

        Records the assigned partitions so the main loop can build the
        transactional producer outside the poll thread (with retry support).
        """
        assigned = [tp.partition for tp in partitions]
        log.info("[REBALANCE] -- on_assign ------------------------------------------")
        log.info("[REBALANCE] Assigned partitions : %s", assigned)

        # Abort and tear down any existing producer
        if self._state.get("producer") is not None:
            log.warning("[REBALANCE] Tearing down previous producer ...")
            try:
                self._state["producer"].abort_transaction()
            except Exception as exc:
                log.warning("[REBALANCE] abort_transaction (old producer): %s", exc)
            self._state["producer"] = None
            self._state["txn_id"] = None

        if not partitions:
            log.warning("[REBALANCE] No partitions assigned -- nothing to do.")
            self._state["pending_partitions"] = None
            return

        # Store pending partitions; main loop will build the producer safely.
        self._state["pending_partitions"] = partitions
        log.info(
            "[REBALANCE] Partitions recorded as pending -- "
            "producer will be built in main loop (deferred, with retry)."
        )
        log.info("[REBALANCE] -----------------------------------------------------------")

    def on_revoke(self, consumer: Consumer, partitions: List[TopicPartition]) -> None:
        revoked = [tp.partition for tp in partitions]
        log.warning("[REBALANCE] -- on_revoke ------------------------------------------")
        log.warning("[REBALANCE] Revoking partitions : %s", revoked)

        # Cancel any pending producer build that hasn't started yet
        self._state["pending_partitions"] = None

        if self._state.get("producer") is not None:
            log.warning("[REBALANCE] Aborting in-flight transaction before revoke ...")
            try:
                self._state["producer"].abort_transaction()
            except Exception as exc:
                log.warning("[REBALANCE] abort_transaction: %s", exc)
            self._state["producer"] = None
            self._state["txn_id"] = None

        log.warning("[REBALANCE] Producer torn down")
        log.warning("[REBALANCE] -----------------------------------------------------------")


# -----------------------------------------------------------------------------
#  Build Consumer
# -----------------------------------------------------------------------------
def _build_consumer(sr_client: SchemaRegistryClient) -> tuple:
    """Returns (consumer, avro_deserializer, string_deserializer)."""
    log.info("[CONSUMER] Building Kafka Consumer ...")

    avro_deserializer = AvroDeserializer(sr_client, LOCATION_SCHEMA_STR)
    string_deserializer = StringDeserializer("utf_8")

    consumer_conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": CONSUMER_GROUP_ID,
        "auto.offset.reset": "earliest",

        # EOS: read only committed messages from source topic
        "isolation.level": "read_committed",

        # Manual offset management -- committed atomically inside transaction
        "enable.auto.commit": False,

        # cooperative-sticky maximises partition stability across restarts
        # -> same consumer instance tends to get same partitions
        # -> same transactional.id -> proper zombie fencing
        "partition.assignment.strategy": "cooperative-sticky",

        "session.timeout.ms": 30_000,
        "heartbeat.interval.ms": 3_000,
        "max.poll.interval.ms": 300_000,
    }

    consumer = Consumer(consumer_conf)
    log.info("[CONSUMER] Consumer created  group='%s'", CONSUMER_GROUP_ID)
    return consumer, avro_deserializer, string_deserializer


# -----------------------------------------------------------------------------
#  Helper: build offset commit list from a completed batch
#
#  FIX (Bug 1): confluent_kafka.cimpl.Message has no .topic_partition() method.
#
#  The original code called msg_obj.topic_partition() which raises:
#    AttributeError: 'confluent_kafka.cimpl.Message' object has no
#    attribute 'topic_partition'
#
#  Correct approach: use .topic(), .partition(), and .offset() separately
#  and key the tracking dict on a plain (topic, partition) tuple.
#  The values remain proper TopicPartition objects as required by
#  send_offsets_to_transaction().
# -----------------------------------------------------------------------------
def _build_offsets_to_commit(
    batch_messages: list,
) -> List[TopicPartition]:
    """
    Scans the consumed batch and returns the highest next-offset per
    (topic, partition) pair as a list of TopicPartition objects suitable
    for send_offsets_to_transaction().

    Key change vs. original:
      BEFORE (broken):
        tp          = msg_obj.topic_partition()   # AttributeError
        next_offset = msg_obj.offset() + 1
        consumer_positions[tp] = TopicPartition(tp.topic, tp.partition, next_offset)

      AFTER (fixed):
        tp_key      = (msg_obj.topic(), msg_obj.partition())   # plain tuple
        next_offset = msg_obj.offset() + 1
        consumer_positions[tp_key] = TopicPartition(
            msg_obj.topic(), msg_obj.partition(), next_offset
        )
    """
    # Dict[(topic_str, partition_int), TopicPartition]
    consumer_positions: Dict[tuple, TopicPartition] = {}

    for msg_obj, _value, _key in batch_messages:
        # --- FIX: use individual accessors, NOT .topic_partition() ----------
        topic = msg_obj.topic()
        partition = msg_obj.partition()
        next_offset = msg_obj.offset() + 1
        tp_key = (topic, partition)
        # ---------------------------------------------------------------------

        # Keep only the highest offset seen per partition
        if tp_key not in consumer_positions or \
                next_offset > consumer_positions[tp_key].offset:
            consumer_positions[tp_key] = TopicPartition(topic, partition, next_offset)
        log.info(f"Topic Partitions are {consumer_positions[tp_key]}")

    return list(consumer_positions.values())


# -----------------------------------------------------------------------------
#  Main
# -----------------------------------------------------------------------------
def main() -> None:
    log.info("=" * 70)
    log.info("  STEP 2 -- Transactional Kafka Mirror")
    log.info("  Source          : %s", SOURCE_TOPIC)
    log.info("  Sink            : %s", SINK_TOPIC)
    log.info("  Bootstrap       : %s", BOOTSTRAP_SERVERS)
    log.info("  Schema Registry : %s", SCHEMA_REGISTRY_URL)
    log.info("  Consumer Group  : %s", CONSUMER_GROUP_ID)
    log.info("  Txn ID format   : %s-p<N>.<M>...  (assigned after rebalance)",
             TXN_ID_PREFIX)
    log.info("  Txn init retry  : max_attempts=%d  backoff=%.1f s",
             TXN_INIT_MAX_ATTEMPTS, TXN_INIT_BACKOFF_S)
    log.info("=" * 70)

    _wait_for_schema_registry(SCHEMA_REGISTRY_URL)

    # Schema Registry client
    log.info("[SR] Connecting to Schema Registry ...")
    sr_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    log.info("[SR] SchemaRegistryClient created")

    # Shared mutable state -- updated by rebalance listener and main loop.
    #
    # pending_partitions (NEW):
    #   Set by on_assign() to the newly assigned TopicPartition list.
    #   Main loop consumes this, builds the producer with retry, then clears it.
    #   None means no pending build is required.
    producer_state: dict = {
        "producer":           None,   # confluent_kafka.Producer | None
        "avro_ser":           None,   # AvroSerializer | None
        "str_ser":            None,   # StringSerializer | None
        "txn_id":             None,   # str | None  -- current transactional.id
        "pending_partitions": None,   # List[TopicPartition] | None  (deferred build)
    }

    # Consumer + rebalance listener
    consumer, avro_deser, str_deser = _build_consumer(sr_client)

    listener = MirrorRebalanceListener(sr_client, producer_state)

    log.info("[CONSUMER] Subscribing to '%s' with rebalance listener ...", SOURCE_TOPIC)
    consumer.subscribe(
        [SOURCE_TOPIC],
        on_assign=listener.on_assign,
        on_revoke=listener.on_revoke,
    )
    log.info("[CONSUMER] Subscribed  (waiting for partition assignment ...)")

    # Counters
    total_consumed = 0
    total_produced = 0
    total_txn_ok = 0
    total_txn_abort = 0

    log.info("[MIRROR] Starting main mirror loop ...")
    log.info("[MIRROR] Batch size=%d  Commit interval=%d ms",
             TRANSACTION_BATCH_SIZE, TRANSACTION_COMMIT_INTERVAL_MS)

    try:
        while _running:

            # ------------------------------------------------------------------
            #  Phase 1: handle deferred producer build triggered by on_assign()
            #
            #  on_assign() stores the assigned partitions in
            #  producer_state["pending_partitions"] and returns immediately
            #  (no blocking RPCs on the poll thread).
            #
            #  Here, in the main loop, we safely call
            #  _build_txn_producer_with_retry() which will block and retry
            #  until the Transaction Coordinator is ready.
            # ------------------------------------------------------------------
            if producer_state["pending_partitions"] is not None:
                pending = producer_state["pending_partitions"]
                txn_id = _build_transactional_id(pending)
                log.info(
                    "[MIRROR] Building producer for pending partitions %s "
                    "txn.id='%s' (with retry) ...",
                    [tp.partition for tp in pending], txn_id,
                )
                try:
                    producer, avro_ser, str_ser = _build_txn_producer_with_retry(
                        sr_client, txn_id
                    )
                    producer_state["producer"]           = producer
                    producer_state["avro_ser"]           = avro_ser
                    producer_state["str_ser"]            = str_ser
                    producer_state["txn_id"]             = txn_id
                    producer_state["pending_partitions"] = None  # consumed
                    log.info(
                        "[MIRROR] Producer ready  partitions=%s  txn.id='%s'",
                        [tp.partition for tp in pending], txn_id,
                    )
                except RuntimeError as exc:
                    # Exhausted all retries -- fatal; shut down cleanly.
                    log.error("[MIRROR] %s  Shutting down.", exc)
                    break
                continue  # re-enter loop to check _running before proceeding

            # ------------------------------------------------------------------
            #  Phase 2: wait for on_assign() to fire (no producer yet)
            # ------------------------------------------------------------------
            if producer_state["producer"] is None:
                log.debug("[MIRROR] Producer not ready -- polling for group assignment ...")
                consumer.poll(timeout=1.0)   # triggers on_assign -> sets pending_partitions
                continue

            # ------------------------------------------------------------------
            #  Phase 3: gather a batch of messages
            # ------------------------------------------------------------------
            batch_messages = []   # [(msg_obj, deserialized_value, key_str), ...]
            batch_start_ms = int(time.time() * 1000)

            log.info(
                "[TXN]  Gathering next batch (max=%d, window=%d ms, txn.id='%s') ...",
                TRANSACTION_BATCH_SIZE, TRANSACTION_COMMIT_INTERVAL_MS,
                producer_state["txn_id"],
            )

            while len(batch_messages) < TRANSACTION_BATCH_SIZE and _running:

                # Guard: producer may be revoked mid-batch during rebalance
                if producer_state["producer"] is None:
                    log.warning("[TXN]  Producer revoked mid-batch -- discarding batch")
                    batch_messages.clear()
                    break

                elapsed = int(time.time() * 1000) - batch_start_ms

                log.info(f"[COMMON] elapsed time is {elapsed} ms and Transaction_commit_interval is {TRANSACTION_COMMIT_INTERVAL_MS} ms")

                if elapsed >= TRANSACTION_COMMIT_INTERVAL_MS:
                    log.info("[TXN]  Commit interval elapsed (%d ms) -- flushing partial batch",
                             elapsed)
                    break

                poll_timeout = max(0.1, (TRANSACTION_COMMIT_INTERVAL_MS - elapsed) / 1000)
                msg = consumer.poll(timeout=poll_timeout)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        log.info("[CONSUMER] EOF partition=%d offset=%d",
                                 msg.partition(), msg.offset())
                        continue
                    raise KafkaException(msg.error())

                # Deserialise
                key_str = str_deser(msg.key()) if msg.key() else None
                value = avro_deser(
                    msg.value(),
                    SerializationContext(SOURCE_TOPIC, MessageField.VALUE),
                )

                log.info(
                    "[CONSUMER] msg | partition=%d offset=%d key=%s "
                    "id=%-3s zone=%-8s name=%s",
                    msg.partition(), msg.offset(), key_str,
                    value.get("id") if value else "?",
                    value.get("zone") if value else "?",
                    value.get("name") if value else "?",
                )

                batch_messages.append((msg, value, key_str))
                total_consumed += 1

            # Skip empty / discarded batches
            if not batch_messages:
                if not _running:
                    break
                time.sleep(0.5)
                continue

            # Snapshot producer state (safe reference for this transaction)
            producer = producer_state["producer"]
            avro_ser = producer_state["avro_ser"]
            str_ser  = producer_state["str_ser"]
            txn_id   = producer_state["txn_id"]

            if producer is None:
                log.warning("[TXN]  Producer disappeared before transaction -- skipping")
                continue

            # ==================================================================
            #  TRANSACTION  BEGIN
            # ==================================================================
            txn_label = (
                f"txn-{total_txn_ok + total_txn_abort + 1:05d}"
                f"  [{len(batch_messages)} records]"
                f"  txn.id='{txn_id}'"
            )
            log.info("[TXN]  --- BEGIN %s ---", txn_label)
            producer.begin_transaction()

            try:
                # Produce messages to sink topic
                for msg_obj, value, key_str in batch_messages:
                    serialized_key = str_ser(key_str) if key_str else None
                    serialized_value = avro_ser(
                        value,
                        SerializationContext(SINK_TOPIC, MessageField.VALUE),
                    )

                    log.info(
                        "[TXN]    -> %s | key=%s id=%-3s zone=%-8s name=%s",
                        SINK_TOPIC, key_str,
                        value.get("id") if value else "?",
                        value.get("zone") if value else "?",
                        value.get("name") if value else "?",
                    )

                    producer.produce(
                        topic=SINK_TOPIC,
                        key=serialized_key,
                        value=serialized_value,
                    )
                    total_produced += 1

                # Atomically commit consumer offsets inside transaction.
                # FIX (Bug 1): offset tracking extracted to _build_offsets_to_commit()
                # which uses .topic()/.partition()/.offset() instead of the
                # non-existent .topic_partition() method.
                offsets_to_commit = _build_offsets_to_commit(batch_messages)

                log.info("[TXN]    Offsets -> %s",
                         [(o.topic, o.partition, o.offset) for o in offsets_to_commit])

                producer.send_offsets_to_transaction(
                    offsets_to_commit,
                    consumer.consumer_group_metadata(),
                )

                producer.commit_transaction()
                total_txn_ok += 1
                log.info("[TXN]  --- COMMITTED %s ---", txn_label)

            except KafkaException as kafka_exc:
                log.error("[TXN]  KafkaException: %s", kafka_exc)
                try:
                    producer.abort_transaction()
                except Exception as abort_exc:
                    log.error("[TXN]  abort_transaction failed: %s", abort_exc)
                total_txn_abort += 1
                log.warning("[TXN]  --- ABORTED %s ---", txn_label)
                time.sleep(1)

            except Exception as exc:
                log.exception("[TXN]  Unexpected error -- aborting: %s", exc)
                try:
                    producer.abort_transaction()
                except Exception:
                    pass
                total_txn_abort += 1
                raise

    finally:
        log.info("[SHUTDOWN] Closing consumer ...")
        consumer.close()
        log.info("[SHUTDOWN] Consumer closed")

        if producer_state["producer"] is not None:
            log.info("[SHUTDOWN] Flushing producer (txn.id='%s') ...",
                     producer_state["txn_id"])
            producer_state["producer"].flush(timeout=30)
            log.info("[SHUTDOWN] Producer flushed")

        log.info("=" * 70)
        log.info("  FINAL SUMMARY")
        log.info("  Source Topic    : %s", SOURCE_TOPIC)
        log.info("  Sink Topic      : %s", SINK_TOPIC)
        log.info("  Transactional ID: %s", producer_state.get("txn_id", "N/A"))
        log.info("  Consumed msgs   : %d", total_consumed)
        log.info("  Produced msgs   : %d", total_produced)
        log.info("  Txn Committed   : %d", total_txn_ok)
        log.info("  Txn Aborted     : %d", total_txn_abort)
        log.info("=" * 70)


if __name__ == "__main__":
    main()