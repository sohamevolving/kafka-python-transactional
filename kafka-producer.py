# Make sure to install confluent-kafka python package
# pip install confluent-kafka
# pip install pandas

from decimal import *
from uuid import UUID
import time

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer
import pandas as pd


def delivery_report(err, msg):
    """
    Reports the failure or success of a message delivery.

    Args:
        err (KafkaError): The error that occurred on None on success.
        msg (Message): The message that was produced or failed.
    """
    if err is not None:
        print("Delivery failed for User record {}: {}".format(msg.key(), err))
        return
    print('User record {} successfully produced to {} [{}] at offset {}'.format(
        msg.key(), msg.topic(), msg.partition(), msg.offset()))
    print("=====================")


# ── Kafka Configuration ──────────────────────────────────────────────
# Local 3-broker KRaft cluster (PLAINTEXT — no SSL/SASL needed locally)
# All 3 brokers listed for fault tolerance: if one is down,
# the producer still connects via the remaining two.
kafka_config = {
    'bootstrap.servers': 'localhost:9092,localhost:9093,localhost:9094',

    # ── Durability settings (matches our ISR=2 cluster config) ──────
    # acks=all → producer waits until ALL in-sync replicas confirm the write
    # Combined with min.isr=2 on the broker, this guarantees no data loss
    # even if 1 broker goes down mid-write.
    'acks': 'all',

    # Retry indefinitely on transient failures (broker unavailable, etc.)
    'retries': 2147483647,

    # Idempotent producer → exactly-once delivery, no duplicates on retry
    'enable.idempotence': True,

    # Max in-flight requests per connection (must be <= 5 for idempotence)
    'max.in.flight.requests.per.connection': 5,

    # How long to wait before giving up on a message (5 minutes)
    'delivery.timeout.ms': 300000,

    # Linger: wait up to 5ms to batch messages → better throughput
    'linger.ms': 5,
}

# ── Schema Registry Client ───────────────────────────────────────────
# Pointing to Schema Registry 1 (SR-2 on port 8082 as fallback).
# In production, put a load balancer in front of both SR instances.
schema_registry_client = SchemaRegistryClient({
    'url': 'http://localhost:8081',    # SR-1 (active leader)
    # 'url': 'http://localhost:8082', # SR-2 (fallback if SR-1 is down)
})

# ── Fetch Latest Avro Schema from Registry ───────────────────────────
subject_name = 'retail_data_topic-value'
schema_str = schema_registry_client.get_latest_version(subject_name).schema.schema_str
print("Schema from Registry ---")
print(schema_str)
print("=====================")

# ── Serializers ──────────────────────────────────────────────────────
key_serializer  = StringSerializer('utf_8')
avro_serializer = AvroSerializer(schema_registry_client, schema_str)

# ── SerializingProducer ──────────────────────────────────────────────
producer = SerializingProducer({
    'bootstrap.servers':                    kafka_config['bootstrap.servers'],
    'acks':                                 kafka_config['acks'],
    'retries':                              kafka_config['retries'],
    'enable.idempotence':                   kafka_config['enable.idempotence'],
    'max.in.flight.requests.per.connection': kafka_config['max.in.flight.requests.per.connection'],
    'delivery.timeout.ms':                  kafka_config['delivery.timeout.ms'],
    'linger.ms':                            kafka_config['linger.ms'],
    'key.serializer':                       key_serializer,   # key   → UTF-8 string
    'value.serializer':                     avro_serializer,  # value → Avro binary
})

# ── Load CSV Data ────────────────────────────────────────────────────
df = pd.read_csv('retail_data.csv')
df = df.fillna('null')

# ── Produce Messages ─────────────────────────────────────────────────
for index, row in df.iterrows():
    data_value = row.to_dict()
    print(data_value)
    data_value["CustomerID"] = str(data_value["CustomerID"])

    producer.produce(
        topic='retail_data_topic',
        key=str(index),
        value=data_value,
        on_delivery=delivery_report
    )
    producer.flush()
    time.sleep(3)

print("All Data successfully published to Kafka")