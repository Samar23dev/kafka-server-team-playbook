#!/usr/bin/env python3
"""
=============================================================================
WEEK 1 · MODULE 1: Producer Internal Flow & Delivery Callbacks
=============================================================================
Demonstrates:
  1. Serializing keys & JSON values into bytes
  2. Record Accumulator queueing (controlled by linger.ms & batch.num.messages)
  3. Non-blocking asynchronous production with delivery report callbacks
  4. Background sender thread draining batches & flushing to broker
=============================================================================
"""

import json
import time
from confluent_kafka import Producer
from common import get_kafka_config, ensure_topic

TOPIC = "week1-producer-internals"

# Stats trackers
delivery_records = []

def delivery_callback(err, msg):
    """
    Invoked once per message by the background delivery thread
    after the broker acknowledges write or fails permanently.
    """
    if err:
        print(f"❌ [DELIVERY FAILURE] Key: {msg.key().decode('utf-8') if msg.key() else 'None'}, Error: {err}")
    else:
        key = msg.key().decode("utf-8") if msg.key() else "None"
        partition = msg.partition()
        offset = msg.offset()
        timestamp = msg.timestamp()[1]
        print(f"✅ [ACK RECEIVED] Key='{key}' → Partition: {partition}, Offset: {offset}, Timestamp: {timestamp}ms")
        delivery_records.append((key, partition, offset))

def main():
    print("=" * 70)
    print("  WEEK 1 · LAB 1: Producer Internal Flow & Delivery Callbacks")
    print("=" * 70)

    # 1. Ensure target topic exists with 3 partitions
    ensure_topic(TOPIC, num_partitions=3)

    # 2. Producer configuration showcasing accumulator & linger settings
    producer_config = get_kafka_config({
        "client.id": "week1-internals-client",
        # Batching & Accumulator settings
        "linger.ms": 20,              # Wait up to 20ms to batch messages
        "batch.size": 32768,          # 32 KB batch size
        "compression.type": "snappy", # Fast batch compression
        "acks": "all",                # Leader + in-sync replicas must acknowledge
    })

    producer = Producer(producer_config)
    print(f"\n[1] Producer initialized with acks='all', linger.ms=20, batch.size=32KB")

    # 3. Simulate producing order events
    orders = [
        {"order_id": "ORD-101", "customer_id": "CUST-A", "total": 45.50, "status": "CREATED"},
        {"order_id": "ORD-102", "customer_id": "CUST-B", "total": 120.00, "status": "CREATED"},
        {"order_id": "ORD-103", "customer_id": "CUST-A", "total": 15.75, "status": "PAID"},
        {"order_id": "ORD-104", "customer_id": "CUST-C", "total": 350.00, "status": "CREATED"},
        {"order_id": "ORD-105", "customer_id": "CUST-B", "total": 210.00, "status": "SHIPPED"},
    ]

    print(f"\n[2] Enqueuing {len(orders)} messages into Producer RecordAccumulator...\n")

    for order in orders:
        # Step A: Serialization (Key -> bytes, JSON Value -> bytes)
        key_bytes = order["customer_id"].encode("utf-8")
        value_bytes = json.dumps(order).encode("utf-8")

        # Step B: Asynchronous Produce
        # This is NON-BLOCKING: places message into local memory buffer (Record Accumulator)
        producer.produce(
            topic=TOPIC,
            key=key_bytes,
            value=value_bytes,
            on_delivery=delivery_callback
        )
        print(f"  → Queued in memory: {order['order_id']} for customer {order['customer_id']}")

        # Step C: Poll to serve delivery reports without blocking
        producer.poll(0)

    print(f"\n[3] All {len(orders)} messages are queued in accumulator buffer.")
    print("    Flushing buffer to broker (waiting for leader ack)...")

    # Step D: Flush waits for all queued messages to be transmitted and acked
    remaining = producer.flush(timeout=10)

    print("\n" + "=" * 70)
    print(f"  Summary: {len(delivery_records)} messages acknowledged by broker ({remaining} pending).")
    print("=" * 70)

if __name__ == "__main__":
    main()
