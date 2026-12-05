#!/usr/bin/env python3
"""
=============================================================================
WEEK 1 · MODULE 2: acks Levels & Idempotent Producer
=============================================================================
Demonstrates:
  1. acks='all' combined with min.insync.replicas
  2. enable.idempotence=True: Automatic deduplication & strict ordering
  3. Producer ID (PID) and Monotonic Sequence Numbers per partition
  4. Preventing message reordering on network retries
=============================================================================
"""

import json
from confluent_kafka import Producer
from common import get_kafka_config, ensure_topic

TOPIC = "week1-idempotent-producer"

def delivery_report(err, msg):
    if err:
        print(f"❌ Failed: {err}")
    else:
        print(f"  [ACK] Topic={msg.topic()} Partition={msg.partition()} Offset={msg.offset()} Key={msg.key().decode()}")

def main():
    print("=" * 70)
    print("  WEEK 1 · LAB 2: acks Levels & Idempotence Deep Dive")
    print("=" * 70)

    ensure_topic(TOPIC, num_partitions=2)

    # Production-grade durable & idempotent configuration
    conf = get_kafka_config({
        "client.id": "week1-idempotent-client",
        
        # 1. ACK level: 'all' guarantees write committed to all in-sync replicas
        "acks": "all",
        
        # 2. Idempotence: Assigns PID + sequence number per partition
        # Silently drops duplicates on retry and prevents reordering
        "enable.idempotence": True,
        
        # 3. Retries: High retry count for transient network hiccups
        "retries": 10,
        "retry.backoff.ms": 100,
        
        # 4. In-flight requests: Up to 5 allowed with idempotence while preserving strict order
        "max.in.flight.requests.per.connection": 5,
    })

    producer = Producer(conf)
    print("\n[Configuration Highlights]")
    print("  • acks: 'all' (Leader + ISR durability)")
    print("  • enable.idempotence: True (Deduplication via PID + Sequence Number)")
    print("  • max.in.flight.requests.per.connection: 5 (Strict ordering guaranteed)")
    print("  • retries: 10 (Auto-retry transient failures)")

    print("\n[Sending Sequence of Keyed Messages]")
    # Sequence of updates to customer account
    events = [
        ("ACC-4001", {"action": "OPEN_ACCOUNT", "balance": 1000}),
        ("ACC-4001", {"action": "DEPOSIT", "amount": 250}),
        ("ACC-4001", {"action": "WITHDRAWAL", "amount": 100}),
        ("ACC-4001", {"action": "INTEREST_APPLIED", "rate": 0.05}),
    ]

    for key, data in events:
        producer.produce(
            topic=TOPIC,
            key=key.encode("utf-8"),
            value=json.dumps(data).encode("utf-8"),
            on_delivery=delivery_report,
        )
        producer.poll(0)

    print("\nWaiting for broker acknowledgement...")
    producer.flush()

    print("\n" + "=" * 70)
    print("  ✓ All events sent with exactly-once in-order guarantees per partition!")
    print("=" * 70)

if __name__ == "__main__":
    main()
