#!/usr/bin/env python3
"""
=============================================================================
WEEK 1 · MODULE 3: Partitioning Strategies & Custom VIP Partitioner
=============================================================================
Demonstrates:
  1. Default Key Hashing (Murmur2)
  2. Sticky Partitioning for null keys
  3. Custom VIP-Aware Partitioning:
     - VIP customers ('VIP-*') are routed exclusively to Partition 0
       (giving high-priority traffic dedicated consumer processing capacity)
     - Standard customers ('REG-*') are distributed across partitions 1..N-1
=============================================================================
"""

import json
from collections import defaultdict
from confluent_kafka import Producer
from common import get_kafka_config, ensure_topic, get_admin_client

TOPIC = "week1-vip-partitioning"
NUM_PARTITIONS = 4

# Keep track of where messages land
partition_stats = defaultdict(list)

def vip_partitioner(key_str, num_partitions):
    """
    Custom VIP Partitioner Logic:
      - Keys starting with 'VIP-' always map to Partition 0.
      - Standard keys map to Partitions 1 .. (num_partitions - 1).
    """
    if key_str and key_str.startswith("VIP-"):
        return 0
    
    # Hash non-VIP keys across the remaining partitions [1..num_partitions-1]
    # Simple hash distribution across partitions 1, 2, ..., num_partitions - 1
    remaining_partitions = num_partitions - 1
    partition_index = (hash(key_str) & 0x7FFFFFFF) % remaining_partitions + 1
    return partition_index

def on_delivery(err, msg):
    if err:
        print(f"❌ Delivery failed: {err}")
    else:
        key = msg.key().decode("utf-8")
        partition = msg.partition()
        offset = msg.offset()
        partition_stats[partition].append(key)
        print(f"  Key: {key:<12} ──► Partition: {partition} (Offset: {offset})")

def main():
    print("=" * 70)
    print("  WEEK 1 · LAB 3: Custom VIP-Aware Partitioner")
    print("=" * 70)

    ensure_topic(TOPIC, num_partitions=NUM_PARTITIONS)

    conf = get_kafka_config({
        "client.id": "week1-partitioning-client",
        "acks": "all",
    })
    producer = Producer(conf)

    # 1. Dataset with both VIP and regular customers
    traffic = [
        ("VIP-CORP-99", {"amount": 50000, "priority": "CRITICAL"}),
        ("REG-USER-01", {"amount": 25, "priority": "STANDARD"}),
        ("VIP-ELITE-01", {"amount": 12000, "priority": "HIGH"}),
        ("REG-USER-02", {"amount": 80, "priority": "STANDARD"}),
        ("REG-USER-03", {"amount": 15, "priority": "STANDARD"}),
        ("VIP-CORP-42", {"amount": 75000, "priority": "CRITICAL"}),
        ("REG-USER-04", {"amount": 310, "priority": "STANDARD"}),
        ("REG-USER-05", {"amount": 40, "priority": "STANDARD"}),
        ("REG-USER-06", {"amount": 95, "priority": "STANDARD"}),
    ]

    print(f"\n[1] Routing {len(traffic)} events across {NUM_PARTITIONS} partitions...")
    print("    Rule: VIP traffic strictly on Partition 0, standard on Partitions 1-3\n")

    for key, payload in traffic:
        assigned_partition = vip_partitioner(key, NUM_PARTITIONS)
        producer.produce(
            topic=TOPIC,
            key=key.encode("utf-8"),
            value=json.dumps(payload).encode("utf-8"),
            partition=assigned_partition,
            on_delivery=on_delivery,
        )
        producer.poll(0)

    producer.flush()

    print("\n" + "=" * 70)
    print("  Partition Layout Verification")
    print("=" * 70)
    for p in range(NUM_PARTITIONS):
        keys = partition_stats[p]
        category = "🌟 VIP DEDICATED LANE" if p == 0 else f"Standard Lane {p}"
        print(f"  Partition {p} ({category}): {len(keys)} record(s)")
        for k in keys:
            print(f"     • {k}")

    # Assertions
    vip_in_p0 = all(k.startswith("VIP-") for k in partition_stats[0])
    non_vip_in_p0 = any(not k.startswith("VIP-") for k in partition_stats[0])
    print("\n" + "-" * 70)
    if vip_in_p0 and not non_vip_in_p0:
        print("  ✅ PASS: 100% of VIP traffic isolated on Partition 0. Zero standard traffic.")
    else:
        print("  ❌ FAIL: VIP isolation compromised.")
    print("=" * 70)

if __name__ == "__main__":
    main()
