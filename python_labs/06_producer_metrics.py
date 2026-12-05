#!/usr/bin/env python3
"""
=============================================================================
WEEK 1 · MODULE 6: Producer Health & Real-time Metrics (librdkafka stats)
=============================================================================
Demonstrates:
  1. Setting statistics.interval.ms to trigger internal metric emission
  2. Registering stats_cb callback to inspect production metrics:
     - batch-size-avg & records-per-batch (Accumulator efficiency)
     - rtt / request-latency (Network & leader commit latency)
     - outbuf latency (Queue wait time inside Record Accumulator)
     - tx / rx message counts & retry rates
=============================================================================
"""

import json
import time
from confluent_kafka import Producer
from common import get_kafka_config, ensure_topic

TOPIC = "week1-metrics-monitoring"

def stats_callback(stats_json_str):
    """
    Called periodically by librdkafka with high-resolution internal metrics.
    Corresponds to JMX ProducerMetrics in the Java client.
    """
    stats = json.loads(stats_json_str)
    print("\n" + "─" * 70)
    print("📊 [PRODUCER METRICS SNAPSHOT]")
    print(f"  • Producer Client ID       : {stats.get('name')}")
    print(f"  • Total Messages Transmitted: {stats.get('txmsgs')}")
    print(f"  • Total Outbound Bytes     : {stats.get('tx_bytes')} bytes")
    print(f"  • Pending in Accumulator    : {stats.get('msg_cnt')} messages")

    # Inspect per-broker round-trip latency
    brokers = stats.get("brokers", {})
    for b_name, b_info in brokers.items():
        if b_info.get("nodeid") != -1:  # Filter out internal state brokers
            rtt = b_info.get("rtt", {})
            outbuf = b_info.get("outbuf_latency", {})
            print(f"  • Broker [{b_name}] RTT Latency: avg={rtt.get('avg', 0)}µs, max={rtt.get('max', 0)}µs")
            print(f"  • Broker [{b_name}] Accumulator Queue Wait: avg={outbuf.get('avg', 0)}µs")
    print("─" * 70 + "\n")

def main():
    print("=" * 70)
    print("  WEEK 1 · LAB 6: Producer Metrics & Observability")
    print("=" * 70)

    ensure_topic(TOPIC, num_partitions=3)

    # Enable statistics collection every 500ms
    conf = get_kafka_config({
        "client.id": "week1-monitored-producer",
        "statistics.interval.ms": 500,  # Emit stats every 500ms
        "stats_cb": stats_callback,
        "acks": "all",
        "linger.ms": 50,                # Linger to observe batch accumulation
        "batch.size": 16384,
    })

    producer = Producer(conf)

    print("Emitting workload of 500 synthetic records to observe accumulator batching...")
    for i in range(500):
        producer.produce(
            topic=TOPIC,
            key=f"user-{i % 10}".encode("utf-8"),
            value=f"payload-metric-data-{i} {'*' * 64}".encode("utf-8")
        )
        if i % 100 == 0:
            producer.poll(0.1)

    # Allow stats callback to trigger
    print("Flushing buffer and waiting for metrics capture...")
    producer.flush(timeout=5)
    # Give background thread a moment to deliver the final stats payload
    for _ in range(6):
        producer.poll(0.2)
        time.sleep(0.1)

    print("=" * 70)
    print("  ✓ Metrics demonstration complete.")
    print("=" * 70)

if __name__ == "__main__":
    main()
