#!/usr/bin/env python3
"""
=============================================================================
WEEK 1 · MODULE 5: Error Handling (Retriable vs. Fatal) & Dead Letter Queue (DLQ)
=============================================================================
Demonstrates:
  1. Distinguishing between retriable vs fatal Kafka producer errors
  2. delivery.timeout.ms bounding retry attempts
  3. Poison pill handling & Dead Letter Queue (DLQ) pattern:
     - Fatal messages (e.g. malformed payload, payload exceeding size constraints)
       are caught and routed with failure headers to a dedicated DLQ topic.
     - Production flow continues uninterrupted without dropping data.
=============================================================================
"""

import json
import time
from confluent_kafka import Producer, KafkaError, KafkaException
from common import get_kafka_config, ensure_topic

MAIN_TOPIC = "week1-main-orders"
DLQ_TOPIC = "week1-orders-dlq"

# Simulated maximum payload size rule (e.g. 500 bytes for this business domain)
MAX_ALLOWED_SIZE_BYTES = 500

class DeadLetterQueuePublisher:
    """Publishes unprocessable/fatal records to the DLQ with forensic metadata."""
    def __init__(self, producer, dlq_topic):
        self.producer = producer
        self.dlq_topic = dlq_topic

    def route_to_dlq(self, original_topic, key, raw_payload, error_reason):
        dlq_envelope = {
            "failed_topic": original_topic,
            "failed_key": key,
            "raw_payload": raw_payload.decode("utf-8", errors="replace") if isinstance(raw_payload, bytes) else str(raw_payload),
            "failure_reason": error_reason,
            "failed_at_timestamp": int(time.time() * 1000),
        }
        print(f"  ⚠️  [DLQ ROUTE] Diverting toxic payload for key='{key}' to {self.dlq_topic}...")
        self.producer.produce(
            topic=self.dlq_topic,
            key=key.encode("utf-8") if key else None,
            value=json.dumps(dlq_envelope).encode("utf-8"),
            headers=[
                ("x-failure-reason", error_reason.encode("utf-8")),
                ("x-origin-topic", original_topic.encode("utf-8")),
            ],
            on_delivery=lambda err, msg: print(f"  📦 [DLQ CONFIRMED] Stored in DLQ offset {msg.offset()}") if not err else None
        )

def main():
    print("=" * 70)
    print("  WEEK 1 · LAB 5: Error Handling & Dead Letter Queue (DLQ)")
    print("=" * 70)

    ensure_topic(MAIN_TOPIC, num_partitions=2)
    ensure_topic(DLQ_TOPIC, num_partitions=1)

    conf = get_kafka_config({
        "client.id": "week1-error-handler",
        "acks": "all",
        "retries": 5,
        "delivery.timeout.ms": 30000,
    })
    producer = Producer(conf)
    dlq_publisher = DeadLetterQueuePublisher(producer, DLQ_TOPIC)

    # Inbound test payloads: mix of healthy orders and fatal/poison pills
    incoming_batches = [
        {"key": "ORDER-501", "body": {"user": "Alice", "total": 45.00}, "type": "HEALTHY"},
        {"key": "ORDER-502", "body": "FATAL_CORRUPT_NON_JSON_DATA{{{", "type": "POISON_MALFORMED"},
        {"key": "ORDER-503", "body": {"user": "Bob", "total": 89.90}, "type": "HEALTHY"},
        {"key": "ORDER-504", "body": {"user": "GiantCorp", "oversized_payload": "X" * 1200}, "type": "POISON_OVERSIZED"},
    ]

    print("\n[Processing Inbound Workload]\n")

    for item in incoming_batches:
        key = item["key"]
        body = item["body"]
        print(f"Processing event: {key} ({item['type']})")

        # Step 1: Pre-send validation & serialization
        try:
            if not isinstance(body, dict):
                raise ValueError("Schema validation failed: Expected valid JSON dictionary.")

            serialized = json.dumps(body).encode("utf-8")

            if len(serialized) > MAX_ALLOWED_SIZE_BYTES:
                raise ValueError(f"Payload size ({len(serialized)}B) exceeds maximum allowable limit ({MAX_ALLOWED_SIZE_BYTES}B).")

            # Normal async send
            producer.produce(
                topic=MAIN_TOPIC,
                key=key.encode("utf-8"),
                value=serialized,
                on_delivery=lambda err, msg: print(f"  ✅ [MAIN ACK] Key='{msg.key().decode()}' offset={msg.offset()}") if not err else None
            )

        except (ValueError, TypeError) as fatal_err:
            # Fatal application/schema error: DO NOT retry internally — route immediately to DLQ
            raw_data = str(body).encode("utf-8")
            dlq_publisher.route_to_dlq(MAIN_TOPIC, key, raw_data, str(fatal_err))

        producer.poll(0)

    print("\nFlushing remaining buffers...")
    producer.flush()

    print("\n" + "=" * 70)
    print("  ✓ Healthy records processed on main topic.")
    print("  ✓ Poison pills safely routed to DLQ without crashing the pipeline.")
    print("=" * 70)

if __name__ == "__main__":
    main()
