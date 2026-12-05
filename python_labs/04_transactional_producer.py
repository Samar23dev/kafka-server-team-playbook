#!/usr/bin/env python3
"""
=============================================================================
WEEK 1 · MODULE 4: Transactional Producers (Multi-Topic Exactly-Once)
=============================================================================
Demonstrates:
  1. transactional.id & init_transactions()
  2. Multi-topic atomic batch: orders-topic + payments-topic
  3. Successful transaction commit (both messages committed atomically)
  4. Failed transaction abort (simulated payment failure -> rollback)
  5. Consumer verification with isolation.level='read_committed':
     - Shows that aborted transaction messages are invisible to downstream consumers!
=============================================================================
"""

import json
import time
import uuid
from confluent_kafka import Producer, Consumer, KafkaError
from common import get_kafka_config, ensure_topic

ORDERS_TOPIC = "week1-tx-orders"
PAYMENTS_TOPIC = "week1-tx-payments"

def main():
    print("=" * 70)
    print("  WEEK 1 · LAB 4: Transactional Producer (Multi-Topic Atomic Writes)")
    print("=" * 70)

    # 1. Ensure topics exist
    ensure_topic(ORDERS_TOPIC, num_partitions=2)
    ensure_topic(PAYMENTS_TOPIC, num_partitions=2)

    # 2. Configure Transactional Producer
    tx_id = f"week1-producer-tx-{uuid.uuid4().hex[:6]}"
    producer_conf = get_kafka_config({
        "client.id": "week1-tx-producer",
        "transactional.id": tx_id,   # Required for transactions
        "enable.idempotence": True,  # Required by Kafka transactions
        "acks": "all",
    })

    producer = Producer(producer_conf)
    print(f"\n[1] Initializing transactions with transactional.id='{tx_id}'...")
    producer.init_transactions()
    print("  ✓ Producer registered with Transaction Coordinator.")

    # -------------------------------------------------------------------------
    # TX 1: Successful Order + Payment (COMMIT)
    # -------------------------------------------------------------------------
    print("\n[2] Executing Transaction 1: Successful Checkout (COMMIT)")
    order_1 = {"order_id": "ORD-TX-001", "items": 2, "amount": 150.00}
    payment_1 = {"order_id": "ORD-TX-001", "payment_id": "PAY-991", "status": "APPROVED"}

    producer.begin_transaction()
    try:
        # Write to orders-topic
        producer.produce(
            topic=ORDERS_TOPIC,
            key=order_1["order_id"].encode("utf-8"),
            value=json.dumps(order_1).encode("utf-8"),
        )
        # Write to payments-topic
        producer.produce(
            topic=PAYMENTS_TOPIC,
            key=payment_1["order_id"].encode("utf-8"),
            value=json.dumps(payment_1).encode("utf-8"),
        )
        print("  → Staged 'order' and 'payment' records into transaction.")
        producer.commit_transaction()
        print("  ✅ Transaction 1 COMMITTED successfully.")
    except Exception as e:
        print(f"  ❌ Transaction 1 failed, aborting: {e}")
        producer.abort_transaction()

    # -------------------------------------------------------------------------
    # TX 2: Failed Payment (ABORT / ROLLBACK)
    # -------------------------------------------------------------------------
    print("\n[3] Executing Transaction 2: Payment Gateway Rejection (ABORT)")
    order_2 = {"order_id": "ORD-TX-002", "items": 5, "amount": 999.00}

    producer.begin_transaction()
    try:
        # Write order event
        producer.produce(
            topic=ORDERS_TOPIC,
            key=order_2["order_id"].encode("utf-8"),
            value=json.dumps(order_2).encode("utf-8"),
        )
        print("  → Staged 'order' record into transaction.")

        # Simulate a payment processing error
        print("  ⚠️  Simulated Exception: Payment declined due to insufficient funds!")
        raise RuntimeError("Payment processing failed")

    except Exception as e:
        print(f"  → Caught exception ({e}), issuing abort_transaction()...")
        producer.abort_transaction()
        print("  🛑 Transaction 2 ABORTED. Markers written to broker.")

    # -------------------------------------------------------------------------
    # Verification: Read with read_committed
    # -------------------------------------------------------------------------
    print("\n" + "=" * 70)
    print("  Downstream Verification: Consumer with isolation.level='read_committed'")
    print("=" * 70)

    consumer_conf = get_kafka_config({
        "group.id": f"tx-verifier-group-{uuid.uuid4().hex[:6]}",
        "auto.offset.reset": "earliest",
        # ONLY read messages that belong to successfully committed transactions!
        "isolation.level": "read_committed",
    })

    consumer = Consumer(consumer_conf)
    consumer.subscribe([ORDERS_TOPIC])

    committed_orders = []
    deadline = time.time() + 10.0
    while time.time() < deadline:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            if committed_orders:
                break  # Already collected messages and now idle
            continue
        if msg.error():
            continue
        order_data = json.loads(msg.value().decode("utf-8"))
        committed_orders.append(order_data["order_id"])
        print(f"  📥 Received committed record: {order_data}")

    consumer.close()

    print("\n" + "-" * 70)
    print(f"  Committed Orders visible to consumer: {committed_orders}")
    if "ORD-TX-001" in committed_orders and "ORD-TX-002" not in committed_orders:
        print("  ✅ PASS: ORD-TX-001 visible. Aborted ORD-TX-002 was completely suppressed!")
    else:
        print("  ❌ FAIL: Aborted records leaked to read_committed consumer.")
    print("=" * 70)

if __name__ == "__main__":
    main()
