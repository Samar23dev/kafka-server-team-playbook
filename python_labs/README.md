# Kafka 4 Learning Plan — Week 1: Producer Deep Dive (Python Labs)

This directory contains executable Python implementations for every concept outlined in **Week 1 (Foundations: Producer Deep Dive)**.

All scripts connect directly to your 3-broker Docker Kafka cluster (`localhost:9092,localhost:9093,localhost:9094`) via `SASL_PLAINTEXT` (`PLAIN` by default via `get_kafka_config()`, or `SCRAM-SHA-256` from HashiCorp Vault via `get_kafka_config_from_vault()`).

---

## Environment Setup

The virtual environment is located at `~/kafka-stack/.venv`.

```bash
cd ~/kafka-stack
source .venv/bin/activate
```

---

## Lab Modules Overview

| Script | Week 1 Syllabus Concept | Key Mechanics Demonstrated |
| :--- | :--- | :--- |
| **[`01_producer_internals.py`](file:///home/samar/kafka-stack/python_labs/01_producer_internals.py)** | 1. Producer Internal Flow | `RecordAccumulator` buffer, `linger.ms`, `batch.size`, async callbacks (`on_delivery`), and `flush()`. |
| **[`02_idempotence_and_acks.py`](file:///home/samar/kafka-stack/python_labs/02_idempotence_and_acks.py)** | 2 & 3. acks & Idempotence | `acks='all'`, `enable.idempotence=True`, monotonic sequence numbers, zero duplicates on network retries. |
| **[`03_partitioning_strategies.py`](file:///home/samar/kafka-stack/python_labs/03_partitioning_strategies.py)** | 5. Partitioning Strategies | Custom `VipAwarePartitioner`: `VIP-*` accounts are strictly routed to Partition 0; standard traffic is distributed across partitions 1..N. |
| **[`04_transactional_producer.py`](file:///home/samar/kafka-stack/python_labs/04_transactional_producer.py)** | 4. Multi-Topic Transactions | `transactional.id`, `init_transactions()`, `begin_transaction()`, commit vs. abort rollback, and verification with `isolation.level='read_committed'`. |
| **[`05_error_handling_and_dlq.py`](file:///home/samar/kafka-stack/python_labs/05_error_handling_and_dlq.py)** | 6 & 12. Error Handling & DLQ | Retriable vs. fatal exceptions, payload size checks, and automated Dead Letter Queue routing. |
| **[`06_producer_metrics.py`](file:///home/samar/kafka-stack/python_labs/06_producer_metrics.py)** | 10. Monitoring Producer Health | High-resolution metrics via `stats_cb` (RTT broker latency, accumulator queue wait time, message throughput). |

---

## Running the Labs

```bash
# Lab 1: Producer Internal Flow
python3 python_labs/01_producer_internals.py

# Lab 2: Idempotence & acks=all
python3 python_labs/02_idempotence_and_acks.py

# Lab 3: Custom VIP Partitioner
python3 python_labs/03_partitioning_strategies.py

# Lab 4: Exactly-Once Multi-Topic Transactions
python3 python_labs/04_transactional_producer.py

# Lab 5: Error Handling & Dead Letter Queue (DLQ)
python3 python_labs/05_error_handling_and_dlq.py

# Lab 6: Producer Metrics & Observability
python3 python_labs/06_producer_metrics.py
```
