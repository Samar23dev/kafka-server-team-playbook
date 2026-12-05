# Local 3-Node HA Apache Kafka Stack

[![Kafka Server Team CI](https://github.com/Samar23dev/kafka-server-team-playbook/actions/workflows/kafka-ci.yml/badge.svg)](https://github.com/Samar23dev/kafka-server-team-playbook/actions/workflows/kafka-ci.yml)

A hands-on, production-like **3-node High-Availability Apache Kafka (KRaft)** learning and testing environment on Docker Compose (~1.3 GiB RAM core / ~2.2 GiB RAM full stack). Built for **testers, new learners, and college graduates** to practice real-world Kafka concepts locally without needing cloud accounts or heavy enterprise servers.

---

## Prerequisites

* **Docker & Docker Compose v2** (`docker compose version`)
* **Python 3.10+** (for `python_labs/` and host ACL/failover checks)
* **`curl`** (for Schema Registry, Connect, ksqlDB, and Vault REST checks)
* **~3–4 GiB free RAM** on your machine

---

## Architecture

```mermaid
flowchart TB
    subgraph Host["Host Machine (SASL_PLAINTEXT :9092 / :9093 / :9094)"]
        CLI["Host Kafka CLI (client.properties)"]
        PY["Python Labs (confluent-kafka)"]
    end

    subgraph Docker["Docker Network (PLAINTEXT :29092 / KRaft :29093)"]
        subgraph Cluster["3-Node HA KRaft Cluster (RF=3, min.isr=2)"]
            K1["kafka (node.id=1)"]
            K2["kafka-2 (node.id=2)"]
            K3["kafka-3 (node.id=3)"]
            K1 <-->|"KRaft Quorum + Replication"| K2
            K2 <-->|"KRaft Quorum + Replication"| K3
            K1 <-->|"KRaft Quorum + Replication"| K3
        end

        AKHQ["AKHQ Web UI (:8080, RBAC)"]

        subgraph Eco["Profile: ecosystem"]
            SR["Schema Registry (:8081)"]
            KC["Kafka Connect (:8083)"]
            KS["ksqlDB Server (:8088)"]
        end

        subgraph Ent["Profile: enterprise"]
            VAULT["HashiCorp Vault (:8200)"]
        end
    end

    CLI -->|"SASL/PLAIN + ACLs"| Cluster
    PY -->|"SASL/PLAIN or SCRAM-SHA-256"| Cluster
    PY -.->|"Runtime Secret Fetch"| VAULT
    AKHQ --> Cluster
    AKHQ -.-> SR
    AKHQ -.-> KC
    AKHQ -.-> KS
    SR --> Cluster
    KC --> Cluster
    KS --> Cluster
```

---

## Kafka Concepts Covered (Quick Glossary)

| Concept | Plain-English Meaning | Where You Test It Here |
| :--- | :--- | :--- |
| **KRaft Mode** | Kafka's built-in consensus (replaces legacy ZooKeeper) | `kafka`, `kafka-2`, `kafka-3` quorum |
| **Partition & Key Hashing** | Splits a topic into parallel lanes; same key always goes to the same partition | `test-active-stack.sh` (Scenarios 1–2) & `python_labs/03` |
| **Replication & ISR** | Copies data across 3 brokers (`RF=3`); `ISR` = replicas currently in sync | `test-active-stack.sh` (Scenario 9: stops `kafka-2`) |
| **Consumer Group & Lag** | Multiple consumers share partitions; `Lag` = unread messages remaining | `test-active-stack.sh` (Scenarios 3 & 5) |
| **Offset Rewind (Replay)** | Re-read old messages by resetting a consumer group's offset | `test-active-stack.sh` (Scenario 4) |
| **SASL & ACLs** | Username/password auth (`PLAIN` / `SCRAM-SHA-256`) + per-user topic permissions | `test-active-stack.sh` (Scenario 6) |
| **Schema Registry** | Enforces Avro/JSON data contracts so producers don't break consumers | `run-ecosystem-scenarios.sh` (Scenario 1) |
| **Kafka Connect** | No-code pipelines moving data between files/DBs and Kafka | `run-ecosystem-scenarios.sh` (Scenario 2) |
| **Kafka Streams & ksqlDB** | Real-time filtering and stateful aggregations on streaming events | `run-ecosystem-scenarios.sh` (Scenarios 3–4) |
| **Vault Secrets Rotation** | Store & rotate Kafka passwords without hardcoding or restarting brokers | `run-vault-rotation-scenario.sh` |

---

## First-Time Setup (Step-by-Step)

```bash
# 1. Clone the repository and enter the folder
git clone <YOUR_GITHUB_REPO_URL>
cd kafka-stack

# 2. Create and activate the Python virtual environment
python3 -m venv .venv
source .venv/bin/activate
pip install -r python_labs/requirements.txt

# 3. Start the core 3-broker cluster + AKHQ UI
docker compose up -d
```

### Option B: Run in GitHub Codespaces (Free Cloud VM, Zero Local RAM/Disk)
1. Open your GitHub repository → click **Code** → **Codespaces** → **Create codespace on main**.
2. Wait ~1 minute for Python + Docker-in-Docker to initialize ([`.devcontainer/devcontainer.json`](file:///home/samar/kafka-stack/.devcontainer/devcontainer.json)).
3. Run `docker compose up -d` (or `--profile ecosystem --profile enterprise up -d`) in the Codespace terminal.
4. Click the **Ports** tab in VS Code to open **AKHQ Web UI (`8080`)** and **HashiCorp Vault UI (`8200`)** in your browser.

---

## Recommended Learning Path

1. **Smoke Test & Explore the UI**:
   * Run `./run-test.sh` to create a topic and send/read 3 messages.
   * Open **AKHQ** at [http://localhost:8080](http://localhost:8080) and log in (`admin` / `admin123` or `reader` / `reader123`).
2. **Core Testing, ACLs & Live Broker Failover**:
   * Run `./test-active-stack.sh` (**17 checks / 9 scenarios**): watches consumer lag hit `0`, rewinds offsets, tests `producer_app` vs. `rogue` ACLs, benchmarks 10,000 messages, and stops `kafka-2` to prove zero-downtime failover.
3. **Python Producer Deep Dive**:
   * Run `for s in python_labs/0*.py; do python3 "$s"; done` to learn batching, `acks=all` idempotence, custom VIP partitioning, multi-topic transactions, Dead Letter Queues (DLQ), and `librdkafka` metrics.
4. **Ecosystem (Schema Registry + Connect + Streams + ksqlDB)**:
   * Start ecosystem services: `docker compose --profile ecosystem up -d`
   * Run `./run-ecosystem-scenarios.sh` (**13 checks / 4 scenarios**).
5. **Enterprise Secrets & Live Password Rotation (Vault + SCRAM-SHA-256)**:
   * Start Vault: `docker compose --profile enterprise up -d`
   * Run `./run-vault-rotation-scenario.sh` (**5 checks**) and inspect rotated versions in **Vault UI** at [http://localhost:8200/ui](http://localhost:8200/ui) (Token: `dev-root-token`).

---

## Profiles, Services & Ports

| Command | Services Started | Approx. RAM |
| :--- | :--- | :---: |
| `docker compose up -d` | **Core**: `kafka`, `kafka-2`, `kafka-3`, `akhq` | ~1.3 GiB |
| `docker compose --profile ecosystem up -d` | **+ Ecosystem**: `schema-registry`, `kafka-connect`, `ksqldb-server` | ~2.2 GiB |
| `docker compose --profile enterprise up -d` | **+ Secrets**: `vault` | ~1.35 GiB |
| `docker compose --profile ecosystem --profile enterprise up -d` | **Full Stack**: All 8 containers | ~2.25 GiB |

| Service | Port / URL | Purpose |
| :--- | :--- | :--- |
| **Kafka Brokers (1 / 2 / 3)** | `localhost:9092,9093,9094` | Host `SASL_PLAINTEXT` (`kafka:29092` internal) |
| **AKHQ Web UI** | [http://localhost:8080](http://localhost:8080) | Cluster UI with `admin` / `reader` RBAC |
| **Schema Registry** | [http://localhost:8081](http://localhost:8081) | Avro/JSON/Protobuf schemas (`RF=3`) |
| **Kafka Connect** | [http://localhost:8083](http://localhost:8083) | FileStream & connector workers (`RF=3`) |
| **ksqlDB Server** | [http://localhost:8088](http://localhost:8088) | Streaming SQL & pull queries (`RF=3`) |
| **HashiCorp Vault** | [http://localhost:8200/ui](http://localhost:8200/ui) | Secrets vault & dynamic `SCRAM-SHA-256` rotation |

---

## Testing Credentials Reference

> [!NOTE]
> All credentials below are local sandbox values for testing RBAC, ACLs, and secret rotation.

### 1. AKHQ Web UI (`:8080`) & Optional Kafbat UI + OpenLDAP

* **AKHQ** (`default-group: no-roles`):
  * `admin` / `admin123` → `admin` role (full cluster, topics, schemas, Connect, ksqlDB, ACLs)
  * `reader` / `reader123` → `reader` role (read-only across all resources)
* **Optional Kafbat UI + OpenLDAP** ([`kafbat/config.yml`](file:///home/samar/kafka-stack/kafbat/config.yml), [`kafbat/users.ldif`](file:///home/samar/kafka-stack/kafbat/users.ldif)):
  * OpenLDAP bind: `cn=admin,dc=kafkastack,dc=local` / `ldap-admin-password`
  * `admin` / `admin123` (`kafka-admins` — full access)
  * `serverteam` / `server123` (`kafka-server-team` — full ops, no `applicationconfig`/`audit` or schema delete)
  * `reader` / `reader123` (`kafka-readers` — read-only)

### 2. Broker Static SASL/PLAIN & ACLs (`localhost:9092–9094`)

Configured in [`kafka_server_jaas.conf`](file:///home/samar/kafka-stack/kafka_server_jaas.conf) with `StandardAuthorizer` (`allow.everyone.if.no.acl.found=false`):

| Principal | Password | Role |
| :--- | :--- | :--- |
| `admin` | `admin-secret-password` | Super User (`KAFKA_SUPER_USERS`) |
| `producer_app` | `producer-pass-123` | Least-privilege producer (`Write`, `Describe` ACL) |
| `consumer_app` | `consumer-pass-123` | Least-privilege consumer (`Read`, `Describe` ACL) |
| `rogue` | `unauthorized-pass` | Denied user (verifies ACL rejection) |

Host CLI example using [`client.properties`](file:///home/samar/kafka-stack/client.properties):
```bash
kafka-topics --bootstrap-server localhost:9092,localhost:9093,localhost:9094 \
  --command-config client.properties --list
```

### 3. HashiCorp Vault + Dynamic SASL/SCRAM-SHA-256 (`--profile enterprise`)

* **Vault UI**: [http://localhost:8200/ui](http://localhost:8200/ui) (Method: `Token`, Token: `dev-root-token`)
* **Secret Paths** (provisioned by `./run-vault-rotation-scenario.sh`): `secret/kafka/admin`, `secret/kafka/producer_app`, `secret/kafka/consumer_app`

```bash
# Inspect secrets in Vault
docker exec -e VAULT_ADDR=http://127.0.0.1:8200 -e VAULT_TOKEN=dev-root-token \
  vault vault kv list secret/kafka
docker exec -e VAULT_ADDR=http://127.0.0.1:8200 -e VAULT_TOKEN=dev-root-token \
  vault vault kv get secret/kafka/producer_app

# Inspect dynamic SCRAM-SHA-256 users in Kafka
docker exec kafka kafka-configs --bootstrap-server kafka:29092 --describe --entity-type users
```

---

## Automated Test Suites & Python Labs

| Script | Profile Needed | Coverage |
| :--- | :---: | :--- |
| [`test-active-stack.sh`](file:///home/samar/kafka-stack/test-active-stack.sh) | default | **17 checks / 9 scenarios**: 3-replica topology, keyed events, lag=0, offset replay, multi-consumer rebalance, `PLAIN` ACLs, 10k perf benchmarks, **1-broker failover & ISR recovery** |
| [`run-ecosystem-scenarios.sh`](file:///home/samar/kafka-stack/run-ecosystem-scenarios.sh) | `ecosystem` | **13 checks / 4 scenarios**: Schema Registry Avro evolution, Connect FileStream source/sink, Java Kafka Streams ([`OrderStreamProcessor.java`](file:///home/samar/kafka-stack/streams_app/OrderStreamProcessor.java)), ksqlDB streams & pull queries |
| [`run-vault-rotation-scenario.sh`](file:///home/samar/kafka-stack/run-vault-rotation-scenario.sh) | `enterprise` | **5 checks**: Dynamic `SCRAM-SHA-256` user creation (`admin`, `producer_app`, `consumer_app`), Vault runtime fetch, live password rotation & stale password rejection |
| [`run-test.sh`](file:///home/samar/kafka-stack/run-test.sh) | default | Minimal 3-message produce/consume smoke check |
| [`run-full-scenario.sh`](file:///home/samar/kafka-stack/run-full-scenario.sh) | default | Non-assertive e-commerce & perf workload demo |
| [`python_labs/`](file:///home/samar/kafka-stack/python_labs/README.md) | default / `enterprise` | 6 Producer Deep Dive labs (`common.py` supports both `PLAIN` and Vault `SCRAM-SHA-256`) |

---

## Troubleshooting & Common Operations

```bash
docker compose --profile ecosystem --profile enterprise down      # Stop (keep data volumes)
docker compose --profile ecosystem --profile enterprise down -v   # Full reset (wipe volumes)
docker exec kafka kafka-metadata-quorum --bootstrap-server kafka:29092 describe --status
docker stats --no-stream
```

* **Port already in use (`8080`, `8081`, `8083`, `8088`, `8200`, `9092–9094`)**: Stop any conflicting local service or adjust the left-hand host port in [`docker-compose.yml`](file:///home/samar/kafka-stack/docker-compose.yml).
* **`run-vault-rotation-scenario.sh` or `run-ecosystem-scenarios.sh` fails pre-flight**: Make sure you started the matching profile (`--profile enterprise` or `--profile ecosystem`).
* **Broker won't start after editing cluster config**: Run `docker compose --profile ecosystem --profile enterprise down -v` and `up -d` to reformat the metadata volumes cleanly.
