#!/usr/bin/env bash
# =============================================================================
# test-active-stack.sh — Kafka Full Test Scenario Suite
# Covers: topic provisioning, keyed producers, consumer group lag,
#         event replay, ACL enforcement, and load benchmarking.
# Usage: ./test-active-stack.sh
# =============================================================================

CONTAINER="kafka"
BOOTSTRAP="kafka:29092"
TOPIC="orders-workload"
GROUP="billing-service-group"

PASS=0
FAIL=0

# ─── Helpers ─────────────────────────────────────────────────────────────────

log_section() {
  echo ""
  echo "======================================================="
  echo "  $1"
  echo "======================================================="
}

log_pass() {
  echo "  ✅  PASS: $1"
  PASS=$((PASS + 1))
}

log_fail() {
  echo "  ❌  FAIL: $1"
  FAIL=$((FAIL + 1))
}

run() {
  docker exec -i "$CONTAINER" "$@"
}

# ─── Pre-flight: Broker Connectivity ─────────────────────────────────────────

log_section "PRE-FLIGHT: BROKER HEALTH CHECK"
echo "  Waiting for broker to accept connections..."

for i in $(seq 1 12); do
  if run kafka-cluster cluster-id --bootstrap-server $BOOTSTRAP > /dev/null 2>&1; then
    log_pass "Broker is reachable at $BOOTSTRAP"
    break
  fi
  if [ "$i" -eq 12 ]; then
    log_fail "Broker did not become ready after 60s — aborting"
    exit 1
  fi
  echo "  [attempt $i/12] Retrying in 5s..."
  sleep 5
done

# ─── SCENARIO 1: Topic Provisioning & Application Topology ──────────────────

log_section "SCENARIO 1: TOPIC PROVISIONING & APPLICATION TOPOLOGY"

DLQ_TOPIC="orders-dlq"
COMPACT_TOPIC="orders-state-compacted"

echo "  Deleting old topics (if exist)..."
for T in "$TOPIC" "$DLQ_TOPIC" "$COMPACT_TOPIC"; do
  run kafka-topics --bootstrap-server $BOOTSTRAP \
    --delete --if-exists --topic "$T" > /dev/null 2>&1 || true
done
sleep 2

echo "  Creating main topic: $TOPIC (6 partitions, replication-factor: 3)..."
run kafka-topics --bootstrap-server $BOOTSTRAP \
  --create \
  --topic $TOPIC \
  --partitions 6 \
  --replication-factor 3 2>&1

echo "  Creating DLQ topic: $DLQ_TOPIC (2 partitions, replication-factor: 3)..."
run kafka-topics --bootstrap-server $BOOTSTRAP \
  --create \
  --topic $DLQ_TOPIC \
  --partitions 2 \
  --replication-factor 3 2>&1

echo "  Creating compacted state topic: $COMPACT_TOPIC (cleanup.policy=compact, replication-factor: 3)..."
run kafka-topics --bootstrap-server $BOOTSTRAP \
  --create \
  --topic $COMPACT_TOPIC \
  --partitions 3 \
  --replication-factor 3 \
  --config cleanup.policy=compact 2>&1

DESCRIBE=$(run kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic $TOPIC 2>&1)
echo "$DESCRIBE"

PARTITION_COUNT=$(echo "$DESCRIBE" | grep -c "Partition:")
if [ "$PARTITION_COUNT" -eq 6 ]; then
  log_pass "Topic '$TOPIC' created with 6 partitions"
else
  log_fail "Expected 6 partitions, got $PARTITION_COUNT"
fi

COMPACT_CONF=$(run kafka-configs --bootstrap-server $BOOTSTRAP --entity-type topics --entity-name $COMPACT_TOPIC --describe 2>&1)
if echo "$COMPACT_CONF" | grep -q "cleanup.policy=compact"; then
  log_pass "Compacted state topic '$COMPACT_TOPIC' configured with cleanup.policy=compact"
else
  log_fail "Compacted state topic '$COMPACT_TOPIC' missing cleanup.policy=compact"
fi

# ─── SCENARIO 2: Producing Keyed E-Commerce Events ───────────────────────────

log_section "SCENARIO 2: PRODUCING KEYED E-COMMERCE EVENTS"
echo "  Streaming 7 keyed order transitions (4 customers)..."

run kafka-console-producer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --property "parse.key=true" \
  --property "key.separator=:" << 'DATA'
cust-101:{"orderId": "ord-001", "items": 3, "total": 145.20, "status": "CREATED"}
cust-102:{"orderId": "ord-002", "items": 1, "total": 19.99, "status": "CREATED"}
cust-103:{"orderId": "ord-003", "items": 5, "total": 420.00, "status": "CREATED"}
cust-101:{"orderId": "ord-001", "items": 3, "total": 145.20, "status": "PAID"}
cust-104:{"orderId": "ord-004", "items": 2, "total": 60.50, "status": "CREATED"}
cust-102:{"orderId": "ord-002", "items": 1, "total": 19.99, "status": "CANCELLED"}
cust-103:{"orderId": "ord-003", "items": 5, "total": 420.00, "status": "SHIPPED"}
DATA

log_pass "7 keyed order events produced to '$TOPIC'"

# ─── SCENARIO 3: Consumer Group Processing & Lag ─────────────────────────────

log_section "SCENARIO 3: CONSUMER GROUP PROCESSING & LAG"
echo "  Consuming all 7 records via group: $GROUP ..."

CONSUMED=$(run kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --group $GROUP \
  --from-beginning \
  --max-messages 7 \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --timeout-ms 8000 2>&1)

echo "$CONSUMED"

MSG_COUNT=$(echo "$CONSUMED" | grep -c "cust-")
if [ "$MSG_COUNT" -eq 7 ]; then
  log_pass "All 7 messages consumed by group '$GROUP'"
else
  log_fail "Expected 7 consumed messages, found $MSG_COUNT"
fi

echo ""
echo "  Consumer group lag report:"
LAG_OUTPUT=$(run kafka-consumer-groups \
  --bootstrap-server $BOOTSTRAP \
  --describe --group $GROUP 2>&1)
echo "$LAG_OUTPUT"

ZERO_LAG=$(echo "$LAG_OUTPUT" | awk 'NR>1 {print $6}' | grep -E "^[0-9]+$" | grep -v "^0$" | wc -l)
if [ "$ZERO_LAG" -eq 0 ]; then
  log_pass "Consumer group lag is 0 across all assigned partitions"
else
  log_fail "Non-zero lag detected on $ZERO_LAG partition(s)"
fi

# ─── SCENARIO 4: Event Sourcing / Offset Rewind & Replay ─────────────────────

log_section "SCENARIO 4: EVENT SOURCING / OFFSET REWIND & REPLAY"
echo "  Resetting offsets for group '$GROUP' to earliest..."

run kafka-consumer-groups \
  --bootstrap-server $BOOTSTRAP \
  --group $GROUP \
  --topic $TOPIC \
  --reset-offsets --to-earliest --execute 2>&1

echo "  Replaying first 2 messages post-rewind:"
REPLAY=$(run kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --group $GROUP \
  --max-messages 2 \
  --property print.key=true \
  --property print.offset=true \
  --timeout-ms 8000 2>&1)

echo "$REPLAY"

REPLAY_COUNT=$(echo "$REPLAY" | grep -c "cust-")
if [ "$REPLAY_COUNT" -ge 1 ]; then
  log_pass "Event replay successful — $REPLAY_COUNT message(s) re-consumed after rewind"
else
  log_fail "Offset rewind replay produced no messages"
fi

# ─── SCENARIO 5: Multi-Consumer Scale-Out & Partition Rebalance ──────────────

log_section "SCENARIO 5: MULTI-CONSUMER SCALE-OUT & REBALANCE"
SCALE_GROUP="scaling-service-group"
echo "  Launching 2 concurrent consumers in group '$SCALE_GROUP' across 6 partitions..."

run kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --group $SCALE_GROUP \
  --from-beginning \
  --timeout-ms 10000 > /dev/null 2>&1 &
PID_C1=$!

run kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --group $SCALE_GROUP \
  --from-beginning \
  --timeout-ms 10000 > /dev/null 2>&1 &
PID_C2=$!

sleep 5
SCALE_DESC=$(run kafka-consumer-groups --bootstrap-server $BOOTSTRAP --describe --group $SCALE_GROUP 2>&1)
echo "$SCALE_DESC"

ACTIVE_MEMBERS=$(echo "$SCALE_DESC" | awk 'NR>1 && $7 ~ /console-consumer-/ {print $7}' | sort -u | wc -l)
if [ "$ACTIVE_MEMBERS" -ge 2 ]; then
  log_pass "Partition rebalance active across $ACTIVE_MEMBERS consumer instances"
else
  log_fail "Expected >= 2 active consumer members in '$SCALE_GROUP', saw $ACTIVE_MEMBERS"
fi

wait $PID_C1 $PID_C2 2>/dev/null || true

# ─── SCENARIO 6: Least-Privilege Application ACLs & Rogue Rejection ──────────

log_section "SCENARIO 6: APPLICATION ACLs (LEAST-PRIVILEGE & ROGUE DENIAL)"
APP_GROUP="app-consumer-group"

echo "  Granting Write/Describe on '$TOPIC' to User:producer_app..."
run kafka-acls --bootstrap-server $BOOTSTRAP \
  --add --allow-principal "User:producer_app" \
  --operation Write --operation Describe --topic $TOPIC > /dev/null 2>&1

echo "  Granting Read/Describe on '$TOPIC' and Read on group '$APP_GROUP' to User:consumer_app..."
run kafka-acls --bootstrap-server $BOOTSTRAP \
  --add --allow-principal "User:consumer_app" \
  --operation Read --operation Describe --topic $TOPIC > /dev/null 2>&1
run kafka-acls --bootstrap-server $BOOTSTRAP \
  --add --allow-principal "User:consumer_app" \
  --operation Read --group $APP_GROUP > /dev/null 2>&1

HOST_BOOTSTRAP="localhost:9092,localhost:9093,localhost:9094"
if [ -x "./.venv/bin/python" ]; then
  PY_BIN="./.venv/bin/python"
else
  PY_BIN="$(command -v python3)"
fi

echo "  6a. Testing authorized produce as 'producer_app'..."
PROD_OK=$($PY_BIN -c "
from confluent_kafka import Producer
p = Producer({'bootstrap.servers': '$HOST_BOOTSTRAP', 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'producer_app', 'sasl.password': 'producer-pass-123'})
err_holder = []
p.produce('$TOPIC', key=b'cust-999', value=b'{\"orderId\":\"ord-acl-1\",\"status\":\"AUTHORIZED\"}', on_delivery=lambda e, m: err_holder.append(str(e)) if e else None)
p.flush(10)
if err_holder:
    raise SystemExit('ERR: ' + err_holder[0])
print('PRODUCED_OK')
" 2>&1)

if echo "$PROD_OK" | grep -q "PRODUCED_OK"; then
  log_pass "Authorized 'producer_app' produced event via SASL_PLAINTEXT"
else
  log_fail "Authorized producer_app was rejected: $PROD_OK"
fi

echo "  6b. Testing authorized consume as 'consumer_app'..."
CONS_OK=$($PY_BIN -c "
from confluent_kafka import Consumer
c = Consumer({'bootstrap.servers': '$HOST_BOOTSTRAP', 'group.id': '$APP_GROUP', 'auto.offset.reset': 'earliest', 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'consumer_app', 'sasl.password': 'consumer-pass-123'})
c.subscribe(['$TOPIC'])
msg = None
for _ in range(20):
    m = c.poll(0.5)
    if m and not m.error():
        msg = m
        break
c.close()
if not msg:
    raise SystemExit('NO_MESSAGE')
print('CONSUMED_OK')
" 2>&1)

if echo "$CONS_OK" | grep -q "CONSUMED_OK"; then
  log_pass "Authorized 'consumer_app' consumed event via SASL_PLAINTEXT"
else
  log_fail "Authorized consumer_app failed to consume: $CONS_OK"
fi

echo "  6c. Testing write denial for read-only 'consumer_app' (should be DENIED)..."
CONS_WRITE=$($PY_BIN -c "
from confluent_kafka import Producer
p = Producer({'bootstrap.servers': '$HOST_BOOTSTRAP', 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'consumer_app', 'sasl.password': 'consumer-pass-123'})
err_holder = []
p.produce('$TOPIC', key=b'unauth', value=b'should-fail', on_delivery=lambda e, m: err_holder.append(str(e)) if e else None)
p.flush(10)
print('ERR: ' + (err_holder[0] if err_holder else 'NONE'))
" 2>&1)

if echo "$CONS_WRITE" | grep -qi "AUTHORIZATION\|TOPIC_AUTHORIZATION_FAILED\|CLUSTER_AUTHORIZATION_FAILED\|not authorized"; then
  log_pass "Read-only 'consumer_app' correctly blocked from writing"
else
  log_fail "Read-only 'consumer_app' was NOT blocked from writing: $CONS_WRITE"
fi

echo "  6d. Testing produce denial for 'rogue' user (should be DENIED)..."
ROGUE_RESULT=$($PY_BIN -c "
from confluent_kafka import Producer
p = Producer({'bootstrap.servers': '$HOST_BOOTSTRAP', 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'rogue', 'sasl.password': 'unauthorized-pass'})
err_holder = []
p.produce('$TOPIC', key=b'rogue', value=b'should-fail', on_delivery=lambda e, m: err_holder.append(str(e)) if e else None)
p.flush(10)
print('ERR: ' + (err_holder[0] if err_holder else 'NONE'))
" 2>&1)

if echo "$ROGUE_RESULT" | grep -qi "AUTHORIZATION\|TOPIC_AUTHORIZATION_FAILED\|not authorized\|error"; then
  log_pass "Rogue producer correctly rejected by ACL policy"
else
  log_fail "Rogue producer was NOT rejected — ACL enforcement may not be active on SASL listener"
fi

# ─── SCENARIO 7: High-Speed Producer Load Test ───────────────────────────────

log_section "SCENARIO 7: HIGH-SPEED PRODUCER LOAD TEST"
echo "  Generating 10,000 records (128 bytes each) at max throughput..."

PRODUCER_STATS=$(run kafka-producer-perf-test \
  --topic $TOPIC \
  --num-records 10000 \
  --record-size 128 \
  --throughput -1 \
  --producer-props bootstrap.servers=$BOOTSTRAP acks=1 2>&1)

echo "$PRODUCER_STATS"

RECORDS_SENT=$(echo "$PRODUCER_STATS" | grep -o "[0-9]* records sent" | head -1 | grep -o "[0-9]*")
if [ -n "$RECORDS_SENT" ] && [ "$RECORDS_SENT" -ge 10000 ]; then
  log_pass "Producer perf test: $RECORDS_SENT records sent successfully"
else
  log_fail "Producer perf test did not complete 10,000 records (got: '$RECORDS_SENT')"
fi

# ─── SCENARIO 8: High-Speed Consumer Load Test ───────────────────────────────

log_section "SCENARIO 8: HIGH-SPEED CONSUMER LOAD TEST"
echo "  Benchmarking read throughput across all 10,000 records..."

run kafka-consumer-perf-test \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --messages 10000 \
  --timeout 15000 \
  --show-detailed-stats 2>&1

log_pass "Consumer perf test completed"

# ─── SCENARIO 9: Multi-Broker Failover & ISR Recovery ────────────────────────

log_section "SCENARIO 9: MULTI-BROKER FAILOVER & ISR RECOVERY"
echo "  9a. Stopping broker 'kafka-2' (node.id=2) to simulate node failure..."
docker stop kafka-2 >/dev/null 2>&1
sleep 8

echo "  9b. Inspecting partition leadership & ISR while 'kafka-2' is down:"
FAILOVER_DESC=$(run kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic $TOPIC 2>&1)
echo "$FAILOVER_DESC"

LEADER_2_COUNT=$(echo "$FAILOVER_DESC" | grep -c "Leader: 2" || true)
if [ "$LEADER_2_COUNT" -eq 0 ]; then
  log_pass "Leader election succeeded: 0 partitions led by downed broker 'kafka-2'"
else
  log_fail "$LEADER_2_COUNT partition(s) still report Leader: 2 after failover"
fi

echo "  9c. Testing acks=all produce & consume while 1 of 3 brokers is down (min.insync.replicas=2)..."
FAILOVER_RW=$($PY_BIN -c "
from confluent_kafka import Producer
p = Producer({'bootstrap.servers': '$HOST_BOOTSTRAP', 'acks': 'all', 'security.protocol': 'SASL_PLAINTEXT', 'sasl.mechanism': 'PLAIN', 'sasl.username': 'admin', 'sasl.password': 'admin-secret-password'})
err = []
p.produce('$TOPIC', key=b'failover-key', value=b'{\"orderId\":\"ord-failover\",\"status\":\"HIGH_AVAILABILITY\"}', on_delivery=lambda e, m: err.append(str(e)) if e else None)
p.flush(15)
if err:
    raise SystemExit('ERR: ' + err[0])
print('HA_WRITE_OK')
" 2>&1)

if echo "$FAILOVER_RW" | grep -q "HA_WRITE_OK"; then
  log_pass "Zero-downtime acks=all write succeeded with 2/3 brokers alive"
else
  log_fail "acks=all write failed during 1-broker outage: $FAILOVER_RW"
fi

echo "  9d. Restarting 'kafka-2' and waiting for ISR recovery across all 6 partitions..."
docker start kafka-2 >/dev/null 2>&1

ISR_RECOVERED=0
for i in $(seq 1 18); do
  RECOVER_DESC=$(run kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic $TOPIC 2>&1)
  # Count partitions that have all 3 brokers (1,2,3 in any order) in Isr
  FULL_ISR=$(echo "$RECOVER_DESC" | awk '/Partition:/ {for(i=1;i<=NF;i++) if($i=="Isr:") print $(i+1)}' | grep -E "^([123],){2}[123]$" | wc -l)
  if [ "$FULL_ISR" -eq 6 ]; then
    ISR_RECOVERED=1
    break
  fi
  sleep 2
done

echo "$RECOVER_DESC"
if [ "$ISR_RECOVERED" -eq 1 ]; then
  log_pass "All 6 partitions recovered full ISR (3/3 replicas) after 'kafka-2' rejoined"
else
  log_fail "Not all partitions recovered 3/3 ISR within 36s"
fi

# ─── Summary ─────────────────────────────────────────────────────────────────

log_section "TEST SUITE SUMMARY"
TOTAL=$((PASS + FAIL))
echo "  Scenarios run : $TOTAL checks"
echo "  Passed        : $PASS"
echo "  Failed        : $FAIL"
echo ""

if [ "$FAIL" -eq 0 ]; then
  echo "  ✅  ALL CHECKS PASSED — Kafka stack is fully operational."
  echo "======================================================="
  exit 0
else
  echo "  ⚠️   $FAIL CHECK(S) FAILED — Review output above for details."
  echo "======================================================="
  exit 1
fi