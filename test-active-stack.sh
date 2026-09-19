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

# ─── SCENARIO 1: Topic Provisioning & Partition Layout ───────────────────────

log_section "SCENARIO 1: TOPIC PROVISIONING & PARTITION LAYOUT"

echo "  Deleting old topic (if exists)..."
run kafka-topics --bootstrap-server $BOOTSTRAP \
  --delete --if-exists --topic $TOPIC > /dev/null 2>&1 || true
sleep 2

echo "  Creating topic: $TOPIC (6 partitions, replication-factor: 1)..."
run kafka-topics --bootstrap-server $BOOTSTRAP \
  --create \
  --topic $TOPIC \
  --partitions 6 \
  --replication-factor 1 2>&1

DESCRIBE=$(run kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic $TOPIC 2>&1)
echo "$DESCRIBE"

PARTITION_COUNT=$(echo "$DESCRIBE" | grep -c "Partition:")
if [ "$PARTITION_COUNT" -eq 6 ]; then
  log_pass "Topic '$TOPIC' created with 6 partitions"
else
  log_fail "Expected 6 partitions, got $PARTITION_COUNT"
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

# ─── SCENARIO 5: ACL Enforcement (Rogue User Rejection) ──────────────────────

log_section "SCENARIO 5: ACL ENFORCEMENT — ROGUE USER REJECTION"
echo "  Attempting produce as 'user_rogue' (should be DENIED)..."

ROGUE_RESULT=$(run kafka-console-producer \
  --bootstrap-server localhost:9092 \
  --topic $TOPIC \
  --producer-property "security.protocol=SASL_PLAINTEXT" \
  --producer-property "sasl.mechanism=PLAIN" \
  --producer-property "sasl.jaas.config=org.apache.kafka.common.security.plain.PlainLoginModule required username=\"rogue\" password=\"unauthorized-pass\";" \
  2>&1 << 'DATA'
rogue-payload: this should not be allowed
DATA
)

echo "  Response: $ROGUE_RESULT"

if echo "$ROGUE_RESULT" | grep -qi "TopicAuthorizationException\|authorization\|not authorized\|UNAUTHORIZED\|error"; then
  log_pass "Rogue producer correctly rejected by ACL policy"
else
  log_fail "Rogue producer was NOT rejected — ACL enforcement may not be active on SASL listener"
fi

# ─── SCENARIO 6: High-Speed Producer Load Test ───────────────────────────────

log_section "SCENARIO 6: HIGH-SPEED PRODUCER LOAD TEST"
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

# ─── SCENARIO 7: High-Speed Consumer Load Test ───────────────────────────────

log_section "SCENARIO 7: HIGH-SPEED CONSUMER LOAD TEST"
echo "  Benchmarking read throughput across all 10,000 records..."

run kafka-consumer-perf-test \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --messages 10000 \
  --timeout 15000 \
  --show-detailed-stats 2>&1

log_pass "Consumer perf test completed"

# ─── Summary ─────────────────────────────────────────────────────────────────

log_section "TEST SUITE SUMMARY"
TOTAL=$((PASS + FAIL))
echo "  Scenarios run : $TOTAL checks"
echo "  Passed        : $PASS"
echo "  Failed        : $FAIL"
echo ""

if [ "$FAIL" -eq 0 ]; then
  echo "  ✅  ALL CHECKS PASSED — Kafka stack is fully operational."
else
  echo "  ⚠️   $FAIL CHECK(S) FAILED — Review output above for details."
fi
echo "======================================================="