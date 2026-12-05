#!/usr/bin/env bash
# =============================================================================
# run-ecosystem-scenarios.sh — Schema Registry, Kafka Connect & Kafka Streams
# Usage: ./run-ecosystem-scenarios.sh
# =============================================================================

CONTAINER="kafka"
BOOTSTRAP="kafka:29092,kafka-2:29092,kafka-3:29092"
SCHEMA_REGISTRY_URL="http://localhost:8081"
CONNECT_URL="http://localhost:8083"
KSQLDB_URL="http://localhost:8088"

PASS=0
FAIL=0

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

run_kafka() {
  docker exec -i "$CONTAINER" "$@"
}

# ─── PRE-FLIGHT: Ecosystem Health Checks ─────────────────────────────────────

log_section "PRE-FLIGHT: ECOSYSTEM SERVICES HEALTH CHECK"

for i in $(seq 1 24); do
  SR_OK=$(curl -sf "$SCHEMA_REGISTRY_URL/subjects" >/dev/null 2>&1 && echo "1" || echo "0")
  CONN_OK=$(curl -sf "$CONNECT_URL/connectors" >/dev/null 2>&1 && echo "1" || echo "0")
  KSQL_OK=$(curl -sf "$KSQLDB_URL/info" >/dev/null 2>&1 && echo "1" || echo "0")
  if [ "$SR_OK" = "1" ] && [ "$CONN_OK" = "1" ] && [ "$KSQL_OK" = "1" ]; then
    log_pass "Schema Registry ($SCHEMA_REGISTRY_URL), Connect ($CONNECT_URL), and ksqlDB ($KSQLDB_URL) are ready"
    break
  fi
  if [ "$i" -eq 24 ]; then
    log_fail "Ecosystem services not ready after 120s (SR=$SR_OK, Connect=$CONN_OK, ksqlDB=$KSQL_OK)"
    exit 1
  fi
  echo "  [attempt $i/24] Waiting for Schema Registry, Kafka Connect & ksqlDB..."
  sleep 5
done

# ─── SCENARIO 1: Schema Registry (Avro Registration & Compatibility) ─────────

log_section "SCENARIO 1: SCHEMA REGISTRY (AVRO EVOLUTION & COMPATIBILITY)"
SUBJECT="orders-value"

# Clean previous test subject if present
curl -sf -X DELETE "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT" >/dev/null 2>&1 || true
curl -sf -X DELETE "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT?permanent=true" >/dev/null 2>&1 || true

echo "  1a. Registering Avro schema v1 for subject '$SUBJECT'..."
V1_RESP=$(curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema":"{\"type\":\"record\",\"name\":\"OrderEvent\",\"namespace\":\"com.example.orders\",\"fields\":[{\"name\":\"orderId\",\"type\":\"string\"},{\"name\":\"customerId\",\"type\":\"string\"},{\"name\":\"total\",\"type\":\"double\"}]}"}' \
  "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT/versions")
echo "  Response: $V1_RESP"

if echo "$V1_RESP" | grep -q '"id"'; then
  log_pass "Registered '$SUBJECT' v1 Avro schema"
else
  log_fail "Failed to register '$SUBJECT' v1 schema: $V1_RESP"
fi

echo "  1b. Setting BACKWARD compatibility policy..."
curl -sf -X PUT -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"compatibility":"BACKWARD"}' \
  "$SCHEMA_REGISTRY_URL/config/$SUBJECT" >/dev/null

echo "  1c. Evolving schema to v2 (adding optional 'currency' field with default)..."
V2_RESP=$(curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema":"{\"type\":\"record\",\"name\":\"OrderEvent\",\"namespace\":\"com.example.orders\",\"fields\":[{\"name\":\"orderId\",\"type\":\"string\"},{\"name\":\"customerId\",\"type\":\"string\"},{\"name\":\"total\",\"type\":\"double\"},{\"name\":\"currency\",\"type\":\"string\",\"default\":\"USD\"}]}"}' \
  "$SCHEMA_REGISTRY_URL/subjects/$SUBJECT/versions")
echo "  Response: $V2_RESP"

if echo "$V2_RESP" | grep -q '"id"'; then
  log_pass "Backward-compatible v2 schema accepted"
else
  log_fail "Backward-compatible v2 schema rejected: $V2_RESP"
fi

echo "  1d. Testing breaking v3 schema (adding required 'region' field without default)..."
COMPAT_RESP=$(curl -s -X POST -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  --data '{"schema":"{\"type\":\"record\",\"name\":\"OrderEvent\",\"namespace\":\"com.example.orders\",\"fields\":[{\"name\":\"orderId\",\"type\":\"string\"},{\"name\":\"customerId\",\"type\":\"string\"},{\"name\":\"total\",\"type\":\"double\"},{\"name\":\"currency\",\"type\":\"string\",\"default\":\"USD\"},{\"name\":\"region\",\"type\":\"string\"}]}"}' \
  "$SCHEMA_REGISTRY_URL/compatibility/subjects/$SUBJECT/versions/latest")
echo "  Response: $COMPAT_RESP"

if echo "$COMPAT_RESP" | grep -q '"is_compatible":false'; then
  log_pass "Breaking v3 schema evolution correctly rejected by BACKWARD compatibility"
else
  log_fail "Breaking v3 schema was not flagged incompatible: $COMPAT_RESP"
fi

# ─── SCENARIO 2: Kafka Connect (FileStream Source & Sink Pipeline) ───────────

log_section "SCENARIO 2: KAFKA CONNECT (FILESTREAM SOURCE & SINK PIPELINE)"
CONNECT_RUN_ID=$(date +%s)
CONNECT_TOPIC="connect-file-events-${CONNECT_RUN_ID}"
SRC_NAME="local-file-source-${CONNECT_RUN_ID}"
SINK_NAME="local-file-sink-${CONNECT_RUN_ID}"
IN_FILE="input-${CONNECT_RUN_ID}.txt"
OUT_FILE="output-${CONNECT_RUN_ID}.txt"

docker exec -u 0 kafka-connect sh -c "mkdir -p /data && chmod 777 /data && rm -f /data/input-*.txt /data/output-*.txt && : > /data/$IN_FILE && : > /data/$OUT_FILE && chmod 666 /data/$IN_FILE /data/$OUT_FILE"

# Clean up any previous connectors
for OLD_C in $(curl -sf "$CONNECT_URL/connectors" | tr -d '[]"' | tr ',' ' '); do
  curl -sf -X DELETE "$CONNECT_URL/connectors/$OLD_C" >/dev/null 2>&1 || true
done
sleep 1

run_kafka kafka-topics --bootstrap-server $BOOTSTRAP --create --if-not-exists --topic "$CONNECT_TOPIC" --partitions 2 --replication-factor 3 >/dev/null 2>&1

echo "  2a. Creating FileStreamSource connector (reads /data/$IN_FILE -> $CONNECT_TOPIC)..."
SRC_RESP=$(curl -s -X POST -H "Content-Type: application/json" \
  --data "{
    \"name\": \"$SRC_NAME\",
    \"config\": {
      \"connector.class\": \"org.apache.kafka.connect.file.FileStreamSourceConnector\",
      \"tasks.max\": \"1\",
      \"file\": \"/data/$IN_FILE\",
      \"topic\": \"$CONNECT_TOPIC\"
    }
  }" "$CONNECT_URL/connectors")

echo "  2b. Creating FileStreamSink connector (reads $CONNECT_TOPIC -> /data/$OUT_FILE)..."
SINK_RESP=$(curl -s -X POST -H "Content-Type: application/json" \
  --data "{
    \"name\": \"$SINK_NAME\",
    \"config\": {
      \"connector.class\": \"org.apache.kafka.connect.file.FileStreamSinkConnector\",
      \"tasks.max\": \"1\",
      \"file\": \"/data/$OUT_FILE\",
      \"topics\": \"$CONNECT_TOPIC\"
    }
  }" "$CONNECT_URL/connectors")

sleep 3
SRC_STATUS=$(curl -s "$CONNECT_URL/connectors/$SRC_NAME/status")
SINK_STATUS=$(curl -s "$CONNECT_URL/connectors/$SINK_NAME/status")
echo "  Source status: $SRC_STATUS"
echo "  Sink status  : $SINK_STATUS"

if echo "$SRC_STATUS" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"' && echo "$SINK_STATUS" | grep -q '"tasks":\[{"id":0,"state":"RUNNING"'; then
  log_pass "Both FileStreamSource and FileStreamSink connectors and tasks are RUNNING"
else
  log_fail "Connectors/tasks not RUNNING (src=$SRC_STATUS, sink=$SINK_STATUS)"
fi

echo "  2c. Writing 3 events to /data/$IN_FILE inside kafka-connect..."
docker exec -i kafka-connect sh -c "cat >> /data/$IN_FILE" << 'EOF'
{"event":"connect-order-1","amount":120.50}
{"event":"connect-order-2","amount":45.00}
{"event":"connect-order-3","amount":310.00}
EOF

# Wait up to 12s for Connect to stream input -> topic -> output
LINE_COUNT=0
for i in $(seq 1 12); do
  LINE_COUNT=$(docker exec kafka-connect sh -c "wc -l < /data/$OUT_FILE 2>/dev/null || echo 0" | tr -d ' \r')
  if [ "$LINE_COUNT" -ge 3 ]; then
    break
  fi
  sleep 1
done

echo "  /data/$OUT_FILE contents:"
docker exec kafka-connect cat "/data/$OUT_FILE" 2>/dev/null || true

if [ "$LINE_COUNT" -ge 3 ]; then
  log_pass "Kafka Connect streamed all 3 records end-to-end ($IN_FILE -> Kafka -> $OUT_FILE)"
else
  log_fail "Expected >= 3 lines in /data/$OUT_FILE, got $LINE_COUNT"
fi

# ─── SCENARIO 3: Kafka Streams (Filter + Stateful KTable Aggregation) ─────────

log_section "SCENARIO 3: KAFKA STREAMS (FILTER + STATEFUL KTABLE AGGREGATION)"

for T in "streams-orders-input" "streams-orders-high-value" "streams-customer-order-counts"; do
  run_kafka kafka-topics --bootstrap-server $BOOTSTRAP --delete --if-exists --topic "$T" >/dev/null 2>&1 || true
done
sleep 2

for T in "streams-orders-input" "streams-orders-high-value" "streams-customer-order-counts"; do
  run_kafka kafka-topics --bootstrap-server $BOOTSTRAP --create --topic "$T" --partitions 2 --replication-factor 3 >/dev/null 2>&1
done

echo "  3a. Compiling OrderStreamProcessor.java inside Kafka container..."
docker exec "$CONTAINER" sh -c 'rm -rf /tmp/streams_build && mkdir -p /tmp/streams_build'
docker cp ./streams_app/OrderStreamProcessor.java "$CONTAINER":/tmp/streams_build/OrderStreamProcessor.java
docker exec "$CONTAINER" javac -cp "/usr/share/java/kafka/*" /tmp/streams_build/OrderStreamProcessor.java

echo "  3b. Starting Kafka Streams topology in background..."
STREAMS_APP_ID="order-streams-processor-$(date +%s)"
docker exec -d -e STREAMS_APP_ID="$STREAMS_APP_ID" -e BOOTSTRAP_SERVERS="$BOOTSTRAP" \
  "$CONTAINER" sh -c 'java -cp "/tmp/streams_build:/usr/share/java/kafka/*" OrderStreamProcessor > /tmp/streams_build/streams.log 2>&1'

sleep 5

echo "  3c. Producing 5 keyed order events to 'streams-orders-input'..."
run_kafka kafka-console-producer \
  --bootstrap-server $BOOTSTRAP \
  --topic streams-orders-input \
  --property "parse.key=true" \
  --property "key.separator=:" << 'DATA'
cust-101:{"orderId":"s-01","total":150.00}
cust-102:{"orderId":"s-02","total":25.00}
cust-101:{"orderId":"s-03","total":220.00}
cust-103:{"orderId":"s-04","total":80.00}
cust-102:{"orderId":"s-05","total":110.00}
DATA

sleep 4

echo "  3d. Inspecting 'streams-orders-high-value' (expecting 3 orders >= 100.0)..."
HV_OUT=$(run_kafka kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic streams-orders-high-value \
  --from-beginning \
  --max-messages 3 \
  --property print.key=true \
  --timeout-ms 6000 2>&1)
echo "$HV_OUT"

if echo "$HV_OUT" | grep -q "Processed a total of 3 messages"; then
  log_pass "Kafka Streams filtered 3 high-value orders (>= 100.0) into 'streams-orders-high-value'"
else
  log_fail "Expected 3 high-value orders in 'streams-orders-high-value'"
fi

echo "  3e. Inspecting 'streams-customer-order-counts' (stateful KTable counts)..."
CNT_OUT=$(run_kafka kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic streams-customer-order-counts \
  --from-beginning \
  --max-messages 5 \
  --property print.key=true \
  --timeout-ms 6000 2>&1)
echo "$CNT_OUT"

if echo "$CNT_OUT" | grep -q "total_orders=2"; then
  log_pass "Kafka Streams stateful KTable emitted aggregated customer counts (total_orders=2)"
else
  log_fail "Expected aggregated customer counts in 'streams-customer-order-counts'"
fi

# Stop background streams process cleanly
docker exec "$CONTAINER" pkill -f OrderStreamProcessor >/dev/null 2>&1 || true

# ─── SCENARIO 4: ksqlDB (Streams, Persistent Queries & Pull Queries) ──────────

log_section "SCENARIO 4: ksqlDB (STREAMS, PERSISTENT FILTERING & PULL QUERIES)"
KSQL_RAW_TOPIC="ksql-orders-raw"

# Clean previous ksqlDB objects if re-running
curl -sf -X POST -H "Content-Type: application/vnd.ksql.v1+json" \
  --data '{"ksql":"TERMINATE ALL;"}' "$KSQLDB_URL/ksql" >/dev/null 2>&1 || true
curl -sf -X POST -H "Content-Type: application/vnd.ksql.v1+json" \
  --data '{"ksql":"DROP TABLE IF EXISTS ksql_customer_totals DELETE TOPIC; DROP STREAM IF EXISTS ksql_vip_orders DELETE TOPIC; DROP STREAM IF EXISTS ksql_orders_stream;"}' \
  "$KSQLDB_URL/ksql" >/dev/null 2>&1 || true

run_kafka kafka-topics --bootstrap-server $BOOTSTRAP --delete --if-exists --topic "$KSQL_RAW_TOPIC" >/dev/null 2>&1 || true
sleep 2
run_kafka kafka-topics --bootstrap-server $BOOTSTRAP --create --if-not-exists --topic "$KSQL_RAW_TOPIC" --partitions 2 --replication-factor 3 >/dev/null 2>&1
sleep 2

echo "  4a. Creating ksqlDB source stream 'ksql_orders_stream'..."
KSQL_CREATE=$(curl -s -X POST -H "Content-Type: application/vnd.ksql.v1+json" \
  --data "{\"ksql\":\"CREATE STREAM ksql_orders_stream (orderId VARCHAR, customerId VARCHAR, total DOUBLE, status VARCHAR) WITH (KAFKA_TOPIC='$KSQL_RAW_TOPIC', PARTITIONS=2, REPLICAS=3, VALUE_FORMAT='JSON');\"}" \
  "$KSQLDB_URL/ksql")

if echo "$KSQL_CREATE" | grep -q '"status":"SUCCESS"'; then
  log_pass "Created ksqlDB stream 'ksql_orders_stream'"
else
  log_fail "Failed to create 'ksql_orders_stream': $KSQL_CREATE"
fi

echo "  4b. Creating persistent filtered stream 'ksql_vip_orders' (total >= 100)..."
KSQL_VIP=$(curl -s -X POST -H "Content-Type: application/vnd.ksql.v1+json" \
  --data '{"ksql":"CREATE STREAM ksql_vip_orders AS SELECT orderId, customerId, total, status FROM ksql_orders_stream WHERE total >= 100.0 EMIT CHANGES;","streamsProperties":{"ksql.streams.auto.offset.reset":"earliest"}}' \
  "$KSQLDB_URL/ksql")

if echo "$KSQL_VIP" | grep -q '"status":"SUCCESS"'; then
  log_pass "Started persistent query 'ksql_vip_orders'"
else
  log_fail "Failed to start 'ksql_vip_orders': $KSQL_VIP"
fi

echo "  4c. Creating materialized table 'ksql_customer_totals' (GROUP BY customerId)..."
KSQL_TBL=$(curl -s -X POST -H "Content-Type: application/vnd.ksql.v1+json" \
  --data '{"ksql":"CREATE TABLE ksql_customer_totals AS SELECT customerId, COUNT(*) AS order_count, SUM(total) AS total_spent FROM ksql_orders_stream GROUP BY customerId EMIT CHANGES;","streamsProperties":{"ksql.streams.auto.offset.reset":"earliest"}}' \
  "$KSQLDB_URL/ksql")

if echo "$KSQL_TBL" | grep -q '"status":"SUCCESS"'; then
  log_pass "Started materialized table 'ksql_customer_totals'"
else
  log_fail "Failed to start 'ksql_customer_totals': $KSQL_TBL"
fi

echo "  4d. Producing 4 JSON order events to '$KSQL_RAW_TOPIC'..."
run_kafka kafka-console-producer --bootstrap-server $BOOTSTRAP --topic "$KSQL_RAW_TOPIC" << 'DATA'
{"orderId":"k-01","customerId":"cust-101","total":150.0,"status":"CREATED"}
{"orderId":"k-02","customerId":"cust-102","total":35.0,"status":"CREATED"}
{"orderId":"k-03","customerId":"cust-101","total":220.0,"status":"PAID"}
{"orderId":"k-04","customerId":"cust-103","total":49.5,"status":"CREATED"}
DATA

sleep 5

echo "  4e. Running ksqlDB pull query for cust-101 on 'ksql_customer_totals'..."
PULL_RESP=$(curl -s -X POST -H "Content-Type: application/vnd.ksql.v1+json" \
  --data '{"ksql":"SELECT CUSTOMERID, ORDER_COUNT, TOTAL_SPENT FROM ksql_customer_totals WHERE CUSTOMERID='\''cust-101'\'';"}' \
  "$KSQLDB_URL/query")
echo "  Pull query response: $PULL_RESP"

if echo "$PULL_RESP" | grep -q 'cust-101' && echo "$PULL_RESP" | grep -q '370.0'; then
  log_pass "ksqlDB pull query returned exact aggregate for cust-101 (order_count=2, total_spent=370.0)"
else
  log_fail "ksqlDB pull query did not return expected aggregate: $PULL_RESP"
fi

echo "  4f. Verifying 'KSQL_VIP_ORDERS' topic contains only orders >= 100.0..."
VIP_OUT=$(run_kafka kafka-console-consumer \
  --bootstrap-server $BOOTSTRAP \
  --topic KSQL_VIP_ORDERS \
  --from-beginning \
  --max-messages 2 \
  --timeout-ms 6000 2>&1)
echo "$VIP_OUT"

if echo "$VIP_OUT" | grep -q "Processed a total of 2 messages"; then
  log_pass "ksqlDB persistent stream emitted 2 high-value orders to 'KSQL_VIP_ORDERS'"
else
  log_fail "Expected 2 high-value orders in 'KSQL_VIP_ORDERS'"
fi

# ─── SUMMARY ─────────────────────────────────────────────────────────────────

log_section "ECOSYSTEM SCENARIOS SUMMARY"
TOTAL=$((PASS + FAIL))
echo "  Checks run : $TOTAL"
echo "  Passed     : $PASS"
echo "  Failed     : $FAIL"
echo ""

if [ "$FAIL" -eq 0 ]; then
  echo "  ✅  ALL ECOSYSTEM SCENARIOS PASSED!"
  echo "======================================================="
  exit 0
else
  echo "  ⚠️   $FAIL CHECK(S) FAILED — Review output above."
  echo "======================================================="
  exit 1
fi
