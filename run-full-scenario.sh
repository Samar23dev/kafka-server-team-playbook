#!/usr/bin/env bash

CONTAINER="kafka"
BOOTSTRAP="kafka:29092,kafka-2:29092,kafka-3:29092"
TOPIC="orders-workload"
GROUP="billing-service-group"

echo "======================================================="
echo " [SCENARIO 1] TOPIC PROVISIONING & PARTITION LAYOUT"
echo "======================================================="
docker exec -i $CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP --delete --if-exists --topic $TOPIC > /dev/null 2>&1 || true
sleep 2

echo "Creating topic: $TOPIC (6 Partitions, Replication: 3)..."
docker exec -i $CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP --create \
  --topic $TOPIC \
  --partitions 6 \
  --replication-factor 3

docker exec -i $CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP --describe --topic $TOPIC

echo ""
echo "======================================================="
echo " [SCENARIO 2] PRODUCING REALISTIC E-COMMERCE EVENTS"
echo "======================================================="
echo "Streaming keyed order transitions..."
docker exec -i $CONTAINER kafka-console-producer --bootstrap-server $BOOTSTRAP \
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
echo "Sample order stream committed."

echo ""
echo "======================================================="
echo " [SCENARIO 3] CONSUMER GROUP PROCESSING & LAG"
echo "======================================================="
echo "Consuming records via consumer group: $GROUP..."
docker exec -i $CONTAINER kafka-console-consumer --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --group $GROUP \
  --from-beginning \
  --max-messages 7 \
  --property print.key=true \
  --property print.partition=true \
  --property print.offset=true \
  --timeout-ms 5000

echo ""
echo "Inspecting consumer group commit status & lag across all 6 partitions:"
docker exec -i $CONTAINER kafka-consumer-groups --bootstrap-server $BOOTSTRAP \
  --describe --group $GROUP

echo ""
echo "======================================================="
echo " [SCENARIO 4] EVENT SOURCING / OFFSET REWIND REPLAY"
echo "======================================================="
echo "Resetting consumer group offsets back to earliest position..."
docker exec -i $CONTAINER kafka-consumer-groups --bootstrap-server $BOOTSTRAP \
  --group $GROUP \
  --topic $TOPIC \
  --reset-offsets --to-earliest --execute

echo "Replaying first 2 messages after offset rewind:"
docker exec -i $CONTAINER kafka-console-consumer --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --group $GROUP \
  --max-messages 2 \
  --property print.key=true \
  --property print.offset=true \
  --timeout-ms 5000

echo ""
echo "======================================================="
echo " [SCENARIO 5] HIGH-SPEED PRODUCER LOAD TEST"
echo "======================================================="
echo "Generating 10,000 synthetic records (128 bytes each) at max throughput..."
docker exec -i $CONTAINER kafka-producer-perf-test \
  --topic $TOPIC \
  --num-records 10000 \
  --record-size 128 \
  --throughput -1 \
  --producer-props bootstrap.servers=$BOOTSTRAP acks=1

echo ""
echo "======================================================="
echo " [SCENARIO 6] HIGH-SPEED CONSUMER LOAD TEST"
echo "======================================================="
echo "Benchmarking broker read speed across the 10,000 generated records..."
docker exec -i $CONTAINER kafka-consumer-perf-test \
  --bootstrap-server $BOOTSTRAP \
  --topic $TOPIC \
  --messages 10000 \
  --timeout 10000 \
  --show-detailed-stats

echo ""
echo "======================================================="
echo "  ✓ FULL SCENARIO COMPLETED SUCCESSFULLY!"
echo "======================================================="
