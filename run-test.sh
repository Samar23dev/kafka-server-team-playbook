#!/usr/bin/env bash

CONTAINER="kafka"
BOOTSTRAP="kafka:29092"
TOPIC="active-smoke-topic"

echo "=== 1. Creating Topic ==="
docker exec -it $CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP --create --if-not-exists --topic $TOPIC --partitions 3 --replication-factor 1

echo ""
echo "=== 2. Listing Topics ==="
docker exec -it $CONTAINER kafka-topics --bootstrap-server $BOOTSTRAP --list

echo ""
echo "=== 3. Sending 3 Test Messages ==="
docker exec -i $CONTAINER kafka-console-producer --bootstrap-server $BOOTSTRAP --topic $TOPIC << 'DATA'
message-1: Hello from Ubuntu
message-2: Kafka running on Docker
message-3: Test complete
DATA
echo "Produced 3 messages."

echo ""
echo "=== 4. Reading Messages Back ==="
docker exec -it $CONTAINER kafka-console-consumer --bootstrap-server $BOOTSTRAP --topic $TOPIC --from-beginning --max-messages 3 --timeout-ms 5000

echo ""
echo "=== Test Completed! ==="
