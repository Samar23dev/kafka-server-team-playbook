#!/usr/bin/env bash
# =============================================================================
# run-vault-rotation-scenario.sh — Enterprise Secrets Management (3 Users)
#   Provisions 'admin', 'producer_app', and 'consumer_app' in HashiCorp Vault
#   and Kafka SASL/SCRAM-SHA-256, verifies runtime credential fetching,
#   and tests live password rotation without restarting any broker.
#
# Usage:
#   docker compose --profile enterprise up -d
#   ./run-vault-rotation-scenario.sh
# =============================================================================

CONTAINER="kafka"
BOOTSTRAP="kafka:29092,kafka-2:29092,kafka-3:29092"
VAULT_URL="http://localhost:8200"
VAULT_TOKEN="dev-root-token"
if [ -x "./.venv/bin/python" ]; then
  PY_BIN="./.venv/bin/python"
else
  PY_BIN="$(command -v python3)"
fi

TOPIC="vault-secrets-topic"
GROUP="vault-app-group"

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

put_vault_secret() {
  local user="$1"
  local pass="$2"
  local role="$3"
  curl -sf -X POST \
    -H "X-Vault-Token: $VAULT_TOKEN" \
    -H "Content-Type: application/json" \
    -d "{\"data\":{\"username\":\"$user\",\"password\":\"$pass\",\"role\":\"$role\"}}" \
    "$VAULT_URL/v1/secret/data/kafka/$user"
}

# ─── PRE-FLIGHT: Vault & Kafka Health ────────────────────────────────────────

log_section "PRE-FLIGHT: VAULT (ENTERPRISE PROFILE) & KAFKA HEALTH"

for i in $(seq 1 12); do
  V_OK=$(curl -sf "$VAULT_URL/v1/sys/health" >/dev/null 2>&1 && echo "1" || echo "0")
  K_OK=$(run_kafka kafka-cluster cluster-id --bootstrap-server "$BOOTSTRAP" >/dev/null 2>&1 && echo "1" || echo "0")
  if [ "$V_OK" = "1" ] && [ "$K_OK" = "1" ]; then
    log_pass "Vault ($VAULT_URL) and 3-broker Kafka cluster are ready"
    break
  fi
  if [ "$i" -eq 12 ]; then
    log_fail "Services not ready (Vault=$V_OK, Kafka=$K_OK). Run: docker compose --profile enterprise up -d"
    exit 1
  fi
  sleep 3
done

# ─── STEP 1: Provision 3 Users in Kafka (SCRAM-SHA-256) & Vault ──────────────

log_section "STEP 1: PROVISION 3 USERS IN KAFKA (SCRAM-SHA-256) & VAULT"
STAMP=$(date +%s)
ADMIN_PASS="AdminVault-${STAMP}"
PROD_PASS_V1="ProducerVaultV1-${STAMP}"
CONS_PASS="ConsumerVault-${STAMP}"

echo "  1a. Creating topic '$TOPIC' (3 partitions, RF=3) and least-privilege ACLs..."
run_kafka kafka-topics --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
  --topic "$TOPIC" --partitions 3 --replication-factor 3 >/dev/null 2>&1

run_kafka kafka-acls --bootstrap-server "$BOOTSTRAP" \
  --add --allow-principal "User:producer_app" \
  --operation Write --operation Describe --topic "$TOPIC" >/dev/null 2>&1
run_kafka kafka-acls --bootstrap-server "$BOOTSTRAP" \
  --add --allow-principal "User:consumer_app" \
  --operation Read --operation Describe --topic "$TOPIC" >/dev/null 2>&1
run_kafka kafka-acls --bootstrap-server "$BOOTSTRAP" \
  --add --allow-principal "User:consumer_app" \
  --operation Read --group "$GROUP" >/dev/null 2>&1

echo "  1b. Provisioning SCRAM-SHA-256 credentials for admin, producer_app, consumer_app..."
for pair in "admin:$ADMIN_PASS:super-user" "producer_app:$PROD_PASS_V1:writer" "consumer_app:$CONS_PASS:reader"; do
  u="${pair%%:*}"
  rest="${pair#*:}"
  p="${rest%%:*}"
  role="${rest#*:}"
  run_kafka kafka-configs --bootstrap-server "$BOOTSTRAP" \
    --alter --add-config "SCRAM-SHA-256=[iterations=4096,password=$p]" \
    --entity-type users --entity-name "$u" >/dev/null 2>&1
  put_vault_secret "$u" "$p" "$role" >/dev/null
  echo "    • Provisioned '$u' ($role) in Kafka SCRAM & Vault (secret/kafka/$u)"
done
sleep 2

VAULT_LIST=$(curl -sf -H "X-Vault-Token: $VAULT_TOKEN" "$VAULT_URL/v1/secret/metadata/kafka?list=true")
echo "  Vault secret/kafka keys: $VAULT_LIST"
if echo "$VAULT_LIST" | grep -q '"admin"' && echo "$VAULT_LIST" | grep -q '"producer_app"' && echo "$VAULT_LIST" | grep -q '"consumer_app"'; then
  log_pass "All 3 users (admin, producer_app, consumer_app) stored in Vault & Kafka SCRAM"
else
  log_fail "Missing users in Vault list: $VAULT_LIST"
fi

# ─── STEP 2: Runtime Fetch & End-to-End Produce/Consume via common.py ────────

log_section "STEP 2: PYTHON APPS FETCH ALL 3 PASSWORDS FROM VAULT"
E2E_OUT=$($PY_BIN -c "
import sys
sys.path.insert(0, 'python_labs')
from confluent_kafka import Producer, Consumer
from common import get_kafka_config_from_vault

# 1. Admin checks cluster metadata via Vault credentials
from confluent_kafka.admin import AdminClient
adm = AdminClient(get_kafka_config_from_vault('admin'))
md = adm.list_topics(timeout=5)
assert '$TOPIC' in md.topics, 'Topic missing'

# 2. producer_app fetches password from Vault and produces
p = Producer(get_kafka_config_from_vault('producer_app', {'acks': 'all', 'message.timeout.ms': 8000}))
errs, delivered = [], []
p.produce('$TOPIC', key=b'vault-3user', value=b'{\"msg\":\"produced by producer_app via Vault\"}',
          on_delivery=lambda e, m: errs.append(str(e)) if e else delivered.append(m.offset()))
p.flush(10)
assert not errs and delivered, f'Produce failed: {errs}'

# 3. consumer_app fetches password from Vault and consumes
c = Consumer(get_kafka_config_from_vault('consumer_app', {'group.id': '$GROUP', 'auto.offset.reset': 'earliest'}))
c.subscribe(['$TOPIC'])
got = None
for _ in range(20):
    m = c.poll(0.5)
    if m and not m.error():
        got = m.value().decode()
        break
c.close()
assert got, 'Consumer received no messages'
print('3USER_VAULT_OK: ' + got)
" 2>&1)

echo "  $E2E_OUT"
if echo "$E2E_OUT" | grep -q "3USER_VAULT_OK"; then
  log_pass "admin, producer_app, and consumer_app all authenticated using Vault passwords"
else
  log_fail "3-user Vault authentication failed: $E2E_OUT"
fi

# ─── STEP 3: Live Password Rotation for producer_app (No Broker Restart) ─────

log_section "STEP 3: LIVE PASSWORD ROTATION FOR 'producer_app'"
PROD_PASS_V2="ProducerVaultV2-${STAMP}-Rotated"

run_kafka kafka-configs --bootstrap-server "$BOOTSTRAP" \
  --alter --add-config "SCRAM-SHA-256=[iterations=4096,password=$PROD_PASS_V2]" \
  --entity-type users --entity-name "producer_app" >/dev/null 2>&1
put_vault_secret "producer_app" "$PROD_PASS_V2" "writer" >/dev/null
sleep 2

echo "  3a. Verifying stale v1 password for 'producer_app' is rejected..."
STALE_OUT=$($PY_BIN -c "
from confluent_kafka import Producer
p = Producer({
    'bootstrap.servers': 'localhost:9092,localhost:9093,localhost:9094',
    'security.protocol': 'SASL_PLAINTEXT',
    'sasl.mechanism': 'SCRAM-SHA-256',
    'sasl.username': 'producer_app',
    'sasl.password': '$PROD_PASS_V1',
    'message.timeout.ms': 5000,
})
errs = []
p.produce('$TOPIC', key=b'stale', value=b'should-fail', on_delivery=lambda e, m: errs.append(str(e)) if e else None)
p.flush(6)
print('ERR: ' + (errs[0] if errs else 'NONE'))
" 2>&1)

if echo "$STALE_OUT" | grep -qi "AUTHENTICATION\|SASL\|timed out"; then
  log_pass "Stale v1 password for 'producer_app' rejected after rotation"
else
  log_fail "Stale v1 password was NOT rejected: $STALE_OUT"
fi

echo "  3b. Verifying 'producer_app' re-fetches rotated v2 password from Vault and succeeds..."
ROT_OUT=$($PY_BIN -c "
import sys
sys.path.insert(0, 'python_labs')
from confluent_kafka import Producer
from common import get_kafka_config_from_vault

p = Producer(get_kafka_config_from_vault('producer_app', {'acks': 'all', 'message.timeout.ms': 8000}))
errs, delivered = [], []
p.produce('$TOPIC', key=b'vault-rotated', value=b'{\"msg\":\"produced with rotated Vault v2\"}',
          on_delivery=lambda e, m: errs.append(str(e)) if e else delivered.append(m.offset()))
p.flush(10)
assert not errs and delivered, f'Rotated produce failed: {errs}'
print('ROTATED_V2_OK')
" 2>&1)

if echo "$ROT_OUT" | grep -q "ROTATED_V2_OK"; then
  log_pass "'producer_app' fetched rotated v2 password from Vault and produced with zero broker restarts"
else
  log_fail "Rotated v2 produce failed: $ROT_OUT"
fi

# ─── SUMMARY ─────────────────────────────────────────────────────────────────

log_section "ENTERPRISE VAULT + SCRAM SUMMARY"
TOTAL=$((PASS + FAIL))
echo "  Checks run : $TOTAL"
echo "  Passed     : $PASS"
echo "  Failed     : $FAIL"
echo ""

if [ "$FAIL" -eq 0 ]; then
  echo "  ✅  ALL ENTERPRISE VAULT CHECKS PASSED!"
  echo "  Open http://localhost:8200/ui (token: dev-root-token) -> secret/kafka/"
  echo "======================================================="
  exit 0
else
  echo "  ⚠️   $FAIL CHECK(S) FAILED — Review output above."
  echo "======================================================="
  exit 1
fi
