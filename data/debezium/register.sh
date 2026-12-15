#!/usr/bin/env bash
set -euo pipefail

CONNECT_URL="${CONNECT_URL:-http://connect:8083}"
CONNECTOR_NAME="${CONNECTOR_NAME:-vin-pg-cdc}"
CONFIG_TEMPLATE="${CONFIG_TEMPLATE:-/debezium/connector.json}"
: "${CDC_PASSWORD:?CDC_PASSWORD is required}"

echo "Waiting for Debezium Connect at ${CONNECT_URL}..."
for i in $(seq 1 60); do
  if curl -fsS "${CONNECT_URL}/connectors" >/dev/null 2>&1; then
    break
  fi
  if [ "$i" -eq 60 ]; then
    echo "Debezium Connect did not become ready in time" >&2
    exit 1
  fi
  sleep 2
done

TMP_CFG="$(mktemp)"
trap 'rm -f "$TMP_CFG"' EXIT

awk -v pw="$CDC_PASSWORD" '
BEGIN {
  gsub(/\\/, "\\\\", pw);
  gsub(/"/, "\\\"", pw);
}
{
  idx = index($0, "__CDC_PASSWORD__");
  if (idx > 0) {
    print substr($0, 1, idx - 1) pw substr($0, idx + 16);
  } else {
    print $0;
  }
}' "$CONFIG_TEMPLATE" > "$TMP_CFG"

echo "Registering connector ${CONNECTOR_NAME} idempotently..."
HTTP_CODE="$(curl -sS -o /tmp/register_resp.json -w "%{http_code}" \
  -X PUT "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/config" \
  -H "Content-Type: application/json" \
  --data-binary "@${TMP_CFG}")"

if [ "$HTTP_CODE" != "200" ] && [ "$HTTP_CODE" != "201" ]; then
  echo "Connector registration failed with HTTP ${HTTP_CODE}:" >&2
  cat /tmp/register_resp.json >&2
  rm -f /tmp/register_resp.json
  exit 1
fi
rm -f /tmp/register_resp.json

echo "Waiting for connector ${CONNECTOR_NAME} task to reach RUNNING..."
for i in $(seq 1 45); do
  STATUS_JSON="$(curl -fsS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" || true)"
  if echo "$STATUS_JSON" | grep -q '"state":"RUNNING"' && \
     echo "$STATUS_JSON" | grep -q '"tasks":\[{[^}]*"state":"RUNNING"'; then
    echo "Connector ${CONNECTOR_NAME} is RUNNING."
    exit 0
  fi
  sleep 2
done

echo "Connector ${CONNECTOR_NAME} did not reach RUNNING state:" >&2
curl -sS "${CONNECT_URL}/connectors/${CONNECTOR_NAME}/status" >&2 || true
exit 1
