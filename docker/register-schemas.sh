#!/bin/bash
# =============================================================================
# register-schemas.sh
#
# Registers all JSON Schemas from schemas/ into Schema Registry.
# Run this in CI BEFORE deploying any service.
#
# Usage:
#   ./docker/register-schemas.sh                          # local dev
#   SCHEMA_REGISTRY_URL=http://sr:8081 ./register-schemas.sh  # CI/k8s
#
# Exit codes:
#   0 — all schemas registered (or already up-to-date)
#   1 — compatibility violation or registry unreachable
# =============================================================================
set -euo pipefail

SR="${SCHEMA_REGISTRY_URL:-http://localhost:8081}"
SCHEMAS_DIR="$(cd "$(dirname "$0")/../schemas" && pwd)"
COMPATIBILITY="${SCHEMA_COMPATIBILITY:-BACKWARD}"

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; NC='\033[0m'

# ── Wait for Schema Registry to be ready ─────────────────────────────────────
echo "Waiting for Schema Registry at $SR ..."
for i in $(seq 1 30); do
  if curl -sf "$SR/subjects" > /dev/null 2>&1; then
    echo -e "${GREEN}Schema Registry is ready.${NC}"
    break
  fi
  if [ "$i" -eq 30 ]; then
    echo -e "${RED}Schema Registry not ready after 30s — aborting.${NC}"
    exit 1
  fi
  sleep 1
done

# ── Set global compatibility mode ─────────────────────────────────────────────
echo ""
echo "Setting global compatibility to $COMPATIBILITY ..."
curl -sf -X PUT "$SR/config" \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d "{\"compatibility\":\"$COMPATIBILITY\"}" | jq -r '"  Global compatibility: " + .compatibility'

# ── Register each schema file ─────────────────────────────────────────────────
echo ""
echo "Registering schemas from $SCHEMAS_DIR ..."
echo ""

SUCCESS=0
FAILURE=0

for schema_file in "$SCHEMAS_DIR"/*.json; do
  [ -f "$schema_file" ] || continue

  # Subject name = filename without .json extension
  # e.g. "orders.created-value.json" → subject "orders.created-value"
  subject=$(basename "$schema_file" .json)

  # ── Check compatibility before registering ────────────────────────────────
  # POST to /compatibility first — returns {"is_compatible": true/false}
  # This is what the registry WOULD do on register — we run it explicitly
  # to get a clear error message in CI before touching anything.
  existing_versions=$(curl -sf "$SR/subjects/$subject/versions" 2>/dev/null || echo "[]")

  if [ "$existing_versions" != "[]" ] && [ -n "$existing_versions" ]; then
    compat_result=$(curl -sf -X POST \
      "$SR/compatibility/subjects/$subject/versions/latest" \
      -H "Content-Type: application/vnd.schemaregistry.v1+json" \
      -d "{\"schemaType\":\"JSON\",\"schema\":$(jq -Rs . < "$schema_file")}" \
      2>/dev/null || echo '{"is_compatible":false,"error":"compatibility check failed"}')

    is_compatible=$(echo "$compat_result" | jq -r '.is_compatible // false')

    if [ "$is_compatible" != "true" ]; then
      echo -e "${RED}  ✗ $subject — INCOMPATIBLE with existing schema${NC}"
      echo -e "${RED}    Details: $compat_result${NC}"
      FAILURE=$((FAILURE + 1))
      continue
    fi
  fi

  # ── Register the schema ────────────────────────────────────────────────────
  response=$(curl -sf -X POST \
    "$SR/subjects/$subject/versions" \
    -H "Content-Type: application/vnd.schemaregistry.v1+json" \
    -d "{\"schemaType\":\"JSON\",\"schema\":$(jq -Rs . < "$schema_file")}" \
    2>&1)

  if echo "$response" | jq -e '.id' > /dev/null 2>&1; then
    schema_id=$(echo "$response" | jq -r '.id')
    echo -e "${GREEN}  ✓ $subject (schema id: $schema_id)${NC}"
    SUCCESS=$((SUCCESS + 1))
  elif echo "$response" | jq -e '.error_code' > /dev/null 2>&1; then
    error_code=$(echo "$response" | jq -r '.error_code')
    message=$(echo "$response" | jq -r '.message')
    # Error 409 = schema already registered and identical — not a real error
    if [ "$error_code" = "409" ]; then
      echo -e "${YELLOW}  ~ $subject (already registered, no change)${NC}"
      SUCCESS=$((SUCCESS + 1))
    else
      echo -e "${RED}  ✗ $subject — Error $error_code: $message${NC}"
      FAILURE=$((FAILURE + 1))
    fi
  else
    echo -e "${RED}  ✗ $subject — Unexpected response: $response${NC}"
    FAILURE=$((FAILURE + 1))
  fi
done

# ── Summary ───────────────────────────────────────────────────────────────────
echo ""
echo "─────────────────────────────────────────────"
echo -e "  ${GREEN}Registered / unchanged: $SUCCESS${NC}"
[ "$FAILURE" -gt 0 ] && echo -e "  ${RED}Failed / incompatible: $FAILURE${NC}"
echo "─────────────────────────────────────────────"

if [ "$FAILURE" -gt 0 ]; then
  echo -e "${RED}Schema registration failed — do NOT deploy services.${NC}"
  exit 1
fi

echo -e "${GREEN}All schemas registered. Safe to deploy.${NC}"
exit 0
