#!/bin/bash
# =============================================================================
# deploy.sh — KafkaDotnet full cluster deployment
#
# Applies all Kubernetes manifests in correct dependency order.
# Each step waits for readiness before proceeding.
#
# Usage:
#   ./deploy.sh                    # full deploy
#   ./deploy.sh --skip-infra       # skip postgres/redis (already running)
#   ./deploy.sh --skip-kafka       # skip Kafka (already running)
#   ./deploy.sh --services-only    # only redeploy application services
# =============================================================================
set -euo pipefail

RED='\033[0;31m'; GREEN='\033[0;32m'; YELLOW='\033[1;33m'; BLUE='\033[0;34m'; NC='\033[0m'
SKIP_INFRA=false; SKIP_KAFKA=false; SERVICES_ONLY=false

for arg in "$@"; do
  case $arg in
    --skip-infra)    SKIP_INFRA=true ;;
    --skip-kafka)    SKIP_KAFKA=true ;;
    --services-only) SERVICES_ONLY=true; SKIP_INFRA=true; SKIP_KAFKA=true ;;
  esac
done

step() { echo -e "${BLUE}▶ $1${NC}"; }
ok()   { echo -e "${GREEN}✓ $1${NC}"; }
warn() { echo -e "${YELLOW}⚠ $1${NC}"; }
fail() { echo -e "${RED}✗ $1${NC}"; exit 1; }

wait_ready() {
  local label=$1 ns=$2 timeout=${3:-120}
  step "Waiting for $label in $ns..."
  kubectl wait --for=condition=ready pod -l "$label" -n "$ns" --timeout="${timeout}s" \
    || fail "$label pods not ready after ${timeout}s"
  ok "$label ready"
}

wait_job() {
  local job=$1 ns=$2 timeout=${3:-300}
  step "Waiting for Job $job..."
  kubectl wait --for=condition=complete job/"$job" -n "$ns" --timeout="${timeout}s" \
    || fail "Job $job failed after ${timeout}s"
  ok "Job $job complete"
}

# ── STEP 0: Namespaces ────────────────────────────────────────────────────────
step "Namespaces..."
kubectl apply -f k8s/namespaces/namespaces.yaml && ok "Namespaces ready"

# ── STEP 1: Secrets ───────────────────────────────────────────────────────────
step "Secrets..."
kubectl apply -f k8s/infra/secrets.yaml
warn "Replace <base64_...> placeholders in k8s/infra/secrets.yaml before production!"

# ── STEP 2: Network policies ──────────────────────────────────────────────────
kubectl apply -f k8s/network-policies/network-policies.yaml && ok "Network policies applied"

# ── STEP 3: ConfigMaps ───────────────────────────────────────────────────────
kubectl apply -f k8s/configmaps/shared-configmaps.yaml && ok "ConfigMaps applied"

# ── STEP 4: Infra ─────────────────────────────────────────────────────────────
if [ "$SKIP_INFRA" = false ]; then
  step "PostgreSQL..."
  kubectl apply -f k8s/infra/postgres.yaml
  wait_ready "app=postgres" infra 180

  step "Flyway migrations..."
  kubectl delete job flyway-migrate -n infra --ignore-not-found=true
  kubectl apply -f k8s/infra/flyway-job.yaml
  wait_job flyway-migrate infra 300

  step "Redis..."
  kubectl apply -f k8s/infra/redis.yaml
  wait_ready "app=redis" infra 120
else
  warn "Skipping infra"
fi

# ── STEP 5: Kafka ─────────────────────────────────────────────────────────────
if [ "$SKIP_KAFKA" = false ]; then
  step "Kafka brokers..."
  kubectl apply -f k8s/kafka/kafka-statefulset.yaml
  wait_ready "app=kafka" kafka 300

  step "Schema Registry..."
  kubectl apply -f k8s/kafka/schema-registry.yaml
  wait_ready "app=schema-registry" kafka 120

  step "Schema registration Job..."
  kubectl delete job schema-registration -n kafka --ignore-not-found=true
  kubectl apply -f k8s/kafka/schema-configmaps.yaml
  wait_job schema-registration kafka 120

  step "Kafka Connect..."
  wait_ready "app=kafka-connect" kafka 120

  step "Debezium connector Job..."
  kubectl delete job register-debezium-connector -n kafka --ignore-not-found=true
  kubectl apply -f k8s/kafka/debezium-connector-job.yaml
  wait_job register-debezium-connector kafka 120
else
  warn "Skipping Kafka"
fi

# ── STEP 6: Services ──────────────────────────────────────────────────────────
step "Application services..."
kubectl apply -f k8s/services/order-service.yaml
kubectl apply -f k8s/services/inventory-service.yaml
kubectl apply -f k8s/services/payment-service.yaml
kubectl apply -f k8s/services/notification-service.yaml
wait_ready "app=order-service"        services 120
wait_ready "app=inventory-service"    services 120
wait_ready "app=payment-service"      services 120
wait_ready "app=notification-service" services 120

# ── STEP 7: Ingress ───────────────────────────────────────────────────────────
kubectl apply -f k8s/ingress/ingress.yaml && ok "Ingress applied"

# ── STEP 8: Monitoring ────────────────────────────────────────────────────────
step "Monitoring stack..."
kubectl apply -f k8s/monitoring/prometheus.yaml
kubectl apply -f k8s/monitoring/grafana.yaml
wait_ready "app=prometheus" monitoring 120
wait_ready "app=grafana"    monitoring 120

echo ""
echo -e "${GREEN}════════════════════════════════════════════════════════${NC}"
echo -e "${GREEN}  Deployed successfully!${NC}"
echo -e "${GREEN}════════════════════════════════════════════════════════${NC}"
echo "  API:        https://api.kafkadotnet.example.com/api/orders"
echo "  Grafana:    http://grafana.kafkadotnet.internal:3000"
echo "  Prometheus: http://prometheus.kafkadotnet.internal:9090"
echo ""
echo "  kubectl get pods -A"
