#!/usr/bin/env bash
# 00-provision.sh - Create the Kind cluster, install the Postgres operator and
# start the self-service portal on http://localhost:${PORT:-5001}.
#
#   OPERATOR=edb (default)  EDB Postgres for Kubernetes; runs PostgreSQL, Postgres
#                           Extended and EPAS. Requires EDB_SUBSCRIPTION_TOKEN
#                           The token is read from $HOME/.tokens/edb_subscription_token
#                           (or the EDB_SUBSCRIPTION_TOKEN env var, which wins). It is used
#                           to pull images from docker.enterprisedb.com. No operator license is needed.
#   OPERATOR=cnpg           community CloudNativePG; PostgreSQL only, no token needed.
set -euo pipefail
cd "$(dirname "$0")"

KIND_CLUSTER=${KIND_CLUSTER:-ssp}
KUBECONFIG_FILE=${K8S_KUBECONFIG:-$PWD/kubeconfig-kind}
OPERATOR=${OPERATOR:-edb}
CNPG_VERSION=${CNPG_VERSION:-1.30.2}
EDB_PG4K_VERSION=${EDB_PG4K_VERSION:-1.30.2}
PORT=${PORT:-5001}
NAMESPACE=pg-clusters

for tool in docker kind kubectl python3; do
  command -v "$tool" >/dev/null || { echo "Error: $tool not found in PATH" >&2; exit 1; }
done
docker info >/dev/null 2>&1 || { echo "Error: Docker is not running" >&2; exit 1; }

# --- Kind cluster ------------------------------------------------------------
if kind get clusters 2>/dev/null | grep -qx "$KIND_CLUSTER"; then
  echo "Kind cluster '$KIND_CLUSTER' already exists"
else
  echo "Creating 3-node Kind cluster '$KIND_CLUSTER' ..."
  kind create cluster --name "$KIND_CLUSTER" --config k8s/kind-config.yaml --kubeconfig "$KUBECONFIG_FILE"
fi
kind export kubeconfig --name "$KIND_CLUSTER" --kubeconfig "$KUBECONFIG_FILE"
chmod 600 "$KUBECONFIG_FILE"
export KUBECONFIG="$KUBECONFIG_FILE"
kubectl taint nodes --all node-role.kubernetes.io/control-plane- >/dev/null 2>&1 || true

# --- Operator ----------------------------------------------------------------
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
TOKEN_FILE=${EDB_TOKEN_FILE:-$HOME/.tokens/edb_subscription_token}
if [ "$OPERATOR" = "edb" ]; then
  if [ -z "${EDB_SUBSCRIPTION_TOKEN:-}" ] && [ -r "$TOKEN_FILE" ]; then
    EDB_SUBSCRIPTION_TOKEN=$(tr -d '[:space:]' < "$TOKEN_FILE")
  fi
  if [ -z "${EDB_SUBSCRIPTION_TOKEN:-}" ]; then
    echo "Error: the EDB operator needs your EDB subscription token." >&2
    echo "  Put it in $TOKEN_FILE, or: export EDB_SUBSCRIPTION_TOKEN=<token>" >&2
    echo "  or run without it, PostgreSQL only: OPERATOR=cnpg ./00-provision.sh" >&2
    exit 1
  fi
  OP_NS=postgresql-operator-system; OP_DEPLOY=postgresql-operator-controller-manager
  CUR_IMG=$(kubectl get deployment "$OP_DEPLOY" -n "$OP_NS" -o jsonpath='{.spec.template.spec.containers[0].image}' 2>/dev/null || true)
  if [[ "$CUR_IMG" != *":${EDB_PG4K_VERSION}" ]]; then
    echo "Installing EDB Postgres for Kubernetes ${EDB_PG4K_VERSION} (was: ${CUR_IMG:-not installed}) ..."
    kubectl apply --server-side --force-conflicts -f "https://get.enterprisedb.io/pg4k/pg4k-${EDB_PG4K_VERSION}.yaml"
  fi
  for ns in "$OP_NS" "$NAMESPACE"; do
    kubectl create secret docker-registry edb-pull -n "$ns" --docker-server=docker.enterprisedb.com \
      --docker-username=k8s --docker-password="$EDB_SUBSCRIPTION_TOKEN" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
  done
  kubectl patch serviceaccount default -n "$NAMESPACE" -p '{"imagePullSecrets":[{"name":"edb-pull"}]}' >/dev/null
  kubectl patch deployment "$OP_DEPLOY" -n "$OP_NS" --type merge \
    -p '{"spec":{"template":{"spec":{"imagePullSecrets":[{"name":"edb-pull"}]}}}}' >/dev/null
  kubectl rollout status deployment/"$OP_DEPLOY" -n "$OP_NS" --timeout=180s
else
  if ! kubectl get deployment cnpg-controller-manager -n cnpg-system >/dev/null 2>&1; then
    echo "Installing CloudNativePG ${CNPG_VERSION} ..."
    kubectl apply --server-side -f \
      "https://github.com/cloudnative-pg/cloudnative-pg/releases/download/v${CNPG_VERSION}/cnpg-${CNPG_VERSION}.yaml"
  fi
  kubectl rollout status deployment/cnpg-controller-manager -n cnpg-system --timeout=180s
fi

# --- Docker target: log in to the EDB registry so Postgres Extended / EPAS images can be pulled ----
if [ "$OPERATOR" = "edb" ] && [ -n "${EDB_SUBSCRIPTION_TOKEN:-}" ]; then
  printf '%s' "$EDB_SUBSCRIPTION_TOKEN" | docker login docker.enterprisedb.com -u k8s --password-stdin >/dev/null 2>&1 \
    && echo "Docker logged in to docker.enterprisedb.com" || echo "Note: docker login to docker.enterprisedb.com failed"
fi

# --- Portal ------------------------------------------------------------------
OLD=$(lsof -ti tcp:"$PORT" 2>/dev/null || true)
[ -n "$OLD" ] && { echo "Restarting portal on port ${PORT} ..."; kill $OLD 2>/dev/null || true; sleep 1; }
[ -d .venv ] || python3 -m venv .venv
.venv/bin/pip install -q -r requirements.txt
echo "Starting Self-Service Portal at http://localhost:${PORT} (operator: ${OPERATOR})"
PORT=$PORT OPERATOR=$OPERATOR K8S_KUBECONFIG=$KUBECONFIG_FILE NOHUP=1 \
  nohup .venv/bin/python app.py --port "$PORT" > portal.log 2>&1 &
for _ in $(seq 1 20); do
  curl -sf "http://localhost:${PORT}/api/me" >/dev/null 2>&1 && { echo "Ready: http://localhost:${PORT}"; exit 0; }
  sleep 1
done
echo "Portal did not respond; see portal.log" >&2; exit 1
