#!/usr/bin/env bash
# Deploys itemwatch with three replicas on a local kind cluster and checks, against the
# running pods, what the README promises about leadership:
#   1. exactly one replica holds the ledger lock;
#   2. alerts flow end to end (simulator -> ledger -> leader -> API behind the Service);
#   3. deleting the leader (SIGTERM) hands the lock to another replica;
#   4. killing the leader without notice (SIGKILL) does too;
#   5. a rolling restart of every replica ends with exactly one leader again.
#
# Needs docker, kind and kubectl. Reuses the cluster if it exists; KEEP=1 leaves it up.
set -euo pipefail

CLUSTER=${CLUSTER:-itemwatch}
NS=itemwatch
IMAGE=itemwatch:k8s
FAILOVER_MAX=${FAILOVER_MAX:-30}
cd "$(dirname "$0")/.."

step() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; kubectl -n "$NS" get pods -o wide >&2 || true; exit 1; }
k() { kubectl -n "$NS" "$@"; }

step "cluster"
if ! kind get clusters 2>/dev/null | grep -qx "$CLUSTER"; then
  kind create cluster --name "$CLUSTER" --wait 120s
fi
kubectl config use-context "kind-$CLUSTER" >/dev/null
if [ "${KEEP:-0}" != 1 ]; then
  trap 'kubectl delete namespace "$NS" --wait=false >/dev/null 2>&1 || true' EXIT
fi

step "image"
docker build -q -t "$IMAGE" .
kind load docker-image "$IMAGE" --name "$CLUSTER"

step "dependencies"
kubectl apply -k deploy/kubernetes/demo/deps
k create configmap mariadb-init \
  --from-file=10-game.sql=testdata/game_schema.sql \
  --from-file=20-state.sql=testdata/state_db.sql \
  --dry-run=client -o yaml | kubectl apply -f -
k rollout status deploy/mariadb --timeout=300s
k rollout status deploy/redis --timeout=120s

step "itemwatch"
kubectl apply -k deploy/kubernetes/demo
k rollout status deploy/itemwatch --timeout=300s
k rollout status deploy/ledgersim --timeout=120s

# distroless has no shell or curl: a throwaway pod reads every replica directly.
k delete pod probe --ignore-not-found --wait=true >/dev/null
k run probe --image=curlimages/curl:8.11.1 --restart=Never --command -- sleep 3600 >/dev/null
k wait --for=condition=Ready pod/probe --timeout=120s >/dev/null

# Prints the name of every running, non-terminating replica whose itemwatch_leader is 1.
leaders() {
  local pods name ip value
  pods=$(k get pods -l app.kubernetes.io/name=itemwatch \
    -o jsonpath='{range .items[?(@.status.phase=="Running")]}{.metadata.name} {.status.podIP} {.metadata.deletionTimestamp}{"\n"}{end}')
  while read -r name ip deleting; do
    [ -n "$name" ] && [ -z "$deleting" ] || continue
    value=$(k exec probe -- curl -fsS --max-time 3 "http://$ip:8080/metrics" 2>/dev/null \
      | awk '$1 == "itemwatch_leader" { print $2 }') || true
    [ "$value" = 1 ] && echo "$name"
  done <<<"$pods"
  return 0
}

# Waits until exactly one replica leads and prints it; fails after $1 seconds.
one_leader() {
  local limit=$1 start=$SECONDS found count
  while :; do
    found=$(leaders)
    count=$(grep -c . <<<"$found" || true)
    if [ "$count" = 1 ]; then echo "$found"; return 0; fi
    if [ $((SECONDS - start)) -ge "$limit" ]; then
      fail "expected exactly one leader after ${limit}s, got ${count}: ${found//$'\n'/ }"
    fi
    sleep 1
  done
}

step "1. exactly one leader"
leader=$(one_leader 60)
echo "leader: $leader"
sleep 5
again=$(one_leader 5)
[ "$again" = "$leader" ] || fail "leadership moved without a failure: $leader -> $again"

step "2. alerts reach the API through the Service"
start=$SECONDS
until k exec probe -- curl -fsS --max-time 3 -H "Authorization: Bearer demo-token" \
    "http://itemwatch:8080/v1/alerts?limit=5" 2>/dev/null | grep -q '"rule"'; do
  [ $((SECONDS - start)) -lt 240 ] || fail "no alert in the API after 240s"
  sleep 5
done
echo "first alert after $((SECONDS - start))s"

step "3. graceful failover (pod deleted, SIGTERM)"
start=$SECONDS
k delete pod "$leader" --wait=false >/dev/null
next=$(one_leader "$FAILOVER_MAX")
[ "$next" != "$leader" ] || fail "the deleted pod still leads"
echo "new leader $next after $((SECONDS - start))s"

step "4. hard failover (pod killed, SIGKILL)"
leader=$next
start=$SECONDS
k delete pod "$leader" --grace-period=0 --force --wait=false >/dev/null 2>&1
next=$(one_leader "$FAILOVER_MAX")
[ "$next" != "$leader" ] || fail "the killed pod still leads"
echo "new leader $next after $((SECONDS - start))s"

step "5. rolling restart"
k rollout restart deploy/itemwatch >/dev/null
k rollout status deploy/itemwatch --timeout=300s
leader=$(one_leader 60)
echo "leader after the rollout: $leader"

step "OK"
