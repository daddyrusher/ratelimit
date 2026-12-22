#!/usr/bin/env bash
# Checks the promises of the limiter in a real cluster: pods come and go, Redis
# disappears, and a client never gets more than its limit.
#
#   e2e.sh [test]  create a cluster, check everything, delete the cluster
#   e2e.sh up      create a cluster with the demo, Prometheus and Grafana
#   e2e.sh down    delete the cluster
#
#   CLUSTER=apple  nodes are containers of github.com/apple/container (macOS)
#   CLUSTER=kind   nodes are Docker containers
#   KEEP=1         leave the cluster running afterwards
#
# The script has its own kubeconfig, so it cannot touch any other cluster.
set -euo pipefail
cd "$(dirname "$0")/../.."

CLUSTER=${CLUSTER:-kind}
command=${1:-test}
name=ratelimit-e2e
work=$PWD/.e2e
export KUBECONFIG=$work/kubeconfig
images=(redis:8.8.6-alpine grafana/k6:2.4.0)
kind=(go run sigs.k8s.io/kind@v0.33.0)
created=
started_service=
mkdir -p "$work"

k() { kubectl --context "$context" -n ratelimit "$@"; }

delete_cluster() {
  if [[ $CLUSTER == apple ]]; then
    container cluster delete --name "$name"
  else
    "${kind[@]}" delete cluster --name "$name"
  fi
}

cleanup() {
  status=$?
  trap - EXIT
  if [[ $status -ne 0 && -n $created ]]; then
    k get pods -o wide || true
    k logs -l app=demo --tail 5 --prefix || true
  fi
  if [[ -n $created && -z ${KEEP:-} ]]; then delete_cluster || true; fi
  if [[ -n $started_service && -z ${KEEP:-} ]]; then container system stop || true; fi
  exit "$status"
}
trap cleanup EXIT

create_apple() {
  context=$name
  if ! container system status >/dev/null 2>&1; then
    container system start --disable-kernel-install
    started_service=1
  fi
  docker build -q -t ratelimit-demo:dev .
  docker save ratelimit-demo:dev -o "$work/demo.tar"
  container image load -i "$work/demo.tar"
  for image in "${images[@]}"; do
    container image inspect "$image" >/dev/null 2>&1 || container image pull --platform linux/arm64 "$image"
  done
  if kubectl --context "$context" get nodes >/dev/null 2>&1; then return; fi # kept by KEEP=1
  created=1
  container cluster create --name "$name" --cpus 2 --memory 3g --workers count=2,cpus=2,memory=3g --shared-image-store
}

create_kind() {
  context=kind-$name
  docker build -q -t ratelimit-demo:dev .
  for image in "${images[@]}"; do
    docker image inspect "$image" >/dev/null 2>&1 || docker pull -q "$image"
  done
  if ! kubectl --context "$context" get nodes >/dev/null 2>&1; then
    created=1
    "${kind[@]}" create cluster --name "$name" --config deploy/k8s/kind.yaml --wait 120s
  fi
  # "kind load" fails on images of several platforms when Docker keeps only one.
  for node in $("${kind[@]}" get nodes --name "$name"); do
    for image in ratelimit-demo:dev "${images[@]}"; do
      docker save "$image" | docker exec -i "$node" ctr --namespace=k8s.io images import - >/dev/null
    done
  done
}

# load <job> <path> <duration>: sends 500 requests per second of one client.
load() {
  k delete job "$1" --ignore-not-found >/dev/null
  k create -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: $1}
spec:
  backoffLimit: 0
  template:
    spec:
      restartPolicy: Never
      automountServiceAccountToken: false
      securityContext: {runAsNonRoot: true, runAsUser: 12345, seccompProfile: {type: RuntimeDefault}}
      containers:
        - name: k6
          image: grafana/k6:2.4.0
          args: [run, --quiet, --no-usage-report, /scripts/limit.js]
          env:
            - {name: URL, value: "http://demo$2"}
            - {name: CLIENT, value: "$1-$RANDOM"}
            - {name: DURATION, value: "$3"}
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
          volumeMounts: [{name: scripts, mountPath: /scripts}]
      volumes: [{name: scripts, configMap: {name: k6}}]
YAML
  k wait --for=condition=Ready pod -l "job-name=$1" --timeout=60s >/dev/null
}

# check <job> <extra> <percent>: at most Burst + Rate*T + extra requests may have
# passed, and at least percent of Burst + Rate*T. No request may have failed.
check() {
  if ! k wait --for=condition=Complete "job/$1" --timeout=120s >/dev/null; then
    k logs "job/$1" --tail 20
    return 1
  fi
  k logs "job/$1" | awk -v name="$1" -v extra="$2" -v percent="$3" '
    $1 != "RESULT" { if (shown++ < 5) print; next }
    {
      found = 1
      fair = 50 + 100 * $6
      printf "%-10s passed %d, limit %d + %d; refused %d, failed %d, not sent %d, p95 %s ms\n",
        name, $2, fair, extra, $3, $4, $5, $7
      if ($2 > fair + extra)        { print "  too many passed"; bad = 1 }
      if ($2 < fair * percent / 100) { print "  too few passed"; bad = 1 }
      if ($4 > 0)                   { print "  requests failed"; bad = 1 }
      if ($3 < $2)                  { print "  the load was too small to prove anything"; bad = 1 }
    }
    END { exit bad || !found }'
}

if [[ $command == down ]]; then
  trap - EXIT
  delete_cluster
  exit
fi

echo "--- cluster"
"create_$CLUSTER"

echo "--- service"
kubectl --context "$context" apply -k deploy/k8s/overlays/local
k create configmap k6 --from-file=load/limit.js --dry-run=client -o yaml | k apply -f - >/dev/null
k rollout restart deployment/demo >/dev/null # the tag stays the same when the image changes
k rollout status deployment/redis --timeout=120s
k rollout status deployment/demo --timeout=120s

if [[ $command == up ]]; then
  KEEP=1
  k apply -k deploy/k8s/overlays/observability
  k rollout status deployment/prometheus --timeout=300s
  k rollout status deployment/grafana --timeout=300s
  cat <<TEXT

The demo is running. To reach it:
  export KUBECONFIG=$KUBECONFIG
  kubectl -n ratelimit port-forward svc/demo 8080:80 &
  kubectl -n ratelimit port-forward svc/grafana 3000 &
  kubectl -n ratelimit port-forward svc/prometheus 9091:9090 &
TEXT
  exit
fi

echo "--- 1. three pods share one limit"
load exact /exact 20s
load leased /leased 20s
check exact 0 95
check leased $((3 * 9)) 90 # each pod can hold a batch of 10 less the event it was taken for

echo "--- 2. pods are added and removed"
load scaling /exact 40s
k scale deployment/demo --replicas=6
sleep 15
k scale deployment/demo --replicas=2
check scaling 0 95
k scale deployment/demo --replicas=3

echo "--- 3. a new version is rolled out"
load rollout /exact 40s
k rollout restart deployment/demo
k rollout status deployment/demo --timeout=120s
check rollout 0 95

echo "--- 4. Redis is lost and comes back empty"
load outage /exact 40s
sleep 5
k scale deployment/redis --replicas=0
sleep 15
k scale deployment/redis --replicas=1
# One burst from the pods on their own, one from the empty Redis, and up to a
# second in which some pods already ask Redis and others do not yet.
check outage $((50 + 50 + 100)) 40
metrics=$(k get pods -l app=demo -o name | while read -r pod; do
  k get --raw "/api/v1/namespaces/ratelimit/pods/${pod#pod/}:8081/proxy/metrics"
done)
grep -Eq 'policy="exact",.*source="fallback"' <<<"$metrics" || { echo "the fallback was never used"; exit 1; }
load recovered /exact 10s
check recovered 0 95

echo "--- all promises hold"
