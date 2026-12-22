#!/usr/bin/env bash
# Looks for the point where the demo stops keeping up, for each way to decide.
# Needs the cluster of deploy/k8s/e2e.sh, left running with KEEP=1. The load
# generator shares the CPUs with everything else, so compare the ways with each
# other rather than with other systems.
set -euo pipefail
cd "$(dirname "$0")/.."
export KUBECONFIG=$PWD/.e2e/kubeconfig
context=$(kubectl config current-context)
[[ $context == *ratelimit-e2e ]] || { echo "not the test cluster: $context"; exit 1; }
k() { kubectl --context "$context" -n ratelimit "$@"; }

redis_cpu() { k exec deploy/redis -- redis-cli info cpu | awk -F: '/^used_cpu_(sys|user):/ { s += $2 } END { print s }'; }
redis_calls() { k exec deploy/redis -- redis-cli info commandstats | awk -F'[=,]' '/^cmdstat_evalsha:/ { print $2; found = 1 } END { if (!found) print 0 }'; }
pods_cpu() {
  k get pods -l app=demo -o name | while read -r pod; do
    k get --raw "/api/v1/namespaces/ratelimit/pods/${pod#pod/}:8081/proxy/metrics"
  done | awk '/^process_cpu_seconds_total/ { s += $2 } END { print s }'
}

measure() { # <name> <method> <path>
  local cpu calls pods
  cpu=$(redis_cpu) calls=$(redis_calls) pods=$(pods_cpu)
  k delete job capacity --ignore-not-found >/dev/null
  k create -f - >/dev/null <<YAML
apiVersion: batch/v1
kind: Job
metadata: {name: capacity}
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
          args: [run, --quiet, --no-usage-report, /scripts/capacity.js]
          env:
            - {name: URL, value: "http://demo$3"}
            - {name: METHOD, value: "$2"}
            - {name: STEPS, value: "${STEPS:-4000,8000,16000,24000,32000,40000}"}
          securityContext: {allowPrivilegeEscalation: false, capabilities: {drop: [ALL]}}
          volumeMounts: [{name: scripts, mountPath: /scripts}]
      volumes: [{name: scripts, configMap: {name: k6-capacity}}]
YAML
  k wait --for=condition=Complete job/capacity --timeout=150s >/dev/null
  echo "== $1"
  k logs job/capacity | awk -v redis="$(redis_cpu) $cpu" -v calls="$(redis_calls) $calls" -v pods="$(pods_cpu) $pods" '
    $1 != "STEP" { if (shown++ < 3) print; next }
    { sent += $3 * 8; printf "%6d/s asked, %6d/s answered, p50 %s ms, p99 %s ms, failed %s%%\n", $2, $3, $4, $5, $6 }
    END {
      split(redis, r, " "); split(calls, c, " "); split(pods, p, " ")
      printf "Redis was asked for %.1f%% of requests, CPU per request: Redis %.1f us, pods %.1f us\n",
        100 * (c[1] - c[2]) / sent, 1e6 * (r[1] - r[2]) / sent, 1e6 * (p[1] - p[2]) / sent
    }'
}

k create configmap k6-capacity --from-file=load/capacity.js --dry-run=client -o yaml | k apply -f - >/dev/null
# A limit nobody reaches: what is measured is the cost of asking.
k set env deployment/demo RATE=1000000 BURST=1000000 LEASE=1000 >/dev/null
k rollout status deployment/demo --timeout=120s >/dev/null
sleep 6 # the old pods leave

measure "no limiter" GET /unlimited
measure "exact: Redis decides every request" GET /exact
measure "lease of 1000" GET /leased
measure "over the limit: refused by the pod" POST /login

k set env deployment/demo RATE=100 BURST=50 LEASE=10 >/dev/null
