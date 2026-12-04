#!/usr/bin/env bash
# Runs k6 inside the cluster and logs, every 5 s, what the HPA sees and how many pods there are.
#   bash k8s/load-test.sh            (PEAK_RPS=300 bash k8s/load-test.sh for a heavier run)
# Log: k8s/out/load-<time>.log; the k6 summary with p95/p99 is at its end.
set -euo pipefail
cd "$(dirname "$0")/.."
NS=leaderboard
mkdir -p k8s/out
LOG="k8s/out/load-$(date +%Y%m%d-%H%M%S).log"
T0=$(date +%s)

ts() { local s=$(( $(date +%s) - T0 )); printf '%s +%02d:%02d' "$(date +%T)" $((s / 60)) $((s % 60)); }

# one line every 5 s: HPA metric and replicas, ready/total pods, CPU per pod (metrics-server)
watch_hpa() {
  while true; do
    local hpa ready total top
    hpa=$(kubectl -n $NS get hpa leaderboard -o jsonpath='cpu {.status.currentMetrics[0].resource.current.averageUtilization}%/50% (avg {.status.currentMetrics[0].resource.current.averageValue}) replicas {.status.currentReplicas}->{.status.desiredReplicas}' 2>/dev/null || echo "hpa n/a")
    total=$(kubectl -n $NS get pods -l app=leaderboard --no-headers 2>/dev/null | wc -l)
    ready=$(kubectl -n $NS get pods -l app=leaderboard --no-headers 2>/dev/null | awk '$2 == "1/1"' | wc -l)
    top=$(kubectl -n $NS top pods -l app=leaderboard --no-headers 2>/dev/null | awk '{printf "%s=%s ", substr($1, length($1)-4), $2}')
    echo "[$(ts)] HPA $hpa | pods ready $ready/$total | $top"
    sleep 5
  done
}

# kubectl get hpa itself, printed whenever the HPA status changes
watch_get_hpa() {
  kubectl -n $NS get hpa leaderboard --watch 2>/dev/null | while IFS= read -r line; do echo "[$(ts)] kubectl get hpa: $line"; done
}

{
  echo "=== load test $(date), PEAK_RPS=${PEAK_RPS:-200}"
  kubectl -n $NS get hpa
} | tee "$LOG"

kubectl -n $NS create configmap k6-script --from-file=k8s/k6/load.js --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl -n $NS delete job k6 --ignore-not-found >/dev/null

watch_hpa >> "$LOG" &
W1=$!
watch_get_hpa >> "$LOG" &
W2=$!
tail -n +1 -f "$LOG" &
TAIL=$!
trap 'kill $W1 $W2 $TAIL 2>/dev/null || true; pkill -P $W2 2>/dev/null || true' EXIT

sed "s/value: \"200\"/value: \"${PEAK_RPS:-200}\"/" k8s/k6-job.yaml | kubectl apply -f - >/dev/null
kubectl -n $NS wait --for=condition=ready pod -l job-name=k6 --timeout=180s >/dev/null
# k6 is quiet while it runs (no progress bar); its summary arrives at the end
kubectl -n $NS wait --for=condition=complete job/k6 --timeout=1200s >/dev/null 2>&1 \
  || kubectl -n $NS wait --for=condition=failed job/k6 --timeout=5s >/dev/null 2>&1 || true

# keep watching the scale-down for a while (stabilization window 60 s, then 1 pod / 30 s)
echo "[$(ts)] k6 finished; watching the scale-down for ${AFTER:-150} s" >> "$LOG"
sleep "${AFTER:-150}"
kubectl -n $NS logs job/k6 >> "$LOG" 2>&1
sleep 1
echo "Log: $LOG"
