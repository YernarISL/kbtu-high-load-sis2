#!/usr/bin/env bash
# Deploys the whole stack to minikube (meant for GitHub Codespaces, see .devcontainer):
# minikube + metrics-server, image build, Postgres, Redis, Kafka, the app (2 pods + HPA), test data.
#   bash k8s/deploy.sh
set -euo pipefail
cd "$(dirname "$0")/.."
NS=leaderboard

step() { echo; echo "=== $(date +%T) $*"; }

step "minikube"
if ! minikube status >/dev/null 2>&1; then
  # leave ~4 GB to the Codespace itself (16 GB machine)
  minikube start --driver=docker --cpus="${MINIKUBE_CPUS:-4}" --memory="${MINIKUBE_MEMORY:-10g}"
fi
minikube addons enable metrics-server

step "image leaderboard:local (built inside minikube's Docker, so no registry is needed)"
eval "$(minikube docker-env)"
docker build -t leaderboard:local .
eval "$(minikube docker-env --unset)"

step "Postgres, Redis, Kafka"
kubectl apply -f k8s/namespace.yaml
kubectl -n $NS create configmap seed-sql --from-file=db/seed/seed.sql --dry-run=client -o yaml | kubectl apply -f -
kubectl apply -f k8s/postgres.yaml -f k8s/redis.yaml -f k8s/kafka.yaml
kubectl -n $NS rollout status deploy/postgres --timeout=300s
kubectl -n $NS rollout status deploy/redis --timeout=300s
kubectl -n $NS rollout status deploy/kafka --timeout=300s

step "application (2 pods) + HPA"
kubectl apply -f k8s/app.yaml -f k8s/hpa.yaml
# a new image under the same tag: restart the pods so they pick it up
kubectl -n $NS rollout restart deploy/leaderboard >/dev/null
kubectl -n $NS rollout status deploy/leaderboard --timeout=600s

step "test data (skipped by the script if players exist)"
kubectl -n $NS delete job seed --ignore-not-found >/dev/null
kubectl apply -f k8s/seed-job.yaml
kubectl -n $NS wait --for=condition=complete job/seed --timeout=900s
kubectl -n $NS logs job/seed | tail -5

step "waiting for metrics-server to report pod CPU"
for _ in $(seq 1 40); do
  kubectl -n $NS top pods -l app=leaderboard >/dev/null 2>&1 && break
  sleep 5
done
kubectl -n $NS get pods,svc
kubectl -n $NS top pods || true
kubectl -n $NS get hpa
echo
echo "Done. Load test: bash k8s/load-test.sh   |   API: kubectl -n $NS port-forward svc/leaderboard 8080:8080"
