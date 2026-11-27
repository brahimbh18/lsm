#!/usr/bin/env bash
# End-to-end test of deploy/k8s/lsm.yaml on a local kind cluster:
# build and load the image, deploy, write and read through the cluster,
# delete a pod and check that the data survives and the pod comes back.
#
#   deploy/k8s/kind-test.sh          # creates cluster "lsm-test" if needed
#   kind delete cluster --name lsm-test
#
# Needs docker (usable without sudo), kind and kubectl.
set -euo pipefail
cd "$(dirname "$0")/../.."
CLUSTER=lsm-test
step() { printf '\n== %s\n' "$*"; }
cli() { kubectl run "cli-$RANDOM" -i --rm --quiet --restart=Never --image=redis:7 -- redis-cli -c -h lsm-client "$@"; }
# expect KEY VALUE: GET until it returns VALUE. During a leader change a
# request can briefly get TRYAGAIN or a refused connection, which redis-cli
# does not retry itself.
expect() {
  for _ in $(seq 1 30); do
    if [ "$(cli GET "$1" 2>/dev/null)" = "$2" ]; then echo "GET $1 = $2"; return; fi
    sleep 1
  done
  echo "FAIL: GET $1 never returned $2"; exit 1
}
# put KEY VALUE: SET until OK.
put() {
  for _ in $(seq 1 30); do
    [ "$(cli SET "$1" "$2" 2>/dev/null)" = "OK" ] && return
    sleep 1
  done
  echo "FAIL: SET $1 never succeeded"; exit 1
}

step "kind cluster"
kind get clusters | grep -qx "$CLUSTER" || kind create cluster --name "$CLUSTER"
kubectl config use-context "kind-$CLUSTER" >/dev/null

step "build and load the image"
docker build -t lsm:latest .
kind load docker-image lsm:latest --name "$CLUSTER"

step "deploy"
kubectl delete statefulset lsm --ignore-not-found --wait
kubectl delete pvc -l app=lsm --ignore-not-found
kubectl apply -f deploy/k8s/lsm.yaml
kubectl rollout status statefulset/lsm --timeout=180s
kubectl get pods -l app=lsm -o wide

step "write and read"
for i in $(seq 1 20); do put "key-$i" "value-$i"; done
expect key-7 value-7
kubectl exec lsm-1 -- sh -c 'wget -qO- localhost:8080/readyz'

step "delete a pod: the data survives and the pod rejoins"
kubectl delete pod lsm-2 --wait=false
expect key-13 value-13
kubectl wait --for=condition=Ready pod/lsm-2 --timeout=120s
put after-restart yes
expect after-restart yes
for i in $(seq 1 20); do expect "key-$i" "value-$i" >/dev/null; done
echo "all 20 keys still readable"

step "status"
for pod in lsm-1 lsm-2 lsm-3; do
  echo "--- $pod"; kubectl run "st-$RANDOM" -i --rm --quiet --restart=Never --image=redis:7 -- redis-cli -h "$pod.lsm" STATUS | head -4
done
echo; echo "PASS"
