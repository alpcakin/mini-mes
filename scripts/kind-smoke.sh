#!/usr/bin/env bash
# Smoke test in a local Kubernetes cluster (kind runs Kubernetes in Docker).
# It builds the images, starts all parts, and waits until packs are finished.
# Needs Docker, Go and kubectl. Remove the cluster with:
#   go run sigs.k8s.io/kind@v0.33.0 delete cluster --name mini-mes
set -euo pipefail
cd "$(dirname "$0")/.."

KIND="go run sigs.k8s.io/kind@v0.33.0"
CLUSTER=mini-mes
APPS="ingest processor api wms-sim erp-sim plc-sim"

if ! $KIND get clusters | grep -qx "$CLUSTER"; then
  $KIND create cluster --name "$CLUSTER" --wait 120s
fi
kubectl config use-context "kind-$CLUSTER"

for app in $APPS; do
  docker build -q --build-arg APP="$app" -t "mini-mes/$app:dev" .
done
$KIND load docker-image --name "$CLUSTER" $(for app in $APPS; do echo "mini-mes/$app:dev"; done)

# If a step fails, show why: the state, the events and the logs of each pod.
diagnose() {
  echo "--- Smoke test failed. Pods:" >&2
  kubectl -n mini-mes get pods -o wide >&2 || true
  kubectl -n mini-mes get events --sort-by=.lastTimestamp 2>/dev/null | tail -30 >&2 || true
  for pod in $(kubectl -n mini-mes get pods -o name 2>/dev/null); do
    echo "--- Last log lines of $pod:" >&2
    kubectl -n mini-mes logs "$pod" --all-containers --tail=15 >&2 || true
    # A container that restarted: its last run before the restart.
    kubectl -n mini-mes logs "$pod" --all-containers --previous --tail=15 >&2 2>/dev/null || true
  done
}
# Mosquitto 2.1 fails in CI with only "Unable to open config file". This
# shows the failing system call and its error code.
diagnose_mosquitto() {
  kubectl -n mini-mes get pod mosquitto-0 -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null | grep -q true && return
  local conf='printf "listener 1883\nallow_anonymous true\n" > /tmp/m.conf'
  echo "--- Mosquitto in plain Docker on this machine:" >&2
  docker run --rm --entrypoint sh eclipse-mosquitto:2.1.4-alpine -c "$conf; timeout 3 mosquitto -c /tmp/m.conf; echo exit \$?" >&2 2>&1 || true
  echo "--- Mosquitto in a pod, with strace:" >&2
  kubectl -n mini-mes apply -f - >&2 <<'YAML' || true
apiVersion: v1
kind: Pod
metadata: { name: mqtrace }
spec:
  restartPolicy: Never
  containers:
    - name: mqtrace
      image: eclipse-mosquitto:2.1.4-alpine
      securityContext: { capabilities: { add: [SYS_PTRACE] } }
      command:
        - sh
        - -c
        - |
          grep -E 'Seccomp|NoNewPrivs' /proc/self/status
          echo "AppArmor: $(cat /proc/self/attr/current 2>/dev/null)"
          printf 'listener 1883\nallow_anonymous true\n' > /tmp/m.conf
          apk add -q --no-cache strace >/dev/null 2>&1 || echo "no strace"
          for conf in /tmp/m.conf /mosquitto/config/mosquitto.conf; do
            echo "== mosquitto -c $conf"
            timeout 3 strace -f -e trace=%file mosquitto -c "$conf" 2>&1 | grep -v '\.so' | head -25
          done
YAML
  kubectl -n mini-mes wait --for=jsonpath='{.status.phase}'=Succeeded pod/mqtrace --timeout=180s >&2 || true
  kubectl -n mini-mes logs mqtrace >&2 || true
  echo "--- Security modules and kernel messages of this machine:" >&2
  cat /sys/kernel/security/lsm >&2 2>/dev/null; echo >&2
  uname -r >&2
  sudo -n dmesg 2>/dev/null | grep -i -E 'apparmor|landlock|denied|audit' | tail -20 >&2 || true
}

trap 'diagnose; diagnose_mosquitto' ERR

existed=$(kubectl get namespace mini-mes -o name 2>/dev/null || true)
kubectl apply -k deploy
if [ -n "$existed" ]; then
  # The image tag stays "dev", so start the pods again to use the new images.
  kubectl -n mini-mes rollout restart deployment
fi

# The infrastructure first. Its images are large, so the first pull is slow.
for set in postgres kafka mosquitto; do
  kubectl -n mini-mes rollout status "statefulset/$set" --timeout=600s
done
kubectl -n mini-mes wait --for=condition=complete job/kafka-topics --timeout=300s
for app in $APPS; do
  kubectl -n mini-mes rollout status "deployment/$app" --timeout=300s
done

kubectl -n mini-mes port-forward service/api 18080:8080 >/dev/null 2>&1 &
trap 'kill $!' EXIT
sleep 3

echo "Waiting for the work order to be done..."
for _ in $(seq 1 60); do
  if curl -fsS localhost:18080/api/work-orders/WO-1 | grep -q '"done":true'; then
    curl -fsS localhost:18080/api/work-orders/WO-1; echo
    echo "Smoke test passed."
    exit 0
  fi
  sleep 10
done
echo "Work order WO-1 is not done after 10 minutes." >&2
curl -fsS localhost:18080/api/work-orders/WO-1 >&2 || true
diagnose
diagnose_mosquitto
exit 1
