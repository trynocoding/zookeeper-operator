#!/usr/bin/env bash
# Run Go → Rust → Go in a disposable kind cluster with a live ZooKeeper writer.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."
: "${GO_OPERATOR_IMAGE:?set the image built from the fixed Go commit}"
: "${RUST_OPERATOR_IMAGE:?set the native Rust image}"
: "${RUST_CERTTOOL:?set the native Rust certtool path}"
export GOTOOLCHAIN=go1.27.4
work=$(mktemp -d)
cluster="zk-cutover-$$"
export KUBECONFIG="$work/kubeconfig"
system=zookeeper-operator-system
manager=zookeeper-operator
lease=zookeeper-operator.zookeeper.operator.io
node_image=${KIND_NODE_IMAGE:-kindest/node:v1.35.0}
zk_image=zookeeper:3.9.7

cleanup() {
    local result=$?
    trap - EXIT
    if ((result != 0)) && [[ -s $KUBECONFIG ]]; then
        kubectl --request-timeout=10s get zk,sts,pod,pvc -A || true
        kubectl --request-timeout=10s -n "$system" logs "deploy/$manager" --tail=25 || true
        [[ ! -f "$work/writer.log" ]] || cat "$work/writer.log"
    fi
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
    rm -rf -- "$work"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

CGO_ENABLED=0 go build -trimpath -o "$work/client" ./test/e2e/client
kind create cluster --name "$cluster" --image "$node_image" --wait 120s
docker image inspect "$zk_image" >/dev/null 2>&1 || docker pull "$zk_image"
platform="linux/$(go env GOARCH)"
docker save --platform "$platform" -o "$work/images.tar" "$GO_OPERATOR_IMAGE" "$RUST_OPERATOR_IMAGE" "$zk_image"
docker exec -i "$cluster-control-plane" ctr -n k8s.io images import --platform "$platform" - < "$work/images.tar"
rm "$work/images.tar"
for image in "$node_image" "$zk_image" "$GO_OPERATOR_IMAGE" "$RUST_OPERATOR_IMAGE"; do
    docker image inspect "$image" --format '{{index .RepoTags 0}} {{.Id}}'
done
cat > "$work/storage.yaml" <<'YAML'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: local-path
provisioner: rancher.io/local-path
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
YAML
kubectl apply -f "$work/storage.yaml"
cp -R config "$work/config"
printf '\nimages:\n  - name: zookeeper-operator\n    newName: %s\n    newTag: %s\n' \
    "${GO_OPERATOR_IMAGE%:*}" "${GO_OPERATOR_IMAGE##*:}" >> "$work/config/default/kustomization.yaml"
make deploy DEPLOY_CONFIG="$work/config/default"
# Deployment readiness does not ensure the kube-proxy rules for the admission
# Service exist yet, so wait for the API server to reach the webhook.
for ((i=0;i<60;i++)); do
    if kubectl apply --dry-run=server -f config/samples/zk_v1alpha1_zookeepercluster.yaml >/dev/null 2>&1; then
        break
    fi
    sleep 1
done
kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml
kubectl wait zk/zk --for=condition=Available --timeout=180s
kubectl wait -l app.kubernetes.io/instance=zk pod --for=condition=Ready --timeout=180s
kubectl run continuity-probe --image="$zk_image" --restart=Never --command -- sleep 1200
kubectl wait pod/continuity-probe --for=condition=Ready --timeout=90s
kubectl exec -i continuity-probe -- sh -c 'cat >/tmp/zk-client && chmod +x /tmp/zk-client' < "$work/client"
endpoint=zk-client.default.svc.cluster.local:2181
kubectl exec continuity-probe -- /tmp/zk-client -mode=init -endpoint="$endpoint"

stamp() { printf '%s %s\n' "$(date -u --iso-8601=ns)" "$*"; }
holder() { kubectl -n "$system" get lease "$lease" -o jsonpath='{.spec.holderIdentity}'; }
snapshot() {
    kubectl get pod,pvc -l app.kubernetes.io/instance=zk -o json | jq -Mc '[.items[] | {kind:.kind,name:.metadata.name,uid:.metadata.uid,revision:.metadata.annotations["zookeeper.operator.io/revision"],volume:.spec.volumeName}] | sort_by(.kind,.name)'
    kubectl get zk/zk -o json | jq -Mc '[.status.members[] | .id] | sort'
    kubectl exec zk-0 -c zookeeper -- zkCli.sh -server localhost:2181 config 2>/dev/null | sed -nE '/^server\.[0-9]+=|^version=/p' | sort
    kubectl -n "$system" get secret zookeeper-operator-webhook-cert -o jsonpath='{.data.ca\.crt}' | sha256sum
}
wait_holder() {
    local image=$1 previous=$2 current=""
    local pods
    for ((i=0;i<45;i++)); do
        current=$(holder)
        pods=$(kubectl -n "$system" get pod -o json)
        if [[ $current != "$previous" ]] &&
            jq -e --arg pod "${current%_*}" --arg image "$image" \
                'any(.items[]; .metadata.name==$pod and any(.spec.containers[]; .image==$image))' <<<"$pods" >/dev/null; then
            stamp "Lease holder $current"
            return 0
        fi
        sleep 1
    done
    echo "Lease did not pass to the deployed image ($current)" >&2
    return 1
}
switch() {
    local image=$1 previous=$2
    stamp "manager image change $image"
    kubectl -n "$system" set image "deploy/$manager" "manager=$image"
    kubectl -n "$system" rollout status "deploy/$manager" --timeout=120s
    wait_holder "$image" "$previous"
}

snapshot | tee "$work/before"
grep -Eq '^version=[[:xdigit:]]+$' "$work/before"
stamp "ZooKeeper writer starting"
timeout 255s kubectl exec continuity-probe -- /tmp/zk-client -mode=continuity -endpoint="$endpoint" > "$work/writes" 2> "$work/writer.log" &
writer=$!
sleep 2
before=$(holder)
switch "$RUST_OPERATOR_IMAGE" "$before"
rust_holder=$(holder)
"$RUST_CERTTOOL" inject-ca
kubectl -n "$system" scale "deploy/$manager" --replicas=2
kubectl -n "$system" rollout status "deploy/$manager" --timeout=60s
stamp "abrupt Rust leader removal $rust_holder"
kubectl -n "$system" delete pod "${rust_holder%_*}" --force --grace-period=0 --wait=false
wait_holder "$RUST_OPERATOR_IMAGE" "$rust_holder"
rust_holder=$(holder)
kubectl patch zk zk --type=merge -p '{"spec":{"discovery":{"enabled":false}}}'
kubectl wait --for=delete cm/zk-discovery --timeout=60s
kubectl patch zk zk --type=merge --dry-run=server -p '{"metadata":{"annotations":{"parity.example/cutover":"rust"}}}'
snapshot > "$work/rust"
diff -u "$work/before" "$work/rust"
switch "$GO_OPERATOR_IMAGE" "$rust_holder"
kubectl patch zk zk --type=merge -p '{"spec":{"discovery":{"enabled":true}}}'
for ((i=0;i<60;i++)); do
    if kubectl get cm zk-discovery >/dev/null 2>&1; then break; fi
    sleep 1
done
kubectl get cm zk-discovery -o name
snapshot > "$work/go"
diff -u "$work/before" "$work/go"
kubectl exec continuity-probe -- touch /tmp/stop-writer
wait "$writer"
stamp "ZooKeeper writer stopped"
cat "$work/writer.log"
writes=$(cat "$work/writes")
[[ $writes =~ ^[1-9][0-9]*$ ]]
actual=$(kubectl exec continuity-probe -- /tmp/zk-client -mode=check -endpoint="$endpoint")
[[ $actual == "$writes" ]]
printf 'cutover and rollback passed, successful writes=%s, persisted value=%s\n' "$writes" "$actual"
