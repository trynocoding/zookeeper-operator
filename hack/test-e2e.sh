#!/usr/bin/env bash
# Always create a fresh kind cluster, with an isolated kubeconfig and registry.
set -euo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="zk-e2e-$$"
registry="$cluster-registry"
# kind forwards proxy variables to node containers. The test registry is local.
export NO_PROXY="${NO_PROXY:-${no_proxy:-}},$registry,localhost,127.0.0.1"
export no_proxy="$NO_PROXY"
operator_image=zookeeper-operator:dev # matches config/manager/manager.yaml
zk_image="zookeeper:${ZK_TAG:-3.9.7}"
platform="linux/$(go env GOARCH)"
registry_repo="$registry:5000/zookeeper"
server=zk-e2e-client.default.svc.cluster.local
endpoint="$server:2282"
registry_password=$(openssl rand -hex 16)
writer=''
mirror=''

cleanup() {
    local result=$?
    trap - EXIT
    if ((result != 0)) && [[ -s $KUBECONFIG ]]; then
        kubectl --request-timeout=10s get zk,pods,svc,pdb -A -o wide || true
        kubectl --request-timeout=10s describe zk zk-e2e || true
        kubectl --request-timeout=10s -n zookeeper-operator-system logs deployment/zookeeper-operator --tail=100 || true
        kubectl --request-timeout=10s logs -l app.kubernetes.io/instance=zk-e2e -c zookeeper --tail=25 || true
        if [[ -f "$work/writer.log" ]]; then tail -30 "$work/writer.log"; fi
    fi
    if [[ -n $writer ]]; then kill "$writer" 2>/dev/null || true; fi
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
    docker rm -fv "$registry" >/dev/null 2>&1 || true
    if [[ -n $mirror ]]; then docker image rm "$mirror" >/dev/null 2>&1 || true; fi
    rm -rf "$work"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Network client smoke runs against the same version delivered to cluster members.
docker image inspect "$zk_image" >/dev/null 2>&1 || docker pull --platform "$platform" "$zk_image"
make docker-build IMG="$operator_image"
CGO_ENABLED=0 GOOS=linux go build -o "$work/client" ./test/e2e/client

kind create cluster --name "$cluster" --image "${KIND_NODE_IMAGE:-kindest/node:v1.35.0}" --wait 120s --config - <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
- role: worker
- role: worker
YAML
kubectl taint node "$cluster-control-plane" node-role.kubernetes.io/control-plane-
kubectl wait node --all --for=condition=Ready --timeout=120s

# Use an actual authenticated registry, not a preloaded alias for the ZooKeeper image.
docker run --rm --entrypoint htpasswd httpd:2-alpine -Bbn test-user "$registry_password" >"$work/htpasswd"
chmod 644 "$work/htpasswd"
docker run -d --name "$registry" --network kind -p 127.0.0.1::5000 \
    -v "$work/htpasswd:/auth/htpasswd:ro" \
    -e REGISTRY_AUTH=htpasswd -e REGISTRY_AUTH_HTPASSWD_REALM=kind-e2e \
    -e REGISTRY_AUTH_HTPASSWD_PATH=/auth/htpasswd registry:3 >/dev/null
address=$(docker port "$registry" 5000/tcp)
for ((i=0;i<30;i++)); do
    if curl --silent --fail --max-time 2 --user "test-user:$registry_password" "http://$address/v2/" >/dev/null; then break; fi
    sleep 1
done
[[ $(curl -sS --max-time 5 -o /dev/null -w '%{http_code}' "http://$address/v2/") == 401 ]]
mkdir "$work/docker"
printf '%s\n' "$registry_password" | docker --config "$work/docker" login "$address" --username test-user --password-stdin
mirror="$address/zookeeper:${zk_image##*:}"
docker tag "$zk_image" "$mirror"
docker --config "$work/docker" push "$mirror" --platform "$platform"
kubectl create secret docker-registry zk-e2e-registry --docker-server="$registry:5000" \
    --docker-username=test-user --docker-password="$registry_password"

# Select one platform explicitly: Docker Hub images and BuildKit builds can
# contain additional manifest entries/attestations not present in the local store.
for node in $(kind get nodes --name "$cluster"); do
    docker exec "$node" mkdir -p "/etc/containerd/certs.d/$registry:5000"
    printf 'server = "http://%s:5000"\n' "$registry" | docker exec -i "$node" sh -c "cat > '/etc/containerd/certs.d/$registry:5000/hosts.toml'"
    docker save --platform "$platform" "$operator_image" |
        docker exec -i "$node" ctr -n k8s.io images import --platform "$platform" -
done

make deploy
openssl req -x509 -newkey rsa:2048 -nodes -subj /CN=zk-e2e-ca -days 2 \
    -keyout "$work/ca.key" -out "$work/ca.crt" 2>"$work/openssl.log"
printf 'subjectAltName=DNS:%s,DNS:*.zk-e2e-headless.default.svc.cluster.local,DNS:external.example.test,IP:192.0.2.10\nextendedKeyUsage=serverAuth\n' \
    "$server" >"$work/san"
create_tls_secret() {
    local name=$1
    openssl req -newkey rsa:2048 -nodes -subj "/CN=$name" \
        -keyout "$work/tls.key" -out "$work/tls.csr" 2>"$work/openssl.log"
    openssl x509 -req -in "$work/tls.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" \
        -CAcreateserial -out "$work/tls.crt" -days 1 -extfile "$work/san"
    kubectl create secret generic "$name" --type=kubernetes.io/tls \
        --from-file=tls.crt="$work/tls.crt" --from-file=tls.key="$work/tls.key" --from-file=ca.crt="$work/ca.crt" \
        --dry-run=client -o json | jq '.immutable = true' | kubectl create -f -
}
create_tls_secret zk-e2e-tls

cat >"$work/cluster.yaml" <<YAML
apiVersion: zookeeper.operator.io/v1alpha1
kind: ZookeeperCluster
metadata:
  name: zk-e2e
spec:
  image:
    repository: $registry_repo
    tag: ${zk_image##*:}
    pullPolicy: Always
  imagePullSecrets:
    - name: zk-e2e-registry
  clientTLS:
    secretName: zk-e2e-tls
  services:
    client:
      type: LoadBalancer
  storage:
    data:
      size: 1Gi
      storageClassName: standard
YAML

# Deployment readiness alone does not guarantee that kube-proxy on the API
# server's node has programmed the webhook Service yet.
for ((i=0;i<30;i++)); do
    if kubectl --request-timeout=5s apply --dry-run=server -f "$work/cluster.yaml" >"$work/admission.log" 2>&1; then break; fi
    sleep 2
done
if ((i == 30)); then
    cat "$work/admission.log" >&2
    exit 1
fi
kubectl apply -f "$work/cluster.yaml"

wait_json() {
    local resource=$1 filter=$2 attempts=${3:-120}
    for ((i=0;i<attempts;i++)); do
        if kubectl --request-timeout=10s get "$resource" -o json | jq -e "$filter" >/dev/null; then return; fi
        sleep 2
    done
    echo "Timed out waiting for $resource to satisfy: $filter" >&2
    return 1
}
wait_members() {
    local n=$1
    wait_json zk/zk-e2e "
        .metadata.generation as \$g |
        .status.replicas == $n and .status.readyReplicas == $n and
        ([.status.members[]? | select(.ready and .synced)] | length) == $n and
        any(.status.conditions[]?; .type == \"Available\" and .status == \"True\" and .observedGeneration == \$g) and
        any(.status.conditions[]?; .type == \"ConfigurationReady\" and .status == \"True\" and .observedGeneration == \$g) and
        any(.status.conditions[]?; .type == \"Progressing\" and .status == \"False\" and .observedGeneration == \$g)"
}
wait_members 3
kubectl get pods -l app.kubernetes.io/instance=zk-e2e -o json | jq -e \
    '([.items[].spec.nodeName] | unique | length) == 3 and all(.items[]; .spec.imagePullSecrets == [{name:"zk-e2e-registry"}])'

kubectl run e2e-client --image="$registry_repo:${zk_image##*:}" --image-pull-policy=Always --restart=Never \
    --overrides='{"spec":{"imagePullSecrets":[{"name":"zk-e2e-registry"}]}}' --command -- sleep 3600
kubectl wait pod/e2e-client --for=condition=Ready --timeout=90s
kubectl exec -i e2e-client -- sh -c 'cat >/tmp/client && chmod +x /tmp/client' <"$work/client"
kubectl exec -i e2e-client -- sh -c 'cat >/tmp/ca.crt' <"$work/ca.crt"
probe() {
    kubectl exec e2e-client -- /tmp/client -endpoint "$endpoint" "$@"
}
probe -mode init -ca /tmp/ca.crt -name "$server"
probe -mode reject -ca /tmp/ca.crt -name wrong.example.test
probe -mode reject # ZooKeeper plaintext protocol must not work on 2282
pod_ip=$(kubectl get pod zk-e2e-0 -o jsonpath='{.status.podIP}')
probe -mode reject -endpoint "$pod_ip:2181"

# kind has no cloud load balancer. Exercise the Kubernetes status subresource
# and discovery reconciliation, not a real cloud data plane.
wait_json configmap/zk-e2e-discovery '.data.ZOOKEEPER_TLS == "true" and (.data.ZOOKEEPER_EXTERNAL == null)'
kubectl patch service zk-e2e-client --subresource=status --type=merge \
    -p '{"status":{"loadBalancer":{"ingress":[{"hostname":"external.example.test"},{"ip":"192.0.2.10"}]}}}'
wait_json zk/zk-e2e '.status.endpoints.external == "192.0.2.10:2282,external.example.test:2282"'
wait_json configmap/zk-e2e-discovery \
    '.data.ZOOKEEPER_EXTERNAL == "192.0.2.10:2282,external.example.test:2282" and .data.ZOOKEEPER == "zk-e2e-client.default.svc.cluster.local:2282"'
kubectl patch service zk-e2e-client --subresource=status --type=merge -p '{"status":{"loadBalancer":{"ingress":[]}}}'
wait_json zk/zk-e2e '.status.endpoints.external == null'
wait_json configmap/zk-e2e-discovery '.data.ZOOKEEPER_EXTERNAL == null'

kubectl scale zk/zk-e2e --replicas=5
wait_members 5
kubectl scale zk/zk-e2e --replicas=3
wait_members 3

# Rotate the leaf with the same CA, under continuous tracked client writes.
create_tls_secret zk-e2e-tls-renewed
old_revision=$(kubectl get pod zk-e2e-0 -o json | jq -er '.metadata.annotations["zookeeper.operator.io/revision"]')
probe -mode write -ca /tmp/ca.crt -name "$server" >"$work/writer.log" &
writer=$!
for ((i=0;i<30;i++)); do
    value=$(probe -mode check -ca /tmp/ca.crt -name "$server")
    if ((value > 0)); then break; fi
    sleep 1
done
((value > 0))
kubectl patch zk zk-e2e --type=merge -p '{"spec":{"clientTLS":{"secretName":"zk-e2e-tls-renewed"}}}'
wait_members 3
kubectl get pods -l app.kubernetes.io/instance=zk-e2e -o json | jq -e --arg old "$old_revision" '
    (.items | length == 3) and all(.items[]; .metadata.annotations["zookeeper.operator.io/revision"] != $old and
    any(.spec.volumes[]; .name == "client-tls-secret" and .secret.secretName == "zk-e2e-tls-renewed"))'
kubectl exec e2e-client -- touch /tmp/stop-writer
wait "$writer"
writer=''
expected=$(tail -1 "$work/writer.log")
[[ $(probe -mode check -ca /tmp/ca.crt -name "$server") == "$expected" ]]
echo "E2E passed: private registry, placement, TLS, discovery, 3→5→3 and rolling TLS certificate renewal"
