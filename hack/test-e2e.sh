#!/usr/bin/env bash
# Provision disposable infrastructure; the Ginkgo suite owns test cases and assertions.
set -euo pipefail
cd "$(dirname "$0")/.."

work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
cluster="zk-e2e-$$"
registry="$cluster-registry"
# kind forwards proxy variables to node containers. The test registry is local.
export NO_PROXY="${NO_PROXY:-${no_proxy:-}},$registry,localhost,127.0.0.1"
export no_proxy="$NO_PROXY"
operator_image=${ZK_E2E_OPERATOR_IMAGE:-zookeeper-operator:dev}
zk_tag=${ZK_TAG:-3.9.7}
zk_image="zookeeper:$zk_tag"
platform="linux/$(go env GOARCH)"
registry_repo="$registry:5000/zookeeper"
mirror=''

cleanup() {
    local result=$?
    trap - EXIT
    if ((result != 0)) && [[ -s $KUBECONFIG ]]; then
        kubectl --request-timeout=10s get zk,pods,svc,pdb,pvc -A -o wide || true
        kubectl --request-timeout=10s get events -A --sort-by=.lastTimestamp || true
        kubectl --request-timeout=10s -n default describe pod e2e-client || true
        kubectl --request-timeout=10s -n zookeeper-operator-system logs deployment/zookeeper-operator --tail=100 || true
    fi
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
    docker rm -fv "$registry" >/dev/null 2>&1 || true
    if [[ -n $mirror ]]; then docker image rm "$mirror" >/dev/null 2>&1 || true; fi
    rm -rf "$work"
    exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

registry_password=$(openssl rand -hex 16)
docker image inspect "$zk_image" >/dev/null 2>&1 || docker pull --platform "$platform" "$zk_image"
if [[ -z ${ZK_E2E_OPERATOR_IMAGE:-} ]]; then
    make docker-build IMG="$operator_image"
fi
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
zone=0
for node in $(kind get nodes --name "$cluster"); do
    ((zone+=1))
    kubectl label node "$node" "topology.kubernetes.io/zone=e2e-zone-$zone"
done

# Use the kind provisioner under the StorageClass name used by the samples.
kubectl apply -f - <<'YAML'
apiVersion: storage.k8s.io/v1
kind: StorageClass
metadata:
  name: local-path
provisioner: rancher.io/local-path
volumeBindingMode: WaitForFirstConsumer
reclaimPolicy: Delete
YAML

# Use an actual authenticated registry, not a preloaded alias for its image.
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
mirror="$address/zookeeper:$zk_tag"
# Give the mirror a distinct image ID. Otherwise kubelet's credential record
# for the authenticated pull is shared with the preloaded public image.
docker build --platform "$platform" -t "$mirror" - <<DOCKERFILE
FROM $zk_image
LABEL io.zookeeper-operator.e2e.registry=true
DOCKERFILE
docker --config "$work/docker" push "$mirror" --platform "$platform"
# Use the pull Secret referenced by zk_private_registry.yaml as written.
kubectl create secret docker-registry zk-regcred --docker-server="$registry:5000" \
    --docker-username=test-user --docker-password="$registry_password"

# Select one platform explicitly: image indexes can have extra entries or attestations.
docker save --platform "$platform" -o "$work/images.tar" "$operator_image" "$zk_image"
for node in $(kind get nodes --name "$cluster"); do
    docker exec "$node" mkdir -p "/etc/containerd/certs.d/$registry:5000"
    printf 'server = "http://%s:5000"\n' "$registry" | docker exec -i "$node" sh -c "cat > '/etc/containerd/certs.d/$registry:5000/hosts.toml'"
    docker exec -i "$node" ctr -n k8s.io images import --platform "$platform" - < "$work/images.tar"
done
rm "$work/images.tar"

if [[ $operator_image != zookeeper-operator:dev ]]; then
    cp -R config "$work/config"
    printf '\nimages:\n  - name: zookeeper-operator\n    newName: %s\n    newTag: %s\n' \
        "${operator_image%:*}" "${operator_image##*:}" >> "$work/config/default/kustomization.yaml"
    export DEPLOY_CONFIG="$work/config/default"
fi
if [[ -n ${ZK_E2E_CERTTOOL:-} ]]; then
    export CERTTOOL="$ZK_E2E_CERTTOOL"
fi
make deploy
export ZK_E2E_KUBECONFIG="$KUBECONFIG" ZK_E2E_PROBE="$work/client" ZK_E2E_REGISTRY="$registry_repo" ZK_TAG="$zk_tag"
# The serial suite can exceed 30m with full Pod termination and rollout waits.
# Keep per-spec deadlines and allow 6m for Ginkgo diagnostics and cleanup.
# The CI job also needs time to build, provision, and tear down the cluster.
seed=()
if [[ -n ${ZK_E2E_SEED:-} ]]; then seed=(-ginkgo.seed="$ZK_E2E_SEED"); fi
go test ./test/e2e -count=1 -v -timeout=51m -ginkgo.timeout=45m -ginkgo.v \
    -ginkgo.fail-on-empty -ginkgo.label-filter="${E2E_LABEL_FILTER:-}" "${seed[@]}"
