#!/usr/bin/env bash
# Isolated kind cluster; never write to the current kubectl context.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
work=$(mktemp -d)
chmod 700 "$work"
cluster="zk-helm-$$"
release=webhook-qa
ns=operator-qa
configuration=zookeeper-operator-validating-webhook-configuration
chart=charts/zookeeper-operator
image=${HELM_TEST_IMAGE:-zookeeper-operator:helm-e2e}
export KUBECONFIG="$work/kubeconfig"
cleanup() {
  local code=$?
  if (( code != 0 )) && [[ -s "$KUBECONFIG" ]]; then
    timeout 10s helm -n "$ns" list --all || true
    kubectl --request-timeout=10s -n "$ns" get pods,jobs,cronjobs,events || true
    kubectl --request-timeout=10s -n "$ns" logs -l app.kubernetes.io/instance="$release" --all-containers --tail=30 || true
  fi
  if [[ ${HELM_TEST_KEEP_CLUSTER:-0} != 1 ]]; then
    kind delete cluster --name "$cluster" >/dev/null 2>&1 || true
    rm -rf "$work"
  else
    # Keep cluster access, but never keep unencrypted private-key fixtures.
    find "$work" -mindepth 1 -maxdepth 1 ! -name kubeconfig -exec rm -rf {} +
    printf 'Kept cluster %s; KUBECONFIG=%s\n' "$cluster" "$KUBECONFIG"
  fi
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

if [[ -z ${HELM_TEST_IMAGE:-} ]]; then make docker-build IMG="$image"; fi
kind create cluster --name "$cluster" --image "${KIND_NODE_IMAGE:-kindest/node:v1.35.0}" --kubeconfig "$KUBECONFIG" --wait 120s
kind load docker-image --name "$cluster" "$image"
# Run renewal Jobs only on demand so the UTC schedule cannot race assertions.
opts=(--namespace "$ns" --timeout 4m --atomic --set-string "image.repository=${image%:*}" --set-string "image.tag=${image##*:}" --set image.pullPolicy=Never
  --set webhook.renewal.suspend=true
  --set 'webhook.certificates.caValidityDays=7300,webhook.certificates.servingValidityDays=180,webhook.renewal.renewBeforeDays=30')

# A failed post-install must not leave a fail-closed webhook behind.
cp -R "$chart" "$work/bad-chart"
python3 - "$work/bad-chart/templates/_helpers.tpl" <<'PY'
import pathlib, sys
file = pathlib.Path(sys.argv[1])
file.write_text(file.read_text().replace('--ca-file=/var/run/webhook-ca/ca.crt', '--ca-file=/not-present/ca.crt'))
PY
if helm install "$release" "$work/bad-chart" "${opts[@]}" --create-namespace >"$work/install-error" 2>&1; then
  echo 'expected post-install failure' >&2; exit 1
fi
grep -E 'failed post-install|post-install.*failed' "$work/install-error"
[[ -z $(kubectl get validatingwebhookconfiguration "$configuration" --ignore-not-found -o name) ]]
kubectl get crd zookeeperclusters.zookeeper.operator.io >/dev/null
kubectl label namespace "$ns" pod-security.kubernetes.io/enforce=restricted

selector="app.kubernetes.io/instance=$release,app.kubernetes.io/component=manager"
serving=$(kubectl -n "$ns" get secret -l "app.kubernetes.io/instance=$release" --field-selector type=kubernetes.io/tls -o jsonpath='{.items[0].metadata.name}')
[[ -n $serving ]]
signer="$serving-ca"
secret_field() { kubectl -n "$ns" get secret "$1" -o json | jq -er --arg key "$2" '.data[$key]'; }
trust() { kubectl get validatingwebhookconfiguration "$configuration" -o jsonpath='{.webhooks[0].clientConfig.caBundle}'; }
certificate_days() {
  local dates start end
  dates=$(openssl x509 -noout -dates) || return
  start=${dates%%$'\n'*}
  end=${dates##*$'\n'}
  start=$(date -u -d "${start#*=}" +%s) || return
  end=$(date -u -d "${end#*=}" +%s) || return
  printf '%s\n' "$(((end - start) / 86400))"
}
first_ca=$(secret_field "$signer" ca.crt)
first_leaf=$(secret_field "$serving" tls.crt)
[[ $(printf '%s' "$first_ca" | base64 -d | certificate_days) == 7300 ]]
[[ $(printf '%s' "$first_leaf" | base64 -d | certificate_days) == 180 ]]
helm install "$release" "$chart" "${opts[@]}" --set replicaCount=2
[[ $(trust) == "$first_ca" ]]
service=$(kubectl get validatingwebhookconfiguration "$configuration" -o jsonpath='{.webhooks[0].clientConfig.service.name}')
host="$service.$ns.svc"
cron=$(kubectl -n "$ns" get cronjob -l "app.kubernetes.io/instance=$release" -o jsonpath='{.items[0].metadata.name}')
manager=$(kubectl -n "$ns" get deploy -l "$selector" -o jsonpath='{.items[0].spec.template.spec.serviceAccountName}')
[[ $(kubectl auth can-i get secret/"$signer" -n "$ns" --as="system:serviceaccount:$ns:$manager" || true) == no ]]
[[ -z $(kubectl get clusterrole -l "app.kubernetes.io/instance=$release" -o name | grep -- '-bootstrap$' || true) ]]

kubectl create --dry-run=client -f config/samples/zk_v1alpha1_zookeepercluster.yaml -o json | jq '.spec.config.adminServer = {enabled: true, port: 2181}' > "$work/invalid.json"
probe() {
  kubectl create --dry-run=server -f config/samples/zk_v1alpha1_zookeepercluster.yaml >/dev/null
  local msg
  if msg=$(kubectl create --dry-run=server -f "$work/invalid.json" 2>&1); then
    echo 'webhook accepted a port conflict' >&2; return 1
  fi
  grep -q 'enabled AdminServer port conflicts with a ZooKeeper port' <<<"$msg" || { echo "$msg" >&2; return 1; }
}
probe
if helm install conflicting "$chart" "${opts[@]}" --namespace other-operator --create-namespace >"$work/duplicate" 2>&1; then
  echo 'second release acquired cluster-wide admission' >&2; exit 1
fi
grep -Eq 'invalid ownership metadata|does not belong to Helm release' "$work/duplicate"

helm upgrade "$release" "$chart" "${opts[@]}" --set replicaCount=2 \
  --set 'webhook.certificates.caValidityDays=3650,webhook.certificates.servingValidityDays=120,webhook.renewal.renewBeforeDays=20'
[[ $(trust) == "$first_ca" && $(secret_field "$serving" tls.crt) == "$first_leaf" ]]
helm rollback "$release" 1 --namespace "$ns" --wait --timeout 4m
[[ $(trust) == "$first_ca" && $(secret_field "$serving" tls.crt) == "$first_leaf" ]]
probe

serial() { openssl x509 -noout -serial; }
b64() { base64 -w0 < "$1"; }
patch_serving() {
  jq -n --arg rv "$(kubectl -n "$ns" get secret "$serving" -o jsonpath='{.metadata.resourceVersion}')" \
    --rawfile cert "$1/tls.crt" --rawfile key "$1/tls.key" --rawfile ca "$1/ca.crt" \
    '{metadata:{resourceVersion:$rv},data:{"tls.crt":($cert|@base64),"tls.key":($key|@base64),"ca.crt":($ca|@base64)}}' > "$work/serving-patch.json"
  kubectl -n "$ns" patch secret "$serving" --type=merge --patch-file "$work/serving-patch.json" >/dev/null
  rm -f "$work/serving-patch.json"
}
patch_bundle() {
  jq -n --arg ca "$(b64 "$1")" --arg rv "$(kubectl get validatingwebhookconfiguration "$configuration" -o jsonpath='{.metadata.resourceVersion}')" \
    '[{op:"test",path:"/metadata/resourceVersion",value:$rv},{op:"add",path:"/webhooks/0/clientConfig/caBundle",value:$ca}]' > "$work/bundle.json"
  kubectl patch validatingwebhookconfiguration "$configuration" --type=json --patch-file "$work/bundle.json" >/dev/null
}
wait_served() {
  local expected=$1 pod port pid deadline got
  for pod in $(kubectl -n "$ns" get pods -l "$selector" -o name); do
    : > "$work/forward.log"
    kubectl -n "$ns" port-forward --address 127.0.0.1 "$pod" :9443 >"$work/forward.log" 2>&1 &
    pid=$!
    port=''
    deadline=$((SECONDS + 20))
    while (( SECONDS < deadline )); do
      port=$(awk '/Forwarding from 127.0.0.1:/ {split($3,a,":"); print a[2]; exit}' "$work/forward.log")
      [[ -n $port ]] && break
      sleep 1
    done
    if [[ -z $port ]]; then kill "$pid" 2>/dev/null || true; return 1; fi
    got=''
    deadline=$((SECONDS + 160))
    while (( SECONDS < deadline )); do
      got=$(timeout 5 openssl s_client -connect "127.0.0.1:$port" -servername "$host" </dev/null 2>/dev/null | serial 2>/dev/null || true)
      [[ $got == "$expected" ]] && break
      sleep 2
    done
    kill "$pid" 2>/dev/null || true
    wait "$pid" 2>/dev/null || true
    [[ $got == "$expected" ]] || { echo "$pod did not serve $expected (got $got)" >&2; return 1; }
  done
}
run_renew() {
  kubectl -n "$ns" create job "$1" --from="cronjob/$cron"
  kubectl -n "$ns" wait --for=condition=complete "job/$1" --timeout=160s
}
pod_uids() { kubectl -n "$ns" get pods -l "$selector" -o json | jq -cer '[.items[].metadata.uid] | sort | select(length == 2)'; }

# Confirm both replicas observe the bad projection and keep their loaded leaf.
umask 077
mkdir "$work/mismatch"
printf '%s' "$first_ca" | base64 -d > "$work/mismatch/ca.crt"
printf '%s' "$first_leaf" | base64 -d > "$work/mismatch/tls.crt"
openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 -out "$work/mismatch/tls.key"
before_bad=$(date -u +%Y-%m-%dT%H:%M:%SZ)
patch_serving "$work/mismatch"
printf '%s injected mismatched webhook key\n' "$before_bad"
for pod in $(kubectl -n "$ns" get pods -l "$selector" -o name); do
  seen=false
  for ((i=0;i<80;i++)); do
    logs=$(kubectl -n "$ns" logs "$pod" --since-time="$before_bad")
    if grep -Eq 'failed read certificate|unable to reload webhook TLS certificate' <<<"$logs"; then
      seen=true
      break
    fi
    sleep 2
  done
  [[ $seen == true ]] || { echo "$pod did not observe the mismatched certificate key" >&2; exit 1; }
  printf '%s %s rejected the mismatched serving key\n' "$(date -u +%Y-%m-%dT%H:%M:%SZ)" "$pod"
done
wait_served "$(serial < "$work/mismatch/tls.crt")"
probe

# Replace the leaf with a one-day test certificate under the original root,
# then run the CronJob's exact template. No production test-time signing knob.
mkdir "$work/short"
printf '%s' "$first_ca" | base64 -d > "$work/short/ca.crt"
secret_field "$signer" ca.key | base64 -d > "$work/short/ca.key"
openssl req -new -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -subj "/CN=$host" -keyout "$work/short/tls.key" -out "$work/short/tls.csr"
printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$host" > "$work/ext.cnf"
openssl x509 -req -in "$work/short/tls.csr" -CA "$work/short/ca.crt" -CAkey "$work/short/ca.key" -days 1 -extfile "$work/ext.cnf" -out "$work/short/tls.crt"
uids=$(pod_uids)
patch_serving "$work/short"
short_serial=$(serial < "$work/short/tls.crt")
wait_served "$short_serial"
run_renew renew-short
renewed=$(secret_field "$serving" tls.crt | base64 -d | serial)
[[ $renewed != "$short_serial" && $(trust) == "$first_ca" && $(pod_uids) == "$uids" ]]
[[ $(secret_field "$serving" tls.crt | base64 -d | certificate_days) == 180 ]]
wait_served "$renewed"
probe

# Restore the exact signing Secret after accidental deletion, without
# changing the serving certificate or the trusted CA.
kubectl -n "$ns" get secret "$signer" -o json | jq 'del(.metadata.resourceVersion,.metadata.uid,.metadata.creationTimestamp,.metadata.managedFields)' > "$work/signing-backup.json"
kubectl -n "$ns" delete secret "$signer"
kubectl create -f "$work/signing-backup.json"
run_renew restored-signer
[[ $(secret_field "$signer" ca.crt) == "$first_ca" ]]

# Plan a new root, verify overlapping trust supports Helm and the CronJob,
# then perform the cutover using the same sequence as the administrator runbook.
certtool=(go run ./cmd/certtool)
if [[ -n ${HELM_TEST_CERTTOOL:-} ]]; then certtool=("$HELM_TEST_CERTTOOL"); fi
"${certtool[@]}" new-root --namespace "$ns" --service "$service" --out-dir "$work/replacement" \
  --ca-validity-days=7300 --serving-validity-days=180 --renew-before-days=30
{ printf '%s' "$first_ca" | base64 -d; printf '\n'; tee /dev/null < "$work/replacement/ca.crt"; } > "$work/overlap.crt"
patch_bundle "$work/overlap.crt"
helm upgrade "$release" "$chart" "${opts[@]}" --set replicaCount=2
run_renew overlapping-trust
probe
jq -n --arg rv "$(kubectl -n "$ns" get secret "$signer" -o jsonpath='{.metadata.resourceVersion}')" \
  --rawfile crt "$work/replacement/ca.crt" --rawfile key "$work/replacement/ca.key" \
  '{metadata:{resourceVersion:$rv},data:{"ca.crt":($crt|@base64),"ca.key":($key|@base64)}}' > "$work/signing-patch.json"
kubectl -n "$ns" patch secret "$signer" --type=merge --patch-file "$work/signing-patch.json" >/dev/null
rm -f "$work/signing-patch.json"
patch_serving "$work/replacement"
wait_served "$(serial < "$work/replacement/tls.crt")"
probe
patch_bundle "$work/replacement/ca.crt"
probe

# Intentionally install different non-empty trust; a Helm upgrade must not overwrite it.
patch_bundle "$work/short/ca.crt"
if helm upgrade "$release" "$chart" "${opts[@]}" --set replicaCount=2 >"$work/trust-error" 2>&1; then
  echo 'upgrade accepted foreign trust' >&2; exit 1
fi
[[ $(trust) == "$first_ca" ]]
patch_bundle "$work/replacement/ca.crt"
probe

new_ca=$(trust)
helm uninstall "$release" -n "$ns" --wait --timeout 2m
[[ -z $(kubectl get validatingwebhookconfiguration "$configuration" --ignore-not-found -o name) ]]
kubectl get crd zookeeperclusters.zookeeper.operator.io >/dev/null
[[ $(secret_field "$signer" ca.crt) == "$new_ca" ]]
helm install "$release" "$chart" "${opts[@]}"
[[ $(trust) == "$new_ca" ]]
probe
printf 'Helm certificate lifecycle checks passed.\n'
