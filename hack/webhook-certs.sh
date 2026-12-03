#!/usr/bin/env bash
# Generate a self-signed CA and serving certificate for the validating webhook,
# store them in a Secret, and patch the webhook configuration with the CA bundle.
#
# Usage:
#   hack/webhook-certs.sh            # create/rotate the Secret and patch caBundle
#   hack/webhook-certs.sh --ca-only  # only patch caBundle from the existing Secret
set -euo pipefail

NAMESPACE=${NAMESPACE:-zookeeper-operator-system}
SERVICE=${SERVICE:-zookeeper-operator-webhook-service}
SECRET=${SECRET:-zookeeper-operator-webhook-cert}
WEBHOOK_CONFIG=${WEBHOOK_CONFIG:-zookeeper-operator-validating-webhook-configuration}
CA_ONLY=false

if [[ ${1:-} == "--ca-only" ]]; then
  CA_ONLY=true
fi

command -v kubectl >/dev/null 2>&1 || {
  echo "kubectl is required" >&2
  exit 1
}

patch_ca_bundle() {
  if ! kubectl get validatingwebhookconfiguration "$WEBHOOK_CONFIG" >/dev/null 2>&1; then
    echo "ValidatingWebhookConfiguration $WEBHOOK_CONFIG not found yet."
    echo "Apply the operator manifests (kubectl apply -k config/default) and run 'make webhook-ca'."
    return 0
  fi

  local ca_b64
  ca_b64=$(kubectl -n "$NAMESPACE" get secret "$SECRET" -o jsonpath='{.data.ca\.crt}')
  if [[ -z "$ca_b64" ]]; then
    echo "Secret $NAMESPACE/$SECRET does not contain ca.crt" >&2
    exit 1
  fi

  kubectl patch validatingwebhookconfiguration "$WEBHOOK_CONFIG" --type=json \
    -p "[{\"op\":\"replace\",\"path\":\"/webhooks/0/clientConfig/caBundle\",\"value\":\"$ca_b64\"}]"
}

if [[ "$CA_ONLY" == true ]]; then
  patch_ca_bundle
  exit 0
fi

command -v openssl >/dev/null 2>&1 || {
  echo "openssl is required" >&2
  exit 1
}

kubectl get namespace "$NAMESPACE" >/dev/null 2>&1 || kubectl create namespace "$NAMESPACE"

workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT

openssl genrsa -out "$workdir/ca.key" 2048 >/dev/null 2>&1
openssl req -x509 -new -nodes -key "$workdir/ca.key" -sha256 -days 3650 \
  -subj "/CN=zookeeper-operator-webhook-ca" -out "$workdir/ca.crt" >/dev/null 2>&1

openssl genrsa -out "$workdir/tls.key" 2048 >/dev/null 2>&1
openssl req -new -key "$workdir/tls.key" \
  -subj "/CN=${SERVICE}.${NAMESPACE}.svc" -out "$workdir/tls.csr" >/dev/null 2>&1

cat > "$workdir/ext.cnf" <<EOF
subjectAltName = DNS:${SERVICE}, DNS:${SERVICE}.${NAMESPACE}, DNS:${SERVICE}.${NAMESPACE}.svc, DNS:${SERVICE}.${NAMESPACE}.svc.cluster.local
extendedKeyUsage = serverAuth
EOF

openssl x509 -req -in "$workdir/tls.csr" -CA "$workdir/ca.crt" -CAkey "$workdir/ca.key" \
  -CAcreateserial -out "$workdir/tls.crt" -days 3650 -sha256 \
  -extfile "$workdir/ext.cnf" >/dev/null 2>&1

kubectl -n "$NAMESPACE" create secret generic "$SECRET" \
  --from-file=tls.crt="$workdir/tls.crt" \
  --from-file=tls.key="$workdir/tls.key" \
  --from-file=ca.crt="$workdir/ca.crt" \
  --dry-run=client -o yaml | kubectl apply -f -

patch_ca_bundle

echo "Webhook certificate ready in Secret $NAMESPACE/$SECRET."
echo "The running webhook reloads rotated certificates automatically."