#!/usr/bin/env bash
# Bootstrap webhook TLS, or renew the serving certificate without changing its CA.
# The CA private key is stored separately and is not mounted into the manager.
set -euo pipefail
umask 077

NAMESPACE=${NAMESPACE:-zookeeper-operator-system}
SERVICE=${SERVICE:-zookeeper-operator-webhook-service}
SECRET=${SECRET:-zookeeper-operator-webhook-cert}
CA_SECRET=${CA_SECRET:-${SECRET}-ca}
WEBHOOK_CONFIG=${WEBHOOK_CONFIG:-zookeeper-operator-validating-webhook-configuration}
mode=${1:---ensure}

case "$mode" in
  --ensure|--renew|--ca-only) ;;
  *) echo "Usage: $0 [--ensure|--renew|--ca-only]" >&2; exit 2 ;;
esac
[[ "$SECRET" != "$CA_SECRET" ]] || { echo "CA_SECRET must differ from SECRET" >&2; exit 2; }

secret_data() {
  kubectl -n "$NAMESPACE" get secret "$1" -o "jsonpath={.data.$2}"
}

sync_ca_bundle() {
  local ca current resource
  ca=$(secret_data "$SECRET" 'ca\.crt')
  if [[ -z "$ca" ]]; then
    echo "Secret $NAMESPACE/$SECRET does not contain ca.crt" >&2
    return 1
  fi
  resource=$(kubectl get validatingwebhookconfiguration "$WEBHOOK_CONFIG" --ignore-not-found \
    -o jsonpath='{.metadata.resourceVersion}{" "}{.webhooks[0].clientConfig.caBundle}')
  if [[ -z "$resource" ]]; then
    echo "ValidatingWebhookConfiguration $WEBHOOK_CONFIG not found." >&2
    return 1
  fi
  current=${resource#* }
  if [[ "$current" == "$ca" ]]; then
    return 0
  fi
  if [[ -n "$current" ]]; then
    echo "Existing webhook caBundle differs from $NAMESPACE/$SECRET; refusing to replace a live trust bundle. See README for CA migration." >&2
    return 1
  fi
  # Test the resource version so a concurrent trust update is never overwritten.
  kubectl patch validatingwebhookconfiguration "$WEBHOOK_CONFIG" --type=json -p \
    "[{\"op\":\"test\",\"path\":\"/metadata/resourceVersion\",\"value\":\"${resource%% *}\"},{\"op\":\"add\",\"path\":\"/webhooks/0/clientConfig/caBundle\",\"value\":\"$ca\"}]"
}

if [[ "$mode" == --ca-only ]]; then
  sync_ca_bundle
  exit 0
fi

workdir=$(mktemp -d)
trap 'rm -rf "$workdir"' EXIT
serving=$(kubectl -n "$NAMESPACE" get secret "$SECRET" --ignore-not-found -o name)
if [[ "$mode" == --ensure && -n "$serving" ]]; then
  echo "Reusing existing webhook Secret $NAMESPACE/$SECRET."
  exit 0
fi

command -v openssl >/dev/null 2>&1 || { echo 'openssl is required' >&2; exit 1; }
if [[ "$mode" == --ensure ]]; then
  namespace=$(kubectl get namespace "$NAMESPACE" --ignore-not-found -o name)
  [[ -n "$namespace" ]] || kubectl create namespace "$NAMESPACE"
fi
signer=$(kubectl -n "$NAMESPACE" get secret "$CA_SECRET" --ignore-not-found -o name)

if [[ "$mode" == --renew && ( -z "$serving" || -z "$signer" ) ]]; then
  echo "Cannot renew in place without both $SECRET and $CA_SECRET. For legacy installs, migrate the CA with overlapping trust; see README." >&2
  exit 1
fi
# Never install credentials under a different CA while a live trust bundle exists.
bundle=$(kubectl get validatingwebhookconfiguration "$WEBHOOK_CONFIG" --ignore-not-found \
  -o jsonpath='{.webhooks[0].clientConfig.caBundle}')
if [[ -z "$signer" ]]; then
  if [[ -n "$bundle" ]]; then
    echo "Webhook already has a CA bundle but its serving and signing Secrets are missing; restore them instead of generating a new CA." >&2
    exit 1
  fi
  openssl genrsa -out "$workdir/ca.key" 2048
  openssl req -x509 -new -key "$workdir/ca.key" -sha256 -days 3650 \
    -subj '/CN=zookeeper-operator-webhook-ca' \
    -addext 'basicConstraints=critical,CA:TRUE' -addext 'keyUsage=critical,keyCertSign,cRLSign' \
    -out "$workdir/ca.crt"
  kubectl -n "$NAMESPACE" create secret generic "$CA_SECRET" \
    --from-file=ca.crt="$workdir/ca.crt" --from-file=ca.key="$workdir/ca.key"
else
  secret_data "$CA_SECRET" 'ca\.crt' | base64 -d > "$workdir/ca.crt"
  secret_data "$CA_SECRET" 'ca\.key' | base64 -d > "$workdir/ca.key"
fi

signing_ca=$(base64 < "$workdir/ca.crt" | tr -d '\n')
if [[ -n "$bundle" && "$bundle" != "$signing_ca" ]]; then
  echo 'Webhook caBundle differs from the signing CA; refusing to change serving credentials.' >&2
  exit 1
fi
if [[ -n "$serving" ]]; then
  serving_version=$(kubectl -n "$NAMESPACE" get secret "$SECRET" -o jsonpath='{.metadata.resourceVersion}')
  active_ca=$(secret_data "$SECRET" 'ca\.crt')
  if [[ "$active_ca" != "$signing_ca" ]]; then
    echo "Signing CA does not match the serving Secret; refusing to renew with a different CA." >&2
    exit 1
  fi
  sync_ca_bundle
fi

# Leave enough CA lifetime to issue a full one-year leaf (plus a one-day margin).
if ! openssl x509 -in "$workdir/ca.crt" -noout -checkend 31622400 >/dev/null; then
  echo 'Webhook CA expires too soon for renewal; migrate the CA with overlapping trust.' >&2
  exit 1
fi
host="${SERVICE}.${NAMESPACE}.svc"
openssl genrsa -out "$workdir/tls.key" 2048
openssl req -new -key "$workdir/tls.key" -subj "/CN=$host" -out "$workdir/tls.csr"
printf 'subjectAltName = DNS:%s, DNS:%s.%s, DNS:%s, DNS:%s.cluster.local\nextendedKeyUsage = serverAuth\n' \
  "$SERVICE" "$SERVICE" "$NAMESPACE" "$host" "$host" > "$workdir/ext.cnf"
openssl x509 -req -in "$workdir/tls.csr" -CA "$workdir/ca.crt" -CAkey "$workdir/ca.key" \
  -set_serial "0x$(openssl rand -hex 16)" -days 365 -sha256 -extfile "$workdir/ext.cnf" -out "$workdir/tls.crt"
openssl verify -purpose sslserver -verify_hostname "$host" -CAfile "$workdir/ca.crt" "$workdir/tls.crt"

if [[ "$mode" == --renew ]]; then
  # Update only the leaf pair atomically. Do not copy private keys into
  # kubectl's last-applied annotation or onto the command line.
  printf '{"metadata":{"resourceVersion":"%s"},"data":{"tls.crt":"%s","tls.key":"%s"}}\n' \
    "$serving_version" "$(base64 < "$workdir/tls.crt" | tr -d '\n')" \
    "$(base64 < "$workdir/tls.key" | tr -d '\n')" > "$workdir/renew.json"
  kubectl -n "$NAMESPACE" patch secret "$SECRET" --type=merge --patch-file "$workdir/renew.json"
  echo 'Serving certificate renewed under the existing CA; the running webhook reloads it automatically.'
else
  kubectl -n "$NAMESPACE" create secret generic "$SECRET" \
    --from-file=tls.crt="$workdir/tls.crt" --from-file=tls.key="$workdir/tls.key" --from-file=ca.crt="$workdir/ca.crt"
fi
