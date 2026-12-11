#!/usr/bin/env bash
# Compare the production certtool processes against the pinned Go revision.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
baseline=72c79f06072c5118c3dc8f4135f995c7ebede824
export GOTOOLCHAIN=go1.27.4 GOENV=off GOWORK=off GOFLAGS= CGO_ENABLED=0
: "${KUBEBUILDER_ASSETS:?KUBEBUILDER_ASSETS must point to Kubernetes 1.34.1}"
KUBEBUILDER_ASSETS=$(cd -- "$KUBEBUILDER_ASSETS" && pwd)
export KUBEBUILDER_ASSETS
[[ $("$KUBEBUILDER_ASSETS/kube-apiserver" --version) == 'Kubernetes v1.34.1' ]]
[[ $(go env GOVERSION) == "$GOTOOLCHAIN" ]]
printf 'baseline=%s toolchain=%s api-server=v1.34.1\n' "$baseline" "$GOTOOLCHAIN" >&2

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir -p "$work/src/migration/oracle"
git -C "$root" archive "$baseline" | tar -x -C "$work/src"
cp -- "$root/migration/oracle/certtool_apiserver_test.go" "$work/src/migration/oracle/"
if [[ -z ${ZK_RUST_CERTTOOL_BIN:-} ]]; then
    (cd "$root/rust" && cargo build --locked -p zk-pki --bin certtool --target-dir "$root/rust/target")
    ZK_RUST_CERTTOOL_BIN="$root/rust/target/debug/certtool"
fi
rust_bin=$(realpath -- "$ZK_RUST_CERTTOOL_BIN")
[[ -x "$rust_bin" ]]
(
    cd "$work/src"
    go build -mod=readonly -trimpath -buildvcs=false -o "$work/go-certtool" ./cmd/certtool
    ZK_GO_CERTTOOL="$work/go-certtool" ZK_RUST_CERTTOOL="$rust_bin" \
        go test -mod=readonly -v -count=1 ./migration/oracle -run '^TestCerttoolParity$'
)
