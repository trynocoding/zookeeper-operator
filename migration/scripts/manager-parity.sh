#!/usr/bin/env bash
# Compare standalone manager processes on separate Kubernetes 1.34.1 API servers.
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
cp -- "$root/migration/oracle/"{certtool,manager}_apiserver_test.go "$work/src/migration/oracle/"
if [[ -z ${ZK_RUST_MANAGER_BIN:-} ]]; then
    (cd "$root/rust" && cargo build --locked -p zk-manager --bin manager --target-dir "$root/rust/target")
    ZK_RUST_MANAGER_BIN="$root/rust/target/debug/manager"
fi
rust_bin=$(realpath -- "$ZK_RUST_MANAGER_BIN")
[[ -x "$rust_bin" ]]
(
    cd "$work/src"
    go build -mod=readonly -trimpath -buildvcs=false -o "$work/go-manager" ./cmd
    go build -mod=readonly -trimpath -buildvcs=false -o "$work/go-certtool" ./cmd/certtool
    ZK_GO_MANAGER="$work/go-manager" ZK_RUST_MANAGER="$rust_bin" ZK_GO_CERTTOOL="$work/go-certtool" \
        go test -mod=readonly -v -count=1 ./migration/oracle -run '^TestManagerParity$'
)
