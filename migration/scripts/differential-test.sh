#!/usr/bin/env bash
set -euo pipefail

baseline=72c79f06072c5118c3dc8f4135f995c7ebede824
export GOTOOLCHAIN=go1.27.4 GOENV=off GOWORK=off GOFLAGS= CGO_ENABLED=0

mode=${1:-check}
usage() {
    printf 'usage: %s [check|record|run|compare|compare-crd|envtest-crd|compare-config|compare-resources|envtest-resources|compare-controller|record-controller|envtest-controller|compare-jaas] [FILE|-]\n' "$0" >&2
    exit 2
}
case "$mode" in
    run|record|check|compare|compare-crd|envtest-crd|compare-config|compare-resources|envtest-resources|compare-controller|record-controller|envtest-controller|compare-jaas) ;;
    *) usage ;;
esac
if (( $# > 2 )); then
    usage
fi

root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
case "$mode" in
    compare-crd|envtest-crd) fixture=${2:-$root/migration/cases/zookeeper-crd.jsonl} ;;
    compare-resources|envtest-resources) fixture=${2:-$root/migration/cases/zookeeper-resources.jsonl} ;;
    compare-config) fixture=${2:-$root/migration/cases/zookeeper-config.jsonl} ;;
    compare-jaas) fixture=${2:-$root/migration/cases/zookeeper-jaas.jsonl} ;;
    *-controller) fixture=${2:-$root/migration/cases/zookeeper-controller.jsonl} ;;
    *) fixture=${2:-$root/migration/cases/ensemble-config.jsonl} ;;
esac
if [[ $mode == run && $# -lt 2 ]]; then
    fixture=-
fi
if [[ $fixture != - && ! -r $fixture ]]; then
    printf 'cannot read input %s\n' "$fixture" >&2
    exit 2
fi
if [[ $mode == envtest-* ]]; then
    if [[ -z ${KUBEBUILDER_ASSETS:-} || $fixture == - ]]; then
        printf '%s requires KUBEBUILDER_ASSETS and a fixture file\n' "$mode" >&2
        exit 2
    fi
    KUBEBUILDER_ASSETS=$(cd -- "$KUBEBUILDER_ASSETS" && pwd)
    export KUBEBUILDER_ASSETS
    if [[ $("$KUBEBUILDER_ASSETS/kube-apiserver" --version) != 'Kubernetes v1.34.1' ]]; then
        printf '%s requires Kubernetes v1.34.1\n' "$mode" >&2
        exit 2
    fi
fi
if ! git -C "$root" cat-file -e "$baseline^{commit}"; then
    printf 'Go baseline %s is missing from the checkout history\n' "$baseline" >&2
    exit 1
fi

work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
mkdir "$work/src"
git -C "$root" archive "$baseline" | tar -x -C "$work/src"
mkdir -p "$work/src/migration/oracle"
cp -- "$root/migration/oracle/"{main,ensemble,crd,renderer}.go "$work/src/migration/oracle/"
go_build_flags=()
if [[ $mode == *-controller ]]; then
    cp -- "$root/migration/oracle/controller.go" "$work/src/migration/oracle/"
    cp -- "$root/migration/oracle/controllerbridge/bridge.go" "$work/src/internal/controller/parity_oracle.go"
    go_build_flags+=(-tags=parity_controller_oracle)
fi
(
    cd -- "$work/src"
    version=$(go env GOVERSION)
    if [[ $version != "$GOTOOLCHAIN" ]]; then
        printf 'expected Go %s but resolved %s\n' "$GOTOOLCHAIN" "$version" >&2
        exit 1
    fi
    printf 'baseline=%s toolchain=%s platform=%s/%s\n' "$baseline" "$version" "$(go env GOOS)" "$(go env GOARCH)" >&2
    if [[ $mode != envtest-crd ]]; then
        go build "${go_build_flags[@]}" -mod=readonly -trimpath -buildvcs=false -o "$work/oracle" ./migration/oracle
    fi
)
if [[ $mode == compare* || $mode == envtest-* ]]; then
    if [[ $mode == compare ]]; then
        rust_package=ensemble-config
        rust_oracle=ensemble-config-oracle
    elif [[ $mode == compare-config || $mode == compare-resources || $mode == envtest-resources || $mode == compare-jaas ]]; then
        rust_package=zk-build
        rust_oracle=zk-build-oracle
    elif [[ $mode == *-controller ]]; then
        rust_package=zk-controller
        rust_oracle=zk-controller-oracle
    else
        rust_package=zk-api
        rust_oracle=zk-api-oracle
    fi
    (
        cd -- "$root/rust"
        expected_rust=$(awk -F '"' '/^channel = / {print $2}' rust-toolchain.toml)
        read -r _ actual_rust _ <<< "$(rustc --version)"
        if [[ $actual_rust != "$expected_rust" ]]; then
            printf 'expected Rust %s but resolved %s\n' "$expected_rust" "$actual_rust" >&2
            exit 1
        fi
        printf 'rust_toolchain=%s\n' "$actual_rust" >&2
        cargo build --locked -p "$rust_package" --example "$rust_oracle" --target-dir "$root/rust/target"
    )
    rust_binary="$root/rust/target/debug/examples/$rust_oracle"
    if [[ $mode == envtest-crd ]]; then
        cp -- "$fixture" "$work/crd.jsonl"
        cp -- "$root/migration/oracle/crd_apiserver_test.go" "$work/src/migration/oracle/"
        (
            cd -- "$work/src"
            ZK_CRD_RUST_ORACLE="$rust_binary" ZK_CRD_FIXTURE="$work/crd.jsonl" \
                go test -mod=readonly -count=1 -v ./migration/oracle -run '^TestCRDAPIServer$'
        )
    elif [[ $mode == envtest-resources ]]; then
        cp -- "$fixture" "$work/resources.jsonl"
        cp -- "$root/migration/oracle/"{crd,resources}_apiserver_test.go "$work/src/migration/oracle/"
        (
            cd -- "$work/src"
            ZK_RENDER_GO_ORACLE="$work/oracle" ZK_RENDER_RUST_ORACLE="$rust_binary" ZK_RENDER_FIXTURE="$work/resources.jsonl" \
                go test -mod=readonly -count=1 -v ./migration/oracle -run '^TestResourceAPIServer$'
        )
    elif [[ $mode == envtest-controller ]]; then
        cp -- "$fixture" "$work/controller.jsonl"
        cp -- "$root/migration/oracle/"{crd,controller}_apiserver_test.go "$work/src/migration/oracle/"
        (
            cd -- "$root/rust"
            cargo build --locked -p zk-kubernetes --example zk-kubernetes-probe --target-dir "$root/rust/target"
        )
        (
            cd -- "$work/src"
            ZK_CONTROLLER_GO_ORACLE="$work/oracle" ZK_CONTROLLER_RUST_ORACLE="$rust_binary" ZK_CONTROLLER_FIXTURE="$work/controller.jsonl" \
                ZK_KUBERNETES_PROBE="$root/rust/target/debug/examples/zk-kubernetes-probe" \
                go test "${go_build_flags[@]}" -mod=readonly -count=1 -v ./migration/oracle -run '^TestControllerCheckpointAPIServer$'
        )
    else
        python3 "$root/migration/scripts/compare-jsonl.py" "$fixture" "$work/oracle" "$rust_binary"
    fi
elif [[ $fixture == - ]]; then
    "$work/oracle" "${mode%-controller}"
else
    "$work/oracle" "${mode%-controller}" < "$fixture"
fi
