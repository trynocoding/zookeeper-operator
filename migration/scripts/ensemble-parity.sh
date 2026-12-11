#!/usr/bin/env bash
# Compare the fixed Go and native Rust session adapters on separate ZooKeeper ensembles.
set -euo pipefail

baseline=72c79f06072c5118c3dc8f4135f995c7ebede824
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
image="zookeeper@sha256:3b6f2194309c5db3314a1c3a27ac6698b3e1145679983782a9402510b8789086"
export GOTOOLCHAIN=go1.27.4 GOENV=off GOWORK=off GOFLAGS= CGO_ENABLED=0
work=$(mktemp -d)
export ZK_USERNAME=parity ZK_PASSWORD=parity-fixture-only ZK_SERVER_NAME=zk-parity.test
network=
ensemble_dir=
proxy=
fault_trace=
nodes=()
cleanup_ensemble() {
    local node
    if [[ -n $proxy ]]; then
        kill "$proxy" 2>/dev/null || true
        wait "$proxy" 2>/dev/null || true
        proxy=
    fi
    for node in "${nodes[@]}"; do
        docker rm -fv "$node" >/dev/null 2>&1 || true
    done
    nodes=()
    if [[ -n $network ]]; then
        docker network rm "$network" >/dev/null 2>&1 || true
        network=
    fi
    if [[ -d $ensemble_dir ]]; then
        # The image entrypoint gives /data to the zookeeper user before it
        # starts the server, which leaves files a non-root caller cannot delete.
        # That user removes its own files and the caller removes the rest.
        docker run --rm --network none --user 1000:1000 -v "$ensemble_dir:/target" \
            --entrypoint /bin/sh "$image" -c 'find /target -uid 1000 -depth -delete || true' \
            >/dev/null 2>&1 || true
        ensemble_dir=
    fi
}
cleanup() {
    local status=$?
    trap - EXIT
    if (( status != 0 )); then
        local node
        if [[ -r $fault_trace ]]; then cat "$fault_trace" >&2; fi
        for node in "${nodes[@]}"; do
            docker logs --tail 60 "$node" >&2 || true
        done
    fi
    cleanup_ensemble
    rm -rf -- "$work"
    exit "$status"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

mkdir -p "$work/src/migration/oracle/ensembleprobe"
git -C "$root" archive "$baseline" | tar -x -C "$work/src"
cp -- "$root/migration/oracle/ensembleprobe/main.go" "$work/src/migration/oracle/ensembleprobe/"
(
    cd "$work/src"
    [[ $(go env GOVERSION) == "$GOTOOLCHAIN" ]]
    go build -mod=readonly -trimpath -buildvcs=false -o "$work/go-probe" ./migration/oracle/ensembleprobe
)
(
    cd "$root/rust"
    cargo build --locked -p zk-ensemble --example zk-ensemble-probe
)
docker image inspect "$image" >/dev/null 2>&1 || docker pull --platform linux/amd64 "$image"
printf 'baseline=%s image=%s\n' "$baseline" "$image" >&2

openssl req -x509 -new -newkey rsa:2048 -nodes -days 1 -subj '/CN=ZooKeeper parity CA' \
    -keyout "$work/ca.key" -out "$work/ca.pem" 2>/dev/null
openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$ZK_SERVER_NAME" \
    -keyout "$work/server.key" -out "$work/server.csr" 2>/dev/null
printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$ZK_SERVER_NAME" > "$work/server.ext"
openssl x509 -req -days 1 -CA "$work/ca.pem" -CAkey "$work/ca.key" -set_serial 1 \
    -extfile "$work/server.ext" -in "$work/server.csr" -out "$work/server.crt" 2>/dev/null
openssl pkcs8 -topk8 -nocrypt -in "$work/server.key" -out "$work/server.pem"
cat "$work/server.crt" >> "$work/server.pem"
digest=$(printf '%s:%s' "$ZK_USERNAME" "$ZK_PASSWORD" | openssl dgst -sha1 -binary | openssl base64 -A)

run_ensemble() {
    local implementation=$1 auth=$2 binary=$3 ordinal dir client socket id ip attempt
    local jvm="-Xms128m -Xmx128m -XX:ActiveProcessorCount=2"
    local prefix="zk-parity-$$-$implementation-$auth"
    local result="$work/$implementation-$auth.out"
    local endpoints=() ips=()
    network="$prefix"
    ensemble_dir="$work/$prefix"
    docker network create "$network" >/dev/null
    unset ZK_CA_FILE ZK_FAULT_ENDPOINT ZK_REMOVE_ID
    if [[ $auth == sasl-tls ]]; then
        export ZK_CA_FILE="$work/ca.pem"
        client=127.0.0.1:2181
        socket=2282
        jvm+=" -Djava.security.auth.login.config=/conf/server.jaas -Dzookeeper.superUser=$ZK_USERNAME"
    else
        client=2181
        socket=2181
        jvm+=" -Dzookeeper.DigestAuthenticationProvider.superDigest=$ZK_USERNAME:$digest"
    fi

    for ordinal in 1 2 3; do
        dir="$work/$prefix/$ordinal"
        mkdir -p "$dir/conf" "$dir/data"
        printf '%s\n' "$ordinal" > "$dir/data/myid"
        for id in 1 2 3; do
            printf 'server.%s=zk%s:2888:3888:participant;%s\n' "$id" "$id" "$client"
        done > "$dir/data/zoo.cfg.dynamic"
        cat > "$dir/conf/zoo.cfg" <<'CONFIG'
tickTime=1000
initLimit=10
syncLimit=5
dataDir=/data
clientPort=2181
standaloneEnabled=false
reconfigEnabled=true
dynamicConfigFile=/data/zoo.cfg.dynamic
admin.enableServer=true
admin.serverPort=8080
4lw.commands.whitelist=srvr,ruok
CONFIG
        if [[ $auth == sasl-tls ]]; then
            cp -- "$work/server.pem" "$dir/conf/server.pem"
            chmod 0444 "$dir/conf/server.pem"
            cat >> "$dir/conf/zoo.cfg" <<'CONFIG'
clientPortAddress=127.0.0.1
secureClientPort=2282
serverCnxnFactory=org.apache.zookeeper.server.NettyServerCnxnFactory
client.portUnification=false
ssl.clientAuth=none
ssl.keyStore.location=/conf/server.pem
ssl.keyStore.type=PEM
authProvider.1=org.apache.zookeeper.server.auth.SASLAuthenticationProvider
sessionRequireClientSASLAuth=true
fips-mode=false
CONFIG
            # Credentials are scoped to this disposable ensemble.
            printf 'Server { org.apache.zookeeper.server.auth.DigestLoginModule required user_%s="%s"; };\n' \
                "$ZK_USERNAME" "$ZK_PASSWORD" > "$dir/conf/server.jaas"
        fi
        docker run -d --name "$prefix-$ordinal" --network "$network" --network-alias "zk$ordinal" \
            --platform linux/amd64 -e "JVMFLAGS=$jvm" -v "$dir/conf:/conf" -v "$dir/data:/data" "$image" >/dev/null
        nodes+=("$prefix-$ordinal")
        ips+=("$(docker inspect --format "{{(index .NetworkSettings.Networks \"$network\").IPAddress}}" "$prefix-$ordinal")")
    done

    for ordinal in "${!ips[@]}"; do
        ip=${ips[ordinal]}
        local ready=false
        for ((attempt=0; attempt<60; attempt++)); do
            if curl -fsS --noproxy '*' --max-time 1 "http://$ip:8080/commands/zabstate" 2>/dev/null \
                | python3 -c 'import json,sys; sys.exit(json.load(sys.stdin).get("zabstate") != "broadcast")' 2>/dev/null; then
                ready=true
                break
            fi
            if [[ $(docker inspect --format '{{.State.Running}}' "${nodes[ordinal]}") != true ]]; then
                printf 'ZooKeeper exited before forming in %s\n' "$network" >&2
                return 1
            fi
            sleep 1
        done
        if [[ $ready != true ]]; then
            printf 'ZooKeeper did not form in %s\n' "$network" >&2
            return 1
        fi
        endpoints+=("$ip:$socket")
    done
    local joined
    joined=$(IFS=,; printf '%s' "${endpoints[*]}")
    export ZK_ENDPOINTS="$joined"
    local trace="$work/$prefix.trace"
    if [[ $auth == digest-timeout ]]; then
        fault_trace=$trace
        local leader id leader_address address_file
        leader=$(curl -fsS --noproxy '*' --max-time 3 "http://${ips[0]}:8080/commands/leader" \
            | python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])')
        [[ $leader =~ ^[123]$ ]]
        id=3
        if (( leader == 3 )); then id=2; fi
        export ZK_REMOVE_ID=$id
        leader_address=${endpoints[leader-1]}
        address_file="$work/$prefix.addr"
        printf '%s routing the fault through leader %s, removing follower %s\n' "$implementation" "$leader" "$id" >&2
        python3 "$root/migration/scripts/drop-reconfig-reply.py" "$leader_address" "$address_file" "$trace" &
        proxy=$!
        for ((attempt=0; attempt<100; attempt++)); do
            if [[ -s $address_file ]]; then break; fi
            kill -0 "$proxy"
            sleep 0.05
        done
        ZK_FAULT_ENDPOINT=$(cat "$address_file")
        export ZK_FAULT_ENDPOINT
    fi
    NO_PROXY="*" no_proxy="*" timeout 75s "$binary" > "$result"
    if [[ $auth == digest-timeout ]]; then
        cat "$trace" >&2
        [[ $(grep -c ' request ' "$trace") == 2 ]]
        [[ $(grep -c ' withheld ' "$trace") == 1 ]]
        [[ $(grep -c ' forwarded .* code=-103$' "$trace") == 1 ]]
    fi
    cat "$result"
    cleanup_ensemble
}

for auth in digest sasl-tls digest-timeout; do
    run_ensemble go "$auth" "$work/go-probe"
    run_ensemble rust "$auth" "$root/rust/target/debug/examples/zk-ensemble-probe"
    diff -u "$work/go-$auth.out" "$work/rust-$auth.out"
done
printf 'go_executed=3 rust_executed=3 skipped=0 differences=0\n'
