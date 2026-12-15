# ZooKeeper Operator 示例

首次安装见[快速开始](../../README.md#快速开始)。如果已经创建了快速开始中的 `zk`，请直接使用下面的等待函数并跳过基础示例的 `kubectl apply`，避免把存储类从 `standard` 改回 `local-path`。以下命令从仓库根目录执行，使用 `default` 命名空间和 Bash；等待和 TLS 示例还用到 `jq`，TLS 示例另需 `openssl`。

每个 YAML 的 `metadata.name` 都不同。**每次只应用一个示例**，不要 `kubectl apply -f config/samples/`：有的示例需要先准备 Secret，有的使用较多资源或会暴露端口。大多数示例显式使用 `local-path`；没有这个 StorageClass 时，应用前改成集群实际提供的名称。TLS、JAAS、NodePort 和私有仓库示例使用默认 StorageClass；集群没有默认类时须显式填写。卷布局创建后不可更改。

| 文件 | 场景 |
|---|---|
| [`zk_v1alpha1_zookeepercluster.yaml`](zk_v1alpha1_zookeepercluster.yaml) | 3 节点起步；[在线扩缩容和自动滚动](#在线扩缩容和自动滚动) |
| [`zk_production.yaml`](zk_production.yaml) | 5 节点、独立事务日志卷、固定堆、PDB；每个副本使用 20Gi + 10Gi |
| [`zk_production_small.yaml`](zk_production_small.yaml) | 资源较少的环境：3 节点、每个副本使用 2Gi + 1Gi |
| [`zk_single_node_dev.yaml`](zk_single_node_dev.yaml) | 单节点、临时卷；Pod 重建会丢数据，[默认不允许有停机的滚动](../../docs/operations.md#单节点和双节点) |
| [`zk_manual_upgrade.yaml`](zk_manual_upgrade.yaml) | [手动审批滚动](#手动审批滚动) |
| [`zk_paused.yaml`](zk_paused.yaml) | [暂停调谐和恢复](#暂停调谐和恢复) |
| [`zk_stopped.yaml`](zk_stopped.yaml) | [计划停机和原地恢复](#计划停机和原地恢复) |
| [`zk_admin_disabled.yaml`](zk_admin_disabled.yaml) | 关闭 AdminServer，探针和观察改用 4lw |
| [`zk_observability.yaml`](zk_observability.yaml) | 自定义端口、JSON 格式日志、Pod 抓取注解、Admin Service 注解 |
| [`zk_discovery_metrics_disabled.yaml`](zk_discovery_metrics_disabled.yaml) | 关闭 discovery 和 ZooKeeper 内置 metrics |
| [`zk_service_loadbalancer.yaml`](zk_service_loadbalancer.yaml) | [LoadBalancer 和外部地址发现](#loadbalancer-和外部地址发现) |
| [`zk_service_nodeport.yaml`](zk_service_nodeport.yaml) | [通过 NodePort 连接](#通过-nodeport-连接) |
| [`zk_client_tls.yaml`](zk_client_tls.yaml) | [客户端 TLS 和证书续期](#客户端-tls-和证书续期) |
| [`zk_client_auth.yaml`](zk_client_auth.yaml) | [客户端 JAAS 认证](#客户端-jaas-认证) |
| [`zk_private_registry.yaml`](zk_private_registry.yaml) | [私有仓库拉取](#私有仓库拉取) |
| [`zk_zone_scheduling.yaml`](zk_zone_scheduling.yaml) | zone 打散、反亲和、toleration；zone 硬约束要求节点有对应标签 |
| [`zk_config_tuning.yaml`](zk_config_tuning.yaml) | `config.extra`、会话超时、日志和快照自动清理 |
| [`zk_storage_delete.yaml`](zk_storage_delete.yaml) | 删除 CR 时清理其可验证归属的 `data` 和 `datalog` PVC。**会删数据，仅用于测试。** |

## 等待当前配置生效

在当前 Bash 中定义 `wait_ready`，然后按场景逐段执行命令。它检查当前 spec 代际，避免把上一次调谐留下的 `Available=True` 当成本次操作完成。

```bash
wait_ready() {
  local name=$1 i
  for ((i = 0; i < 120; i++)); do
    if kubectl -n default get zk "$name" --request-timeout=5s -o json | jq -e '
      .metadata.generation as $g | (.status.conditions // []) as $c |
      .status.readyReplicas == .spec.replicas and
      any($c[]; .type == "Available" and .status == "True" and .observedGeneration == $g) and
      any($c[]; .type == "ConfigurationReady" and .status == "True" and .observedGeneration == $g) and
      any($c[]; .type == "Progressing" and .status == "False" and .observedGeneration == $g)
    ' >/dev/null; then
      return 0
    fi
    sleep 2
  done
  kubectl -n default describe zk "$name"
  return 1
}
```

如果等待失败，先检查 `kubectl -n default get pods,pvc` 和 `kubectl -n default describe zk <name>`，不要继续下一步。使用自定义命名空间时，要同时调整示例、命令和工作负载命名空间。Helm 设置 `watchNamespace`，Kustomize 在 `config/rbac/service_account.yaml` 修改工作负载 RoleBinding 的 namespace，`config/default` 会同步 manager 与 Webhook 范围。TLS 还要使用新的 Service 域名作为证书 SAN。

## 在线扩缩容和自动滚动

先在基础集群写一个测试 znode，再在线扩到 5、缩回 3。请先确认资源和存储可支持五个成员。不要直接修改 StatefulSet 的副本数。

```bash
kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml
wait_ready zk
# 确认通过 Service 可以列出根目录后，再执行下一条写入
kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 ls /
kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 create /demo-scale kept

kubectl -n default scale zk/zk --replicas=5
wait_ready zk
kubectl -n default get zk zk -o jsonpath='{.status.members}{"\n"}'

kubectl -n default scale zk/zk --replicas=3
wait_ready zk
kubectl -n default get pvc -l app.kubernetes.io/instance=zk
kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 get /demo-scale
```

缩容完成后应有 3 个成员，`data-zk-3` 和 `data-zk-4` 仍保留，znode 仍能读到 `kept`。

在另一终端运行 `kubectl -n default get pods -l app.kubernetes.io/instance=zk -w`。改变配置以触发自动滚动：

```bash
kubectl -n default patch zk zk --type merge -p '{"spec":{"config":{"syncLimit":4}}}'
wait_ready zk
kubectl -n default describe zk zk
kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 get /demo-scale
```

留意 `PodRestarted` 事件及 Pod 重建顺序：Operator 一次替换一个，优先替换 follower，最后替换 leader。这不保证单个客户端会话不断开。

改 `spec.image.tag` 也走同一流程。若要演示 `3.8.4` → `3.9.7`，从没有 `zk` 和同名残留 PVC 的环境开始，不要在已运行的 `3.9.7` 集群上先降级：

```bash
kubectl patch --local -f config/samples/zk_v1alpha1_zookeepercluster.yaml --type merge \
  -p '{"spec":{"image":{"tag":"3.8.4"}}}' -o yaml | kubectl apply -f -
wait_ready zk
kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 create /demo-version kept
kubectl -n default patch zk zk --type merge -p '{"spec":{"image":{"tag":"3.9.7"}}}'
wait_ready zk
kubectl -n default get zk zk -o jsonpath='{.status.currentVersion}{"\n"}'
kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 get /demo-version
```

预期版本为 `3.9.7`，znode 仍能读到 `kept`。

## 手动审批滚动

```bash
kubectl apply -f config/samples/zk_manual_upgrade.yaml
wait_ready zk-manual
kubectl -n default patch zk zk-manual --type merge -p '{"spec":{"config":{"syncLimit":4}}}'
kubectl -n default wait zk/zk-manual --for=jsonpath='{.status.operation.phase}'=WaitingForApproval --timeout=120s
plan_hash=$(kubectl -n default get zk zk-manual -o jsonpath='{.status.operation.planHash}')
kubectl -n default annotate zk zk-manual "zookeeper.operator.io/approve-upgrade=$plan_hash" --overwrite
wait_ready zk-manual
```

审批前不会启动这次滚动；改 spec 会使旧 hash 失效。如果已修改 spec，请重新等待并读取新计划。

## 暂停调谐和恢复

直接创建 `paused: true` 的 CR 不会生成 StatefulSet。先在本地把开关设为 `false` 再创建，集群就绪后打开暂停开关并提交一个配置变更：

```bash
kubectl patch --local -f config/samples/zk_paused.yaml --type merge \
  -p '{"spec":{"operation":{"paused":false}}}' -o yaml | kubectl apply -f -
wait_ready zk-paused
kubectl -n default patch zk zk-paused --type merge -p '{"spec":{"operation":{"paused":true},"config":{"syncLimit":4}}}'
kubectl -n default wait zk/zk-paused --for=jsonpath='{.status.conditions[?(@.type=="Progressing")].reason}'=ReconciliationPaused --timeout=120s
kubectl -n default get pods -l app.kubernetes.io/instance=zk-paused
```

已有 Pod 继续运行，不会因本次配置变更被替换。暂停期间旧的健康状态不刷新。恢复后，等待配置变更真正生效：

```bash
kubectl -n default patch zk zk-paused --type merge -p '{"spec":{"operation":{"paused":false}}}'
wait_ready zk-paused
```

## 计划停机和原地恢复

`stopped: true` 不是创建新集群的起始状态，先用持久卷启动并写入测试数据。停机后**不要删除 CR**：这不是删除集群后重新挂载旧 PVC 的流程。

```bash
kubectl patch --local -f config/samples/zk_stopped.yaml --type merge \
  -p '{"spec":{"operation":{"stopped":false}}}' -o yaml | kubectl apply -f -
wait_ready zk-stopped
kubectl -n default exec zk-stopped-0 -c zookeeper -- zkCli.sh -server zk-stopped-client:2181 create /demo-stop kept
kubectl -n default patch zk zk-stopped --type merge -p '{"spec":{"operation":{"stopped":true}}}'
kubectl -n default wait sts/zk-stopped --for=jsonpath='{.spec.replicas}'=0 --timeout=120s
kubectl -n default wait pod -l app.kubernetes.io/instance=zk-stopped --for=delete --timeout=120s
kubectl -n default get zk zk-stopped -o jsonpath='{.status.recoveryReplicas}{" "}{.status.recoveryVersion}{"\n"}'
kubectl -n default get pods,pvc -l app.kubernetes.io/instance=zk-stopped
```

此时所有 Pod 都已退出，恢复记录仍显示原来的 3 个成员和配置版本，PVC 仍在。恢复时 Operator 先启动原成员并重建 quorum：

```bash
kubectl -n default patch zk zk-stopped --type merge -p '{"spec":{"operation":{"stopped":false}}}'
wait_ready zk-stopped
kubectl -n default exec zk-stopped-0 -c zookeeper -- zkCli.sh -server zk-stopped-client:2181 get /demo-stop
```

应读到 `kept`。如果已经删除了 CR，请按[数据保留与恢复](../../docs/recovery.md)核对原成员和卷，不要直接重建同名集群来尝试接管。

## LoadBalancer 和外部地址发现

集群需要有能够为 Service 分配地址的 LoadBalancer 实现。若已安装 external-dns，应用前将示例中的 `zk-lb.example.com` 改成自己的域名，或删掉该注解。

```bash
kubectl apply -f config/samples/zk_service_loadbalancer.yaml
wait_ready zk-lb
kubectl -n default get svc zk-lb-client -w
```

看到 Service 分配外部地址后，退出 watch，再查看：

```bash
kubectl -n default get zk zk-lb -o jsonpath='{.status.endpoints.external}{"\n"}'
kubectl -n default get configmap zk-lb-discovery -o jsonpath='{.data.ZOOKEEPER_EXTERNAL}{"\n"}{.data.ZOOKEEPER}{"\n"}'
```

前两行应显示相同的外部连接串，第三行仍是内部 Service DNS。地址撤销后外部连接串也会消失。仅有地址不代表负载均衡器可连通；标准 kind 环境没有 LoadBalancer 实现时，地址一直 Pending 属于预期。此示例暴露明文 2181，仅在受控网络中使用。

## 通过 NodePort 连接

```bash
kubectl apply -f config/samples/zk_service_nodeport.yaml
wait_ready zk-nodeport
kubectl -n default get svc zk-nodeport-client
kubectl -n default get svc zk-nodeport-client -o jsonpath='{.spec.ports[?(@.name=="client")].nodePort}{"\n"}'
kubectl get nodes -o wide
```

从能访问节点的机器运行 `zkCli.sh -server '节点IP:30281' ls /`，示例固定申请 30281，运行前确认端口可用。若修改或省略 nodePort，使用 Service 实际分配的端口。不要用 `节点IP:2181`。节点地址与端口必须对客户端可达；kind 的节点容器 IP 不一定能从宿主机访问。NodePort 不会填充 `status.endpoints.external` 或 `ZOOKEEPER_EXTERNAL`，内部连接串仍可从 discovery 获取。此示例是明文连接，不要开放到公网。

## 客户端 TLS 和证书续期

这个示例创建独立集群 `zk-tls`，不会修改基础集群 `zk`。以下使用临时测试 CA；如果已有证书，直接按[证书配置](../../docs/configuration.md#为客户端启用-tls)创建不可变 Secret。默认 SAN 是 `zk-tls-client.default.svc.cluster.local`；修改集群域或命名空间时也要改这里。

```bash
tls_dir=$(mktemp -d)
tls_host=zk-tls-client.default.svc.cluster.local
openssl req -x509 -newkey rsa:2048 -nodes -days 7 -subj '/CN=zk-demo-ca' \
  -addext 'basicConstraints=critical,CA:TRUE' \
  -keyout "$tls_dir/ca.key" -out "$tls_dir/ca.crt"
printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$tls_host" > "$tls_dir/leaf.ext"

create_demo_tls_secret() {
  local name=$1
  openssl req -newkey rsa:2048 -nodes -subj "/CN=$tls_host" \
    -keyout "$tls_dir/server.key" -out "$tls_dir/server.csr" || return
  openssl x509 -req -in "$tls_dir/server.csr" -CA "$tls_dir/ca.crt" -CAkey "$tls_dir/ca.key" \
    -CAcreateserial -days 2 -extfile "$tls_dir/leaf.ext" -out "$tls_dir/server.crt" || return
  kubectl -n default create secret generic "$name" --type=kubernetes.io/tls \
    --from-file=tls.crt="$tls_dir/server.crt" --from-file=tls.key="$tls_dir/server.key" \
    --from-file=ca.crt="$tls_dir/ca.crt" --dry-run=client -o json |
    jq '.immutable = true' | kubectl -n default create -f -
}

create_demo_tls_secret zk-tls-server
kubectl apply -f config/samples/zk_client_tls.yaml
wait_ready zk-tls
kubectl -n default get configmap zk-tls-discovery -o jsonpath='{.data.ZOOKEEPER}{" TLS="}{.data.ZOOKEEPER_TLS}{"\n"}'
```

连接串应指向 `2282`，且 `TLS=true`。用镜像内的 `zkCli.sh` 连接客户端 Service，验证真实的 ZooKeeper 读写。命令从 Pod 内复用已挂载的 CA；独立客户端也要配置信任相同的 CA。

```bash
zk_tls() {
  kubectl -n default exec zk-tls-0 -c zookeeper -- env \
    CLIENT_JVMFLAGS='-Dzookeeper.client.secure=true -Dzookeeper.clientCnxnSocket=org.apache.zookeeper.ClientCnxnSocketNetty -Dzookeeper.ssl.trustStore.location=/client-tls/ca.crt -Dzookeeper.ssl.trustStore.type=PEM' \
    zkCli.sh -server "$tls_host:2282" "$@"
}
zk_tls create /demo-tls kept
zk_tls get /demo-tls
```

续期时，用**同一份 CA** 签发新证书并创建**新名字**的不可变 Secret，不要覆盖旧 Secret。切换后等所有 Pod 就绪，再确认各 Pod 引用了新 Secret，且 znode 仍可读：

```bash
create_demo_tls_secret zk-tls-server-v2
kubectl -n default patch zk zk-tls --type merge -p '{"spec":{"clientTLS":{"secretName":"zk-tls-server-v2"}}}'
wait_ready zk-tls
kubectl -n default get pods -l app.kubernetes.io/instance=zk-tls \
  -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.spec.volumes[?(@.name=="client-tls-secret")].secret.secretName}{"\n"}{end}'
zk_tls get /demo-tls
```

三行 Pod 输出都应是 `zk-tls-server-v2`，读操作应返回 `kept`。确认无其他用户引用后再删除旧 Secret。TLS 只保护客户端连接，不加密成员之间的流量，也不要求客户端证书。[更多限制](../../docs/configuration.md#为客户端启用-tls)

## 客户端 JAAS 认证

创建示例账号 Secret（这里的密码仅用于演示），然后应用 CR：

```bash
kubectl -n default create -f - <<'YAML'
apiVersion: v1
kind: Secret
metadata:
  name: zk-jaas-users
  namespace: default
type: zookeeper.operator.io/jaas-users
immutable: true
stringData:
  app: demo-password-do-not-use-in-production
YAML
kubectl apply -f config/samples/zk_client_auth.yaml
wait_ready zk-jaas
```

用户名允许 1–64 位 ASCII 字母、数字、下划线和连字符；`super` 保留给 Operator。密码允许 1–256 位可打印 ASCII，不能含 `${`。业务应用只挂载自己的客户端 JAAS 文件，不挂载 ZooKeeper 的账号 Secret 或管理 Secret：

```text
Client {
  org.apache.zookeeper.server.auth.DigestLoginModule required
  username="app"
  password="demo-password-do-not-use-in-production";
};
```

在安装了 ZooKeeper 客户端、能访问 Service 的环境中运行（按需修改域名）：

```bash
CLIENT_JVMFLAGS='-Dzookeeper.fips-mode=false -Djava.security.auth.login.config=/path/to/client-jaas.conf' \
  zkCli.sh -server zk-jaas-client.default.svc.cluster.local:2181 create /jaas-demo kept
CLIENT_JVMFLAGS='-Dzookeeper.sasl.client=false' \
  zkCli.sh -server zk-jaas-client.default.svc.cluster.local:2181 get /jaas-demo
```

第一条应创建 znode，第二条应因未认证而被拒绝。如果同时启用了 `spec.clientTLS`，改用 TLS 端口 `2282` 并配置客户端信任链。JAAS 只认证 ZooKeeper 会话，不加密流量，也不保护 AdminServer HTTP 接口。清理示例时，在 `kubectl delete zk zk-jaas` 完成后删除自行创建的 `zk-jaas-users` Secret。

## 私有仓库拉取

将受支持的 ZooKeeper 镜像推送到节点可达的私有仓库。准备一个只含该仓库授权、并且在 `auths` 中含实际凭据的 Docker config JSON；只含本机 `credsStore` 或 `credHelpers` 的配置不能直接供节点拉取。创建 Secret，不要把文件或凭据提交到仓库：

```bash
kubectl -n default create secret generic zk-regcred --type=kubernetes.io/dockerconfigjson \
  --from-file=.dockerconfigjson=/path/to/registry-config.json
```

把 YAML 的 `image.repository` 和 `image.tag` 改为你的镜像，再应用：

```bash
kubectl apply -f config/samples/zk_private_registry.yaml
wait_ready zk-private-registry
kubectl -n default get pod zk-private-registry-0 \
  -o jsonpath='{.spec.imagePullSecrets[*].name}{"\n"}{.spec.initContainers[*].image}{"\n"}{.spec.containers[*].image}{"\n"}'
```

应看到 `zk-regcred`，且 init 和主容器都指向私有仓库。遇到 `ImagePullBackOff` 时，用 `kubectl -n default describe pod zk-private-registry-0` 查看拉取事件。`unauthorized` 时核对 Secret 和镜像仓库地址；`proxyconnect` 时检查节点容器运行时的代理配置，内网仓库若不走代理，应加入运行时的 `NO_PROXY`。

## 清理

用 `kubectl delete -f <使用的示例文件>` 删除对应 CR。默认 `Retain`，PVC 不会随 CR 删除；下次用相同名字从头演示时，先确认测试数据不再需要，再删除该集群残留的 PVC。不要删除其他集群的卷。`zk_storage_delete.yaml` 演示 CR 删除时清理 PVC；即使使用这个策略，**缩容也不会清理 PVC**。PV 会不会随 PVC 删除取决于 StorageClass 的回收策略。

TLS 示例的 Secret 由你创建，删除 `zk-tls` 后可清理它们和临时目录（如无其他使用者）：

```bash
kubectl -n default delete secret zk-tls-server zk-tls-server-v2 --ignore-not-found
rm -r -- "$tls_dir"
```
