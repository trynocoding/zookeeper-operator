# ZooKeeper Operator

在 Kubernetes 上用一个 `ZookeeperCluster` 管理 Apache ZooKeeper 3.8.x / 3.9.x。修改副本数后，Operator 逐个增减 ZooKeeper 投票成员。修改镜像或配置后，它会检查多数派，逐个替换 Pod，优先重启 follower。

项目处于开发阶段，API 为 `zookeeper.operator.io/v1alpha1`，短名 `zk`。请在干净环境中安装当前版本。支持 ZooKeeper 工作负载的滚动更新，尚未提供旧开发版 Operator 或 CRD 的迁移流程。

[部署与验证](#快速开始) · [场景示例](config/samples/README.md) · [配置与接入](docs/configuration.md) · [Console REST API](docs/console-api.md) · [运维与排障](docs/operations.md) · [数据恢复](docs/recovery.md) · [控制器设计](docs/design/0001-redesign.md) · [开发测试](docs/development.md)

## 快速开始

请在新终端从仓库根目录执行，使用 Bash 和一个**全新的本地 kind 集群**。需要 make、支持 `docker save --platform` 的 Docker、kind、kubectl、Helm 3.19 和能拉取构建依赖与 ZooKeeper 镜像的网络。Chart 要求 Kubernetes 1.34+。创建的三个 ZooKeeper Pod 各申请 250m CPU、512Mi 内存和 5Gi 存储。

### 1. 安装 Operator

先用 `kind get clusters` 确认 `zk-demo` 未被占用。任一步失败时先排查，避免继续使用同名旧环境。下面按 Docker 服务端的平台导入镜像，避免本地只缓存了部分平台时导入失败。

```bash
demo_dir=$(mktemp -d)
export KUBECONFIG="$demo_dir/kubeconfig"
kind create cluster --name zk-demo --image kindest/node:v1.35.0 --wait 120s
make docker-build
docker pull zookeeper:3.9.7
platform=$(docker version --format '{{.Server.Os}}/{{.Server.Arch}}')
docker save --platform "$platform" zookeeper-operator:dev zookeeper:3.9.7 |
  docker exec -i zk-demo-control-plane ctr -n k8s.io images import --platform "$platform" -
helm install zookeeper-operator ./charts/zookeeper-operator \
  --namespace zookeeper-operator-system --create-namespace \
  --set-string image.tag=dev --atomic --timeout 5m
kubectl -n zookeeper-operator-system get deploy,pods
kubectl get storageclass
```

每个集群安装一个 release。Operator 和 Webhook 证书位于 `zookeeper-operator-system`，默认只管理已有的 `default` 命名空间。要使用自己的镜像、工作负载命名空间或 Kustomize，见[安装选项](docs/development.md)。

### 2. 创建三个成员

[基础示例](config/samples/zk_v1alpha1_zookeepercluster.yaml)指定了 `local-path`。这里用本地补丁切换到 kind 的 `standard`，仓库文件保持原样。先通过 API Server 试提交，确认准入 Webhook 可用。

```bash
sample() {
  kubectl patch --local -f config/samples/zk_v1alpha1_zookeepercluster.yaml \
    --type=merge -p '{"spec":{"storage":{"data":{"storageClassName":"standard"}}}}' -o yaml
}
sample | kubectl create --dry-run=server -f -
sample | kubectl create -f -
kubectl -n default wait zk/zk --for=condition=ConfigurationReady --timeout=5m
kubectl -n default get zk,pods,pvc -o wide
kubectl -n default get cm zk-discovery -o yaml
```

首次启动应看到 `zk-0` 到 `zk-2` 就绪，三个数据卷为 Bound。单节点 kind 允许成员同机，因此可能出现 `Available=True` 和 `TopologyReady=False`。这套环境适合验证功能，无法承受整台主机故障。

### 3. 从 Service 写入并读回

```bash
zkcli() {
  kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 "$@"
}
zkcli ls /
zkcli create /operator-demo hello
zkcli get /operator-demo
```

先确认 `ls /` 能列出 `zookeeper`，再写入。最后应读到 `hello`。若首次连接被拒绝，检查 [Service 和端点](docs/operations.md#客户端连不上)，待只读请求成功后再继续。写入时断线应先读回确认结果。

### 4. 下一步

- [扩到五个成员再缩回三个](config/samples/README.md#在线扩缩容和自动滚动)。沿用本例时跳过重新应用 YAML 的步骤，保留 `standard` 存储类。修改 `zk` 即可，直接修改 StatefulSet 会绕过成员交接。
- [启用客户端 TLS 或 JAAS](docs/configuration.md#客户端安全)。两项都在创建时决定，请使用独立示例。快速开始默认使用明文，未强制认证。
- [扩容 PVC](docs/operations.md#在线扩容-pvc) 需要支持在线扩容的驱动。默认保留 PVC，保留卷不能代替备份。

### 5. 清理演示环境

仅在确认演示数据可以丢弃时执行。删除整个 kind 集群会一并销毁其中的本地卷，即使 CR 的回收策略是 `Retain`。

```bash
kind delete cluster --name zk-demo
rm -f "$demo_dir/kubeconfig"
rmdir "$demo_dir"
unset KUBECONFIG
```

在共享集群中请按[示例清理说明](config/samples/README.md#清理)单独删除实例。等实例完成删除后再卸载 Operator，避免 finalizer 无人处理。

## 支持范围

| 任务 | 当前行为 |
| --- | --- |
| 成员管理 | 1–255 个 participant，支持 `kubectl scale`。三成员可容忍一名失效，五成员可容忍两名。单、双成员没有在线滚动余量。 |
| 发布和停机 | 自动滚动或按计划哈希审批。可暂停调谐，也可记录原成员后停机，保留持久卷。 |
| 可用性 | 支持主机反亲和、跨区分布和 Pod 中断预算。客户端仍需处理重连、会话过期和结果未知的写入。 |
| 访问 | ClusterIP、NodePort、LoadBalancer、连接信息 ConfigMap。客户端 TLS 和 JAAS 可组合使用。 |
| 边界 | 不管理 observer、业务 znode 或 ACL，不提供 quorum TLS、mTLS、备份编排、HPA 或监控规则。 |

[Apache License 2.0](LICENSE)
