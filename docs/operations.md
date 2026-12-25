# 运维与排障

下文使用 `default` 命名空间的 `zk`，命令从仓库根目录执行。先确认当前上下文和对象名。扩缩容、配置变更和版本升级都提交到 CR，保留 StatefulSet 给 Operator 管理。

## 如何判断变更完成

```bash
kubectl -n default get zk zk -o json | jq '{
  generation:.metadata.generation, operation:.status.operation,
  members:.status.members, conditions:.status.conditions}'
kubectl -n default get pods,pvc,pdb -l app.kubernetes.io/instance=zk -o wide
kubectl -n default describe zk zk
```

提交修改后，先将条件的 `observedGeneration` 与 `metadata.generation` 对齐。上一代的 True 可能短暂保留。可直接使用[等待函数](../config/samples/README.md#等待当前配置生效)。

集群稳定运行时，即使 Kubernetes 对象没有变化，Operator 也会在 30～60 秒后重新检查 ZooKeeper 成员和同步状态。实际执行时间还受队列和网络延迟影响。暂停调谐或完成停机后不安排这项巡检。若所有 Pod 仍 Ready，但 Operator 无法确认多数派，请同时检查管理端口连通性和业务客户端读写。观测失败也会触发驱逐保护。

| 现象 | 下一步 |
| --- | --- |
| `Available=False` | 看 leader 和已提交成员中的同步票数。新集群尚未形成多数派时，`Degraded` 仍可能为 False。停机和等待恢复也会使 Available 为 False。 |
| `Available=True`，`ConfigurationReady=False` | 已有多数派，目标成员或配置仍未全部就绪。检查 `operation.message`、Pod 事件和审批状态。 |
| `Progressing=True` | 可能正在处理新一代、滚动、等待卷容量或暂停。先看 reason，再检查对应资源。 |
| `Degraded=True` | 区分操作失败与已形成的多数派丢失。检查事件、凭据和运行中的成员，避免继续驱逐。 |
| `TopologyReady=False` | 对照 Pod 的 NODE 列、调度事件和节点标签。即使为 True，也只证明节点分散，不证明跨区。 |

当 `ConfigurationReady=False` 时，`MembershipUnknown` 表示尚未读取可信的成员配置，`MembershipMismatch` 表示成员数量、ID、角色、地址或端口与目标不符。成员符合预期后，继续检查投票成员就绪状态和 Pod 配置版本。

`currentVersion` 根据 Pod 镜像标签统计，缺少样本时可回退到目标标签。它不能证明每个进程的实际版本。停机后没有 Pod 时 `ConfigurationReady` 也可以为 True。最终请通过业务访问路径读写验证。

## 扩缩容与升级

按[完整示例](../config/samples/README.md#在线扩缩容和自动滚动)写一个 znode，扩到五个成员，再缩到三个并读回。一次只变更一个投票者。若第四个 Pod 一直 Pending，检查节点数量、分区约束、PVC 和镜像拉取。不要手动提交第五名成员。

镜像、静态配置和 JVM 变更会触发滚动。控制器先选 follower，确认替代 Pod 已同步后才继续。使用[手动审批](../config/samples/README.md#手动审批滚动)时，批准当前 `planHash`。修改目标后重新获取哈希。

若新模板导致 Pod 无法启动，检查事件后把 CR 改回已知可用配置。控制器定向修复失败 Pod 前，会确认目标 revision 仍在已提交且提供服务的投票者上运行。全体成员都已使用故障版本时，缺少这项证据，需人工评估恢复方案。详见[滚动与仲裁](design/0003-quorum-safety.md)。

### 单节点和双节点

单节点或两节点没有 quorum 余量，自动滚动会一直等。确认可以接受短暂停机后再加注解：

```bash
kubectl -n default annotate zk zk zookeeper.operator.io/allow-downtime-restart=true --overwrite
```

Operator 只对选定的 Pod 用带 UID 的 Delete，不修改 PDB。升级完成后可以移除注解。Manual 策略仍然需要 `approve-upgrade`。

```bash
kubectl -n default annotate zk zk zookeeper.operator.io/allow-downtime-restart-
```

## 暂停还是停机

[暂停调谐](../config/samples/README.md#暂停调谐和恢复)保留运行中的 Pod，健康观测也随之暂停。[计划停机](../config/samples/README.md#计划停机和原地恢复)记录投票集合和版本后将 StatefulSet 缩到零，恢复时先启动原成员。两者互斥，停机要求所有卷持久化。若 CR 已删除，改走[保留卷恢复](recovery.md)。

## 在线扩容 PVC

先确认 StorageClass 开启了 `allowVolumeExpansion`，驱动支持挂载中扩容。下面假设集群已有独立事务日志卷，两个目标值都大于原值。只有数据卷时去掉 `transactionLog`。

```bash
kubectl get sc
kubectl -n default patch zk zk --type=merge -p '{"spec":{"storage":{"data":{"size":"100Gi"},"transactionLog":{"size":"50Gi"}}}}'
kubectl -n default get zk zk -o json | jq '{generation:.metadata.generation, storage:[.status.conditions[] | select(.type=="StorageReady")]}'
kubectl -n default get pvc -w
```

每种申请增大的卷都单独预检。Webhook 读取第 0 个成员对应的 PVC，首次读取时若不存在则跳过。已有 PVC 必须属于当前集群，且未进入删除流程。即使 PVC 的请求容量已经达到目标，正在删除的卷也会导致本次 CR 更新被拒绝。此时先检查卷的删除原因和数据恢复情况，再提交扩容。

只有 PVC 的请求容量低于目标时，Webhook 才向 API Server 预演扩容。发生版本冲突时重新读取 PVC，核对归属和删除状态，最多尝试三次。若冲突持续，请重新提交更新。预演不会修改卷。准入后卷仍可能开始删除，其他成员也可能遇到配额或驱动限制，控制器会逐卷检查。

Operator 按名称和集群 UID 识别当前成员的 PVC，只增加请求量，保留 StatefulSet 原始卷模板。新增成员需要更大容量时，先创建目标容量的 PVC，再增加副本。缩容保留的卷在对应序号再次启用时处理。停止期间推迟到恢复时处理。工作负载命名空间的 PVC 权限新增了 `create` 和 `patch`。

核对 `StorageReady.observedGeneration` 与当前 generation 一致，再查看状态。新一代配置尚未检查容量时，旧条件会转为 `Unknown/PendingObservation`。若更新 PVC 遇到版本冲突，控制器会报告 `Unknown/ExpansionConflict` 并重新读取卷。等待容量时，消息包含已完成数量和一个待处理卷。所有活动卷 Bound、实际容量达到目标且无文件系统扩容等待时，才会报告 `True/CapacityReady`。若遇到 `ExpansionFailed` 或状态长期停在 `WaitingForCapacity`、`FileSystemResizePending`，检查 `kubectl describe pvc <卷名>`、CSI 事件和节点日志。扩容不会自动重启 Pod。仅支持离线扩容的驱动需要另行安排维护。部分卷已成功时不会回退容量，处理故障后控制器会重试。

## 客户端连不上

```bash
kubectl -n default get svc zk-client -o wide
kubectl -n default get endpointslice -l kubernetes.io/service-name=zk-client -o yaml
kubectl -n default get cm zk-discovery -o yaml
```

1. 在受影响客户端所在网络解析 Service DNS。用实际连接串和认证参数做只读请求，例如明文无认证时运行 `zkCli.sh -server zk-client.default.svc.cluster.local:2181 ls /`。
2. 如果连接被拒绝，对照 Service 端口、EndpointSlice 的就绪地址和 Pod 监听状态。Operator 通过成员地址观测，客户端通过 Service 的路径可能仍未就绪。
3. TCP 建连后若 TLS 握手或 SASL 登录失败，核对端口、证书 SAN、CA、用户和 JVM 参数。外部连接还要核对 [NodePort 或 LoadBalancer](configuration.md#服务与发现) 实际分配结果。

## Pod 下线与客户端重连

正常删除 Pod 时，kubelet 在终止 ZooKeeper 前执行 `sleep`，给客户端 Service 的路由更新留出时间。默认配置如下。

```yaml
spec:
  scheduling:
    preStopDelaySeconds: 5
    terminationGracePeriodSeconds: 60
```

- 设为 `0` 可关闭延迟。延迟必须小于总预算，默认给进程退出留约 55 秒。请按业务入口摘流耗时和进程退出耗时的高分位值另留余量。预算耗尽时进程可能被强杀。修改延迟会改变 Pod 模板，已有 Pod 退出时仍使用旧值。
- 自定义镜像需在 PATH 中提供 `sleep`。默认 5 秒只是缓冲，无法确认各节点 kube-proxy、DNS 或外部 LB 已经更新。存活探针触发重启时也可能执行钩子。强制删除、进程崩溃或节点掉电时不能依赖它。
- PDB 约束经过 Eviction API 的驱逐。直接删 Pod、StatefulSet 缩容和节点故障不受它保护。请通过 CR 缩容，让 Operator 先完成成员变更和 quorum 写入确认。删除整个 CR 会中断所有连接。

业务可以使用 `<name>-client`，或让支持多地址重试的客户端使用完整的 `ZOOKEEPER_HOSTS`。后者列出 Headless 域名，成员启动或终止期间也可能解析到暂时不可用的地址。避免只取第一项，扩缩容后应刷新地址列表。外部入口还需单独检查 LB 健康检查、连接排空和空闲超时。

路由更新不会迁移已有 TCP 连接。短暂断线时沿用原客户端重连，按选举时间和网络抖动设置会话超时，并核对服务端协商值。连接丢失时写入结果可能未知，重试前先核对状态。会话过期后旧临时节点会被清理，应用应重新建立会话、重建临时节点并恢复 Watch。一次性 Watch 触发后也要重新注册，重连后重新读取业务状态。

## 准入和凭据故障

Webhook 采用 `failurePolicy: Fail`。受管命名空间内创建或更新超时，先检查 Operator Pod、Webhook Service 和[证书信任链](design/0004-webhook-certificates.md)。其他命名空间可以存在未被本实例调谐的 CR。

若管理 Secret 丢失或内容发生变化，恢复原 `<name>-superuser` 凭据，避免用随机值替换。遇到同名资源冲突，先比对控制者 UID 与当前 CR 的 UID，勿直接删除或改写归属。

## 调谐并发与指标

Manager 参数 `--max-concurrent-reconciles` 默认是 2，控制可同时处理的不同集群数。同一集群仍按队列串行处理。每次调谐的上下文限时 90 秒。每个集群最多同时探测 8 个成员，整批限时 20 秒。整批超时时丢弃部分结果，避免把不完整的投票状态用于成员变更。

Manager 的 `/metrics` 提供以下指标，按 Operator 进程聚合。定位具体集群时结合 CR 状态和事件。

| 指标 | 含义 |
| --- | --- |
| `zookeeper_operator_ready_voters` | 成功读取成员配置后，每轮观测到的就绪且同步的投票成员数分布 |
| `zookeeper_operator_actions_total{action}` | 资源应用后进入各动作分支的次数，包含等待和无操作 |
| `zookeeper_operator_member_probe_duration_seconds` | 单个成员的探测耗时分布，包含失败探测 |
| `zookeeper_operator_member_probe_failures_total` | 成员探测失败次数 |
