# ZooKeeper Operator

在 Kubernetes 上管理 Apache ZooKeeper 3.8.x / 3.9.x：部署、在线扩缩容、滚动升级、停止恢复、PVC 保留和在线扩容。

API 是 `zookeeper.operator.io/v1alpha1` 的 `ZookeeperCluster`，短名 `zk`。实现用 Go 和 controller-runtime。成员变更走 ZooKeeper 3.5+ 的 `reconfig`，由 Operator 里的 Go 客户端执行。容器脚本和 readiness 探针只负责启动和健康检查，不改成员表。

设计文档：

- [重设计](docs/design/0001-redesign.md)：API 和整体设计
- [实现说明](docs/design/0002-implementation-notes.md)：实现中踩过的坑
- [三节点安全契约](docs/design/0003-quorum-safety.md)：三节点验证后的行为契约

代码要求 Go 1.27.4 或更新版本。CRD 不使用 CEL，设计目标 Kubernetes 1.28+；完整回归是在 Kubernetes v1.37.1 上分别用 ZooKeeper 3.8.4 和 3.9.7 做的。

## 功能

### 部署

创建 CR 后，Operator 会生成这些资源：

- StatefulSet `<name>`，Pod 名 `<name>-0`、`<name>-1`……，使用 `Parallel` 和 `OnDelete`。
- Service：`<name>-headless`、`<name>-client`、`<name>-admin`、`<name>-metrics`。
- PodDisruptionBudget `<name>`。
- ConfigMap `<name>-config`（可变，放引导种子）和 `<name>-config-<hash>`（不可变，放静态 `zoo.cfg` 和 `logback.xml`）。
- discovery ConfigMap `<name>-discovery`。
- Secret `<name>-superuser`，自动生成 Operator 凭据，用于读取成员配置和执行 reconfig。
- 启用 `clientAuth` 时，Operator 根据账号 Secret 和管理凭据的版本生成不可变 Secret `<name>.jaas-<hash>`，存放服务端 JAAS 文件。

默认值：3 副本，镜像 `zookeeper:3.9.7`，数据卷 20Gi，回收策略 Retain。副本数范围 1–255。

CR 带 `status` 和 `scale` 子资源，`kubectl scale zk` 可以改 `spec.replicas`。

所有子资源用 server-side apply 管理，字段管理器固定为 `zookeeper-operator`。写入前会校验 ownerReference，同名但无主的对象不会被接管。

PDB 默认 `minAvailable = quorum(replicas)`。`spec.disruptionBudget.minAvailable` 只能收紧，低于 Operator 的安全下限时自动抬高；直接修改副本数与 `kubectl scale` 都使用这条规则。成员变更或滚动过渡期，Operator 会按已观测的投票余量收紧预算。无法验证 quorum 时，下限会高到连运行中的 NotReady Pod 也驱逐不了。

### 成员变更

扩容按成员逐个做：

1. 在 `status.pendingJoin` 记录要加入的 ordinal。
2. 只给这个 Pod 下发 join seed，其他成员继续用已有动态配置。
3. 等新 Pod 连接、同步，并确认它和当前 leader 的 epoch 一致。
4. 用旧配置版本提交加入。
5. 确认新配置生效，再处理下一个。

缩容先把最高 ordinal 的投票成员从配置里移除，确认移除后的配置完成一次 quorum 写入，再把 StatefulSet 缩一。被移除 Pod 的 PVC 保留。

集群固定以动态重配置模式运行：`standaloneEnabled=false`、`reconfigEnabled=true`。缩容确认会在 ZooKeeper 根下写 `/.zookeeper-operator-membership`，用来证明配置版本已经通过一次 quorum 写入；不要删这个节点。

成员变更和滚动升级串行。扩容如果能为卡住的滚动增加 quorum 余量，可以先执行。

停止和恢复用 `status.recoveryReplicas`、`status.recoveryVersion` 记录停机前的成员集合和配置版本。恢复时先按记录启动原投票成员，形成 quorum 后再调谐新的副本目标。

### 升级

改镜像、zoo.cfg、logback 或 JVM 参数都会生成新的 revision。zoo.cfg 或 logback 变化时，Operator 还会发布一个新的不可变静态配置 ConfigMap。StatefulSet 使用 OnDelete，Pod 什么时候重建由 Operator 决定。

滚动一次只重启一个 Pod：

- follower 先，leader 最后。
- 每次等替代 Pod Ready、同步，并确认剩余投票者还有余量。
- 默认通过 Eviction API 驱逐，PDB 会参与判断。
- 明确未运行、尚未加入成员表的 Pod，或用户显式允许停机的 Pod，用带 UID 的 Delete。

`upgrade.strategy: Manual` 时，Operator 先算出计划并停在 `WaitingForApproval`。`status.operation.planHash` 是待审批的 hash，批准用 `zookeeper.operator.io/approve-upgrade=<hash>`。spec 代际、revision 或 config hash 变了，hash 也会变。

单节点和双节点没有在线滚动余量，默认等待。显式加 `zookeeper.operator.io/allow-downtime-restart=true` 后，Operator 会重启选定的 Pod，但不修改 PDB，也不放宽节点 drain 的保护。

回滚就是把镜像和配置改回旧值。这里有个前提：旧 revision 必须还在至少一个已提交且正在服务的投票 Pod 上运行。如果目标 revision 还没有被任何 serving 投票者验证过，Operator 不会用它强制重建旧 Pod。所有 Pod 都已经滚到坏 revision 时，没有旧证据可用，需要人工恢复。

### Pod 下线与客户端重连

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

### 配置

常用 zoo.cfg 键有强类型字段：

- 时间和会话：`tickTime`、`initLimit`、`syncLimit`、`maxClientCnxns`、`globalOutstandingLimit`。
- 事务和快照：`snapCount`、`preAllocSize`、`autopurge.snapRetainCount`、`autopurge.purgeInterval`。
- 端点：`adminServer.enabled/port`、`metrics.enabled/port`、`fourLetterWordWhitelist`。

`config.extra` 接长尾键，最多 128 个。事务日志保留 ZooKeeper 默认的同步刷盘策略，禁止通过 `config.extra.forceSync` 或 `jvm.extraOptions` 的 `-Dzookeeper.forceSync` 覆盖。Operator 自己管理的键、`server.*`、`group.*`、`weight.*` 不能写在里面。

AdminServer 可以关闭。关闭后，探针和状态观测改用 4lw，白名单必须保留 `ruok` 和 `srvr`。

日志级别支持 TRACE、DEBUG、INFO、WARN、ERROR，格式支持 plain 和 json。json 只是 logback pattern 的近似，不做字段转义。

静态配置放在 ConfigMap，init 容器复制到 PVC 的 `/data/conf`。动态成员文件由 ZooKeeper 自己维护，也放在 PVC 上，所以 Pod 重启后 `dynamicConfigFile` 指针不会丢。

### 存储

`storage.data` 是数据卷，`storage.transactionLog` 是可选的独立事务日志卷，对应 `dataLogDir=/datalog`。

支持的字段：`size`、`storageClassName`、`accessModes`、`volumeMode`（只支持 Filesystem）、`reclaimPolicy`（Retain/Delete）、`ephemeral`。

PVC 默认 Retain。缩容不删 PVC。删除 CR 时，Operator 先删 StatefulSet 和 Pod，再删除归属可验证且策略为 Delete 的 PVC，最后删除自己拥有的 discovery ConfigMap。

新 PVC 带 `zookeeper.operator.io/cluster-uid` 标签。没有这个标签的旧卷不会被自动清理或接管。

init 容器从 Pod ordinal 生成 `myid`。如果数据卷里已经有不同的 `myid`，它会拒绝覆盖并退出，避免把旧卷挂到错误的成员上。

#### 在线扩容 PVC

先确认 StorageClass 开启了 `allowVolumeExpansion`，驱动支持挂载中扩容。下面假设集群已有独立事务日志卷，两个目标值都大于原值。只有数据卷时去掉 `transactionLog`。

```bash
kubectl get sc
kubectl patch zk zk --type=merge -p '{"spec":{"storage":{"data":{"size":"100Gi"},"transactionLog":{"size":"50Gi"}}}}'
kubectl get zk zk -o json | jq '{generation:.metadata.generation, storage:[.status.conditions[] | select(.type=="StorageReady")]}'
kubectl get pvc -w
```

每种申请增大的卷都单独预检。Webhook 读取第 0 个成员对应的 PVC，首次读取时若不存在则跳过。已有 PVC 必须属于当前集群，且未进入删除流程。即使 PVC 的请求容量已经达到目标，正在删除的卷也会导致本次 CR 更新被拒绝。此时先检查卷的删除原因和数据恢复情况，再提交扩容。

只有 PVC 的请求容量低于目标时，Webhook 才向 API Server 预演扩容。发生版本冲突时重新读取 PVC，核对归属和删除状态，最多尝试三次。若冲突持续，请重新提交更新。预演不会修改卷。准入后卷仍可能开始删除，其他成员也可能遇到配额或驱动限制，控制器会逐卷检查。

Operator 按名称和集群 UID 识别当前成员的 PVC，只增加请求量，保留 StatefulSet 原始卷模板。新增成员需要更大容量时，先创建目标容量的 PVC，再增加副本。缩容保留的卷在对应序号再次启用时处理。停止期间推迟到恢复时处理。工作负载命名空间的 PVC 权限新增了 `create` 和 `patch`。

核对 `StorageReady.observedGeneration` 与当前 generation 一致，再查看状态。新一代配置尚未检查容量时，旧条件会转为 `Unknown/PendingObservation`。若更新 PVC 遇到版本冲突，控制器会报告 `Unknown/ExpansionConflict` 并重新读取卷。等待容量时，消息包含已完成数量和一个待处理卷。所有活动卷 Bound、实际容量达到目标且无文件系统扩容等待时，才会报告 `True/CapacityReady`。若遇到 `ExpansionFailed` 或状态长期停在 `WaitingForCapacity`、`FileSystemResizePending`，检查 `kubectl describe pvc <卷名>`、CSI 事件和节点日志。扩容不会自动重启 Pod。仅支持离线扩容的驱动需要另行安排维护。部分卷已成功时不会回退容量，处理故障后控制器会重试。

### JVM、资源和调度

`resources` 原样传给 ZooKeeper 容器。`jvm.heapSize` 不填时，Operator 取 memory limit 的 70%；没有 limit 时用 1Gi，最低 256Mi。

`jvm.extraOptions` 一个元素一个参数。元素里不能有空白，不能覆盖 `skipACL` 或 `superDigest`。

调度字段：`nodeSelector`、`tolerations`、`affinity`、`topologySpreadConstraints`、`priorityClassName`、`preStopDelaySeconds`、`terminationGracePeriodSeconds`。未设置 `scheduling.affinity` 时，默认优先把同一集群的成员分到不同 hostname；节点不足时仍允许同节点调度。显式配置 `affinity` 会替换默认规则。`podMetadata` 可以加标签和注解，Operator 自己的标签优先。

可通过 `spec.availability` 选择高可用策略。

```yaml
spec:
  replicas: 3
  availability:
    mode: ZoneAware
    minDomains: 3
```

- `Preferred` 为默认策略，采用上面的软反亲和规则。
- `Strict` 在已有 affinity 上追加硬反亲和，同集群每个 hostname 只允许一个成员。节点不足时新 Pod 保持 Pending。
- `ZoneAware` 在 Strict 基础上为 `topology.kubernetes.io/zone` 增加 `DoNotSchedule`、`maxSkew: 1` 的分布约束。仅此模式可设置 `minDomains`，默认 3。需要节点带 zone 标签且调度器支持 minDomains。请勿同时自定义相同的硬 zone 分布约束。

**启用 ZoneAware 前先核对可用区数量。** 如果符合调度条件的 zone 少于 `minDomains`，调度器按 0 计算全局最小值。配合 `maxSkew: 1`，新建集群时每个 zone 最多能放一个成员。例如只有两个可用 zone 且沿用默认值 3 时，即使有五台节点，五副本集群也最多只能调度两个成员，无法形成三票多数派。扩容时，待加入的 Pod 如果一直 Pending，控制器会等待它同步，原有投票配置不会因这次调度失败而扩大。

可用 `kubectl describe pod <Pending 的 Pod>` 查看调度事件。确认节点标签、亲和性和卷绑定后，补足可用区，或根据实际容灾要求调整策略。降低 `minDomains` 会改变允许的成员分布。

切换策略会改变 Pod 模板，沿用升级审批和 quorum 保护。先核查节点数量及本地卷的节点绑定，避免重建后 Pod 无法调度。`TopologyReady` 以受管 Pod 的实际 nodeName 判断是否分散到不同节点，不验证物理机房或 zone 标签。用 `kubectl get pods -o wide` 和 `kubectl get nodes -L topology.kubernetes.io/zone` 复核。

从私有仓库拉取 ZooKeeper 镜像时，在同一命名空间创建 `kubernetes.io/dockerconfigjson` Secret，再设置 `spec.imagePullSecrets: [{name: regcred}]`。凭据用于主容器和 init 容器，不会修改 ServiceAccount。

Pod 默认非 root（uid/gid 1000）、只读根文件系统、丢弃全部 capability、RuntimeDefault seccomp、不挂 ServiceAccount token。

### 服务与发现

四个 Service 的用途：

- `headless`：给成员互相发现用，发布未 Ready 地址；包含 client/quorum/election，以及启用时的 admin/metrics 端口。
- `client`：客户端入口，默认 ClusterIP，可改 NodePort 或 LoadBalancer，支持注解。
- `admin`：AdminServer 入口，固定 ClusterIP，支持注解。
- `metrics`：Prometheus 抓取入口，固定 ClusterIP。

客户已规划节点端口时，可在 [NodePort 示例](config/samples/zk_service_nodeport.yaml) 中指定端口，例如：

```yaml
spec:
  services:
    client:
      type: NodePort
      nodePort: 30281
```

客户端通过可达的节点地址和端口（如 `<NodeIP>:30281`）连接。集群内 Service 端口仍为明文 `2181` 或 TLS `2282`。请限制允许访问的来源，使用 TLS 时确保连接地址在证书 SAN 中。

- 仅 `type: NodePort` 可填写 `nodePort`。新建时省略该字段由 Kubernetes 分配。移除该字段不保证换号。如需改号，直接指定新值，并同步更新外部客户端和防火墙规则。切回 `ClusterIP` 时同时删除该字段。
- 端口必须在目标集群的 NodePort 范围内且未被占用。CR 通过校验后，API Server 在写入 Service 时才分配端口。失败时 Operator 会重试指定值，错误见 `status.operation.message`。新建失败不会自动换号，更新失败时原 Service 保留旧端口。
- 用 `kubectl get svc <集群名>-client` 核对实际映射。NodePort 不会自动发布外部地址，需自行选择客户端可达的节点地址。

discovery ConfigMap 的内容：

```yaml
ZOOKEEPER: "zk-client.default.svc.cluster.local:2181"
ZOOKEEPER_HOSTS: "zk-0.zk-headless.default.svc.cluster.local:2181,..."
ZOOKEEPER_PORT: "2181"
ZOOKEEPER_TLS: "false"
ZOOKEEPER_CHROOT: ""
ZOOKEEPER_DISCOVERY_HASH: "..."
```

`status.endpoints` 和 `status.discovery.hash` 也会写一份，消费者不一定要读 ConfigMap。

当 client Service 是 `LoadBalancer` 且已分配地址时，`status.endpoints.external` 和 discovery 的 `ZOOKEEPER_EXTERNAL` 才会发布外部连接串，例如 `192.0.2.10:2181,zk.example.com:2181`。地址读取自 Service 的 `status.loadBalancer.ingress`（IP 或 hostname），不会替换内部的 `ZOOKEEPER`。地址撤销后，外部连接串也会移除。

### 状态和事件

Conditions 都带 `observedGeneration`：

- `Available`：leader 存在，且已提交投票成员中的 serving 数量达到 quorum。恢复记录未满足时是 False/RecoveryPending，停机时是 False/Stopped。
- `Progressing`：spec 代际未处理完，或 `status.operation` 还在进行。
- `Degraded`：最近一次操作失败，或曾经可用之后丢了 quorum。
- `ConfigurationReady`：期望成员都在跑当前 revision 和 config hash。

`status.members` 列出每个成员的 id、pod、role、ready、synced、version。`status.leader`、`quorum`、`replicas`、`readyReplicas`、`currentVersion`、`targetVersion` 也在里面。`currentVersion` 取多数 Pod 的镜像 tag，`targetVersion` 是 spec 里的目标 tag；滚动时两者不同。`status.selector` 给 scale 子资源用。

`status.operation` 的类型是 None、ScaleUp、ScaleDown、Upgrade、Reconfigure 之一，当前实现使用前四种。它还记录阶段、消息、进度、planHash、开始和完成时间。Operator 重启后会重新观测，不会把进行中的操作当成完成。

Event 覆盖无效配置、成员增删失败、Pod 重启、操作完成、PVC 保留和未验证卷等。

ZooKeeper 的 Prometheus provider 可以打开，默认 7000。Operator 自己暴露 controller-runtime 的标准指标。

### 安全和准入

每个集群自动生成 `<name>-superuser` Secret，供 Operator 读取 `/zookeeper/config` 和执行 reconfig。不要把这份管理凭据分发给业务。未启用 JAAS 时，Operator 使用 ZooKeeper 原生 `digest`，业务访问不强制认证；启用 JAAS 后，Operator 使用独立的 SASL 管理账号。

默认 4lw 白名单只有 `ruok`、`srvr`、`mntr`，不设置 `skipACL`。

#### 为客户端启用 TLS

创建集群前，在同一命名空间准备证书和未加密的私钥。`tls.crt` 应为 PEM，叶证书在前，后接中间证书；`ca.crt` 是 PEM 信任链。证书 SAN 必须包含内部客户端 Service 的完整域名（示例为 `zk-tls-client.default.svc.cluster.local`）。如客户端使用 `ZOOKEEPER_HOSTS` 或外部连接串，也要为其访问的每个 hostname/IP 提供对应的 SAN。

```bash
kubectl -n default create secret generic zk-tls-server --type=kubernetes.io/tls \
  --from-file=tls.crt=server.crt --from-file=tls.key=server.key --from-file=ca.crt=ca.crt \
  --dry-run=client -o json | jq '.immutable = true' | kubectl create -f -
kubectl apply -f config/samples/zk_client_tls.yaml
```

示例创建独立集群 `zk-tls`，不会修改快速开始中的 `zk`。要生成测试证书、验证连接或演示续期，见[客户端 TLS 示例](config/samples/README.md#客户端-tls-和证书续期)。客户端 Service 和 discovery 改用 `2282`，`ZOOKEEPER_TLS=true`；客户端仍需启用 ZooKeeper TLS 并信任 `ca.crt`。LoadBalancer 应保留 TCP 透传，让客户端与 ZooKeeper 建立 TLS。`2181` 仅绑定到 Pod 的 `127.0.0.1`，不发布到集群网络；该回环地址用于 ZooKeeper 3.8+ 动态成员配置。TLS 模式必须保留 AdminServer，供 Operator 观测成员状态。Quorum、选举和 AdminServer 流量不加密，不要求客户端证书（不是 mTLS）。

TLS 模式在创建时确定，不能给已有明文 ensemble 原地开启。证书到期前，以相同的 `ca.crt` 创建**新名字**的不可变 Secret，再修改 `spec.clientTLS.secretName`。Operator 验证证书后按现有 quorum 门禁滚动；完成前保留旧 Secret。不要删除后重建同名 Secret，也不要在此流程中更换 CA。若在线证书已过期，Operator 不能通过 TLS 验证成员并自动滚动，请在过期前续期。

#### 为客户端启用 JAAS 用户名、密码认证

创建集群时设置 `spec.clientAuth.usersSecretName`，指向同 namespace、类型为 `zookeeper.operator.io/jaas-users` 的不可变 Secret。每个键是用户名，值是密码。Operator 通过私有 Secret 挂载服务端 JAAS 文件；业务客户端使用 SASL `DIGEST-MD5` 登录，匿名、错误密码及仅使用 `addauth digest` 的连接都不能执行 znode 操作。Java 客户端（包括 `zkCli`）必须设置 `-Dzookeeper.fips-mode=false` 才会使用 `DIGEST-MD5`，否则按匿名连接处理并被拒绝。未配置 `clientAuth` 时不强制认证，已有 znode ACL 仍生效。

认证模式创建后不可切换，避免滚动期间出现一部分成员允许匿名访问。账号变更有两种方式：使用新名称的不可变 Secret 并修改 `usersSecretName`，或删除后用同名重建；两种方式都会触发滚动更新。如需不断服务地轮换凭据，先让新旧两个账号并存，迁移客户端和必要的 ACL 后再移除旧账号。账号 Secret 缺失或不符合要求时，Operator 会在状态中报错，暂停工作负载变更，并继续按需收紧 PDB。已运行的 Pod 继续使用已有的 JAAS 文件。Operator 生成的历史 JAAS Secret 随 CR 删除；如需提前清理，先确认不再有 Pod 或 StatefulSet 模板引用。`DIGEST-MD5` 不加密业务流量，建议与 `clientTLS` 一起启用。为此服务端会关闭 ZooKeeper 的 FIPS 兼容模式，不能用于要求保留该模式的环境；关闭后默认 TLS 协议变为 TLSv1.3（仍接受 TLS 1.2 客户端），Java 客户端关闭该模式后还会按证书 SAN 校验连接的主机名。详见 [JAAS 示例](config/samples/README.md#客户端-jaas-认证)。

跨字段和不可变校验放在 validating webhook，不依赖 CRD CEL。webhook 用自签证书，`failurePolicy: Fail`：证书、Service 或 Operator 不可用时，仅受管命名空间内匹配的 CR 创建和更新会被拒绝。其他命名空间的 CR 不由本实例校验或调谐。

webhook 拒绝的情况：

- `metadata.name` 不是 DNS-1035 label，或超过 54 字符。
- 启用的 AdminServer 或 metrics 端口与 2181/2888/3888 冲突；设置 `clientTLS` 时也不能占用 2282。两者都启用时端口不能相同。
- 创建后增加或移除 `clientTLS` 或 `clientAuth`，或在 TLS 模式关闭 AdminServer。
- `config.extra` 使用保留键、`server.*`、`group.*`、`weight.*`，或语法不合法。
- 4lw 命令不是小写。
- JVM 参数含空白，或覆盖 skipACL/superDigest。
- `observability.metrics.serviceMonitor` 或 `prometheusRule` 为 true。
- `paused` 和 `stopped` 同时为 true。
- `stopped: true` 但数据卷或事务日志卷是 ephemeral。
- AdminServer Service 不是 ClusterIP。
- 缩小 PVC、修改临时卷大小、StorageClass、访问模式、卷模式、存储类型，或增删事务日志卷。

metadata-only 更新（finalizer、审批注解）不会重新校验旧 spec，但 webhook 本身仍然要可达。

### 运维开关

| 字段/注解 | 作用 |
|---|---|
| `operation.paused` | 暂停子资源调谐和健康观测；只更新 `Progressing=True/ReconciliationPaused`，其他状态保留上次观测值 |
| `operation.stopped` | 记录成员和配置版本后缩到 0，保留 PVC |
| `upgrade.strategy: Manual` | 冻结升级计划，等审批 |
| `zookeeper.operator.io/approve-upgrade` | 批准指定 planHash |
| `zookeeper.operator.io/allow-downtime-restart` | 允许无 quorum 余量时重启单个 Pod |

`paused` 和 `stopped` 不能同时开。`stopped` 要求持久卷。

## 架构

调谐循环是一个小状态机：观察当前对象和 ZooKeeper 状态，构建期望资源，决定下一步动作，执行，然后写 status。

```mermaid
flowchart LR
  CR[ZookeeperCluster] --> OBS[Observe<br/>STS / Pods / AdminServer / config]
  OBS --> BUILD[Build<br/>desired resources]
  BUILD --> PLAN[Plan<br/>one safe action]
  PLAN --> APPLY[Apply<br/>server-side apply]
  APPLY --> ACT[Act<br/>reconfig / scale / restart]
  ACT --> STATUS[Status<br/>conditions / members / operation]
  STATUS --> CR
```

成员变更、滚动和缩容都从这里走，一次调谐最多执行一个有副作用的成员动作。资源 apply 可以批量，因为它是幂等的。

## 支持的边界

这一节按领域列出代码里明确不做、或者有前提的地方。

### 成员和 quorum

- 副本数 1–255。允许偶数，但不会给警告。4 个节点和 3 个节点一样只能挂 1 个；多出来的节点不提高容错，只增加资源开销。
- 成员变更一次只加减一个成员。3→5 是两次 reconfig，不是一次。
- 已提交成员表和 StatefulSet/Pod 身份对不上时，Operator 只等待，不会自动改写成员表。读不到可信的 `/zookeeper/config` 时也一样。
- 只支持 participant。代码能解析 observer，但期望成员校验要求 participant；已有 observer 的配置会被判为不匹配并等待。
- 成员地址由 pod 序号和 headless Service 推导，不支持自定义 host、端口或跨集群成员。
- 明文客户端、TLS 客户端、quorum 和选举端口分别固定为 2181/2282/2888/3888。
- 没有自动修复“所有 Pod 都滚到坏 revision”的情况。
- 没有备份/恢复编排。PVC 保留不等于备份。
- 不管理 znode 业务数据，也没有 `ZookeeperZnode` CRD。

### 升级

- 单节点和双节点没有在线滚动余量，默认等待，必须显式加 `allow-downtime-restart=true`。
- RollingUpdate 不是零停机。重启一个 Pod 会影响连到它的客户端会话；目标是保住 quorum 和数据，不保每个会话。
- Manual 审批绑定 CR UID、generation、revision 和 config hash。改任何 spec 都会让旧 hash 失效。
- 如果目标 revision 还没有在已提交且正在服务的投票 Pod 上运行，Operator 不会用它强制重建旧 Pod。
- 运行中的 revision 引用不可变静态 ConfigMap。如果需要继续运行或重建 Pod，而它丢失且无法用当前配置重建，Operator 会拒绝重建，先恢复 ConfigMap。
- 镜像用 `image.repository` 和 `image.tag` 指定，不支持 `@digest`。Webhook 不校验 tag 是否受支持，拉取失败会在 Pod 层暴露。
- `allow-downtime-restart` 只绕过 Operator 自己的 Pod 驱逐保护，不修改 PDB，也不放宽节点 drain 的保护。
- 没有单独的暂停滚动开关。要停只能把 spec 改回旧值，或者用 `operation.paused` 冻结调谐。

### 配置

- `config.extra` 不能覆盖这些键：`dataDir`、`dataLogDir`、`clientPort`、`dynamicConfigFile`、`standaloneEnabled`、`reconfigEnabled`、`admin.*`、`metricsProvider.*`、`4lw.commands.whitelist`、`tickTime`、`initLimit`、`syncLimit`、`maxClientCnxns`、`globalOutstandingLimit`、`snapCount`、`preAllocSize`、`autopurge.*`、`quorumListenOnAllIPs`、`serverCnxnFactory`、`secureClientPort`、`portUnification`、`sslQuorum`、`sslQuorumReloadCertFiles`、`skipACL`、`digestAuthenticationProvider.superDigest`，以及 `server.*`、`group.*`、`weight.*`、`ssl.*`。
- `autopurge.purgeInterval` 必须是整小时，`0` 表示关闭；`6h30m` 会被拒绝。
- AdminServer 和 metrics 不得占用已启用的客户端端口或 quorum/选举端口，也不能使用相同端口。禁用的端口不加入 headless Service 或 Pod 声明。明文模式关闭 AdminServer 时，4lw 白名单必须包含 `ruok` 和 `srvr`。
- 4lw 只接受小写命令名，最多 32 个，每个最多 32 字符。
- 数值字段有最小值：`tickTime`、`initLimit`、`syncLimit`、`globalOutstandingLimit`、`snapCount`、`preAllocSize`、`snapRetainCount` 都 ≥1；`maxClientCnxns` 可以为 0；端口范围 1–65535。
- `config.extra` 的 key 不能含空白或控制字符、`=`、`:`、`#`、`!`、反斜杠（ZooKeeper 会先去掉键名首尾的这类字符再解析，因此 `superUser` 加一个尾部控制字符也视为保留键）；value 不能含换行或反斜杠。
- `jvm.extraOptions` 最多 64 个，每个最多 1024 字符；元素里不能有空白；不能覆盖 skipACL/superDigest、监听和 TLS 属性、SASL 强制认证配置或 `java.security.auth.login.config`。
- `scheduling.terminationGracePeriodSeconds` 默认 60，最小 1，且必须大于 `preStopDelaySeconds`（默认 5）。
- `logging.format: json` 是简单 pattern，不是带转义的 JSON encoder。消息里有引号或换行时，输出可能不是合法 JSON。
- 支持客户端 TLS 服务端证书验证和可选 JAAS/SASL `DIGEST-MD5`；不支持 quorum TLS、mTLS、Kerberos 或 Operator 托管的 znode ACL。客户端与 AdminServer 监听、quorum TLS 开关和 `ssl.*`、`authProvider.*`、`sasl.*`、`superUser[.*]`、`fips-mode` 及 SASL 强制认证配置由 Operator 保留。

### 存储

- 卷布局创建后不可变：StorageClass、访问模式、卷模式、ephemeral，以及 transactionLog 是否存在。改这些会被 webhook 拒绝。
- PVC 容量只增不减。临时卷大小固定。
- volumeMode 只支持 Filesystem，不支持 Block。
- accessModes 不做存储类兼容性校验。写了存储类不支持的组合，PVC 会一直 Pending。
- 缩容永远保留 PVC，即使 `reclaimPolicy: Delete`。Delete 只在删除 CR 时生效。
- 删除 CR 时只删除带当前 CR UID 标签、且归属可验证的 PVC。没有标签的旧卷会保留并发 Warning Event。
- `reclaimPolicy: Delete` 删的是 PVC。PV 是否删除取决于 StorageClass 的 reclaimPolicy。
- 已有 PVC 会阻塞首次创建或扩容，除非按恢复流程显式确认归属。
- ephemeral 不能用于 `operation.stopped`，Pod 重启即丢数据。
- 没有自动清理缩容后的 PVC。

### 网络和外部访问

- 不创建 NetworkPolicy、Ingress、ServiceMonitor、PrometheusRule。
- AdminServer Service 只能是 ClusterIP，不能通过 CR 暴露到集群外。
- client Service 支持 LoadBalancer/NodePort，但不管理云负载均衡器的健康检查、空闲超时或会话保持。ZooKeeper 是长连接，LB 空闲超时太短会导致会话断开。
- `ZOOKEEPER_HOSTS` 为集群内 headless FQDN。集群外可使用 `ZOOKEEPER_EXTERNAL` 中的 LoadBalancer 地址；NodePort 需自行配置连接串。外部发现表示地址已分配，不代表负载均衡器健康或证书覆盖了该地址。
- 不支持 observer 角色管理，也没有 observer 流量。

### 可观测性

- 没有 ServiceMonitor、PrometheusRule、Grafana dashboard 或告警规则。打开那两个字段会被 webhook 拒绝。
- 没有自定义的 `zookeeper_operator_*` 指标；只有 controller-runtime 默认指标和 ZooKeeper 自己的 metrics provider。
- admin/metrics Service 总会创建，保留稳定的 Service 名称；禁用对应功能后，新 Pod 不再声明或监听对应目标端口。
- 成员运行时信息依赖 AdminServer 或 4lw。网络分区或 AdminServer/4lw 探测失败时可能显示 Unknown，不能把它当成客户端可用性的唯一证据。
- `Degraded` 只在曾经 Available 或已经处于 QuorumLost 时置 True。新集群从未形成 quorum 时，主要看 `Available=False`。

### 平台和部署

- 默认 manager 只 watch `default` 命名空间（`--watch-namespace=default`），RoleBinding 也只绑定 `default`。使用 config/default 时，修改 config/rbac/service_account.yaml 中工作负载 RoleBinding 的 namespace，Kustomize 会同步设置 manager 参数引用的 WATCH_NAMESPACE 环境变量和 Webhook namespaceSelector。Helm 部署统一设置 watchNamespace。
- 集群 DNS 域通过 `--cluster-domain` 配置，默认 `cluster.local`。自定义域要改 Deployment 参数，否则成员 FQDN 和 discovery 会错。
- Deployment 默认 1 副本。Helm 安装时追加 `--set highAvailability=true,replicaCount=2` 启用 manager 跨节点硬反亲和和 minAvailable 为 1 的 PDB。至少准备两个可调度节点。多个副本同时提供 Webhook，只有选举出的 leader 调谐集群。
- 设计目标 Kubernetes 1.28+，实际完整回归只在 1.37.1 做过。CRD 不使用 CEL，但旧版本没有逐个验证。
- Operator 镜像只构建 Linux 版本。没有 multi-arch 发布清单、SBOM、cosign 或 OLM bundle。
- Operator 只支持干净安装，不接管旧开发版 Operator/CRD 管理的集群，也不提供从 Pravega Operator 迁移的工具。ZooKeeper 自身的滚动更新仍受支持。
- 不支持 sidecar、额外 volume、额外 volumeMount、自定义 initContainer。Pod 模板由 Operator 生成。
- 不支持 HPA。scale 子资源能用，但 HPA 和成员变更并发时很容易把 quorum 弄丢。
- 集群名必须是 DNS-1035 label 且不超过 54 字符，为生成的 Service 名预留后缀空间。
- webhook `failurePolicy: Fail`。Operator 或证书不可用时，CR 创建和更新会被拒绝，删除也可能卡在 finalizer 更新。需要先恢复 webhook。
- 不支持自动恢复被删除的 superuser Secret。Secret 缺失或内容变化时，Operator 会报错并停在当前副本，需要人工恢复原 Secret。
- 不支持接管同名但无 ownerReference 的 StatefulSet、ConfigMap、Service 或 PVC。会报冲突或保留。

### 恢复

- 恢复记录要人工写 `status.recoveryReplicas` 和 `status.recoveryVersion`。没有 CLI，也没有自动探测。`recoveryReplicas` 必须在 0–255。
- 记录的所有 data/datalog PVC 都必须存在、带新 CR 的 UID 标签、且不在删除中。缺一个就硬阻塞，不会用空卷补。同标签下存在无法归属的旧 PVC 也会阻塞。
- 无法确认原成员集合时，Operator 不会按新目标猜启动范围，保持停机。
- 如果确认数据可以丢，先清 `status.recoveryReplicas`/`status.recoveryVersion`，删掉旧 PVC，再按新集群创建。
- `reclaimPolicy: Delete` 的卷不适用恢复流程。

## 快速开始

### Helm 安装

Chart 位于 [`charts/zookeeper-operator`](charts/zookeeper-operator)。使用 Helm CLI 3.19 和 Kubernetes 1.34+。先准备 Operator 镜像；安装者需要创建 CRD、准入配置和 RBAC 的权限。Chart 默认监控已有的 `default` 命名空间，Operator 本身必须装在另一个命名空间。

```bash
helm upgrade --install zookeeper-operator ./charts/zookeeper-operator \
  --namespace zookeeper-operator-system --create-namespace --atomic --timeout 5m \
  --set image.repository=YOUR_REGISTRY/zookeeper-operator --set-string image.tag=YOUR_TAG

kubectl create --dry-run=server -f config/samples/zk_v1alpha1_zookeepercluster.yaml
```

私有仓库凭据应提前创建在 Operator 命名空间，并传入 `--set 'imagePullSecrets[0].name=registry-credentials'`；安装 Job、续签 Job 与 Operator 共用该配置。集群只安装一个 release。不要把 `ZookeeperCluster` 作为同一 Chart 的安装资源；在 Operator 就绪且准入探测通过后，再单独创建实例。

### 本地开发前置条件（Kustomize）

- Go 1.27.4 或更新版本；`make` 和 CI 使用 `go.mod` 指定的版本
- Docker
- Kubernetes 1.28+
- `kubectl`

### 构建和部署

```bash
# 1. 生成 CRD、deepcopy、RBAC、webhook 配置
make generate manifests

# 2. 构建镜像
make docker-build IMG=zookeeper-operator:dev

# 3. 把镜像放进集群（kind）
kind load docker-image zookeeper-operator:dev
# k3s/containerd：
# docker save zookeeper-operator:dev -o /tmp/op.tar
# 在每个可能运行 Operator 的节点导入；若有多个 containerd，先核对 kubelet 的 CRI socket：
# ctr --address <CRI-containerd-socket> -n k8s.io images import /tmp/op.tar

# 4. 部署并等待 Operator/webhook 就绪；已有证书不会因部署而轮换
make deploy

# 5. 检查存储并创建 3 节点集群。示例指定 local-path；
#    kind 常见默认类名为 standard，缺少 local-path 时先修改示例的 storageClassName。
kubectl get storageclass
kubectl apply --dry-run=server -f config/samples/zk_v1alpha1_zookeepercluster.yaml
kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml

# 6. 看状态
kubectl get zk -w
kubectl describe zk zk
```

期望输出：

```
NAME   READY   REPLICAS   LEADER   VERSION   AGE
zk     3       3          zk-2     3.9.7     5m
```

### 常用操作

```bash
# 扩容 3 → 5
kubectl patch zk zk --type merge -p '{"spec":{"replicas":5}}'

# 缩容 5 → 3，PVC 保留
kubectl patch zk zk --type merge -p '{"spec":{"replicas":3}}'

# 改配置，触发 leader-last 滚动
kubectl patch zk zk --type merge -p '{"spec":{"config":{"syncLimit":4}}}'

# 停止，缩到 0，保留 PVC
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"stopped":true}}}'

# 恢复
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"stopped":false}}}'

# 暂停调谐，不改现有资源
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"paused":true}}}'
```

`kubectl scale zk zk --replicas=5` 也可以，走 scale 子资源。

### 手动审批升级

```bash
kubectl patch zk zk --type merge -p '{"spec":{"upgrade":{"strategy":"Manual"}}}'

# 触发配置变更，这时不会滚动
kubectl patch zk zk --type merge -p '{"spec":{"config":{"syncLimit":4}}}'

# 查看阶段和 hash
kubectl get zk zk -o jsonpath='{.status.operation.phase} {.status.operation.planHash}{"\n"}'

# 批准。再次改 spec 会生成新 hash
kubectl annotate zk zk zookeeper.operator.io/approve-upgrade=<planHash> --overwrite
```

### 单节点和双节点

单节点或两节点没有 quorum 余量，自动滚动会一直等。确认可以接受短暂停机后再加注解：

```bash
kubectl annotate zk zk zookeeper.operator.io/allow-downtime-restart=true --overwrite
```

Operator 只对选定的 Pod 用带 UID 的 Delete，不修改 PDB。升级完成后可以移除注解。Manual 策略仍然需要 `approve-upgrade`。

## 示例

`config/samples/` 里每个文件对应一个场景。完整操作步骤和预期结果见[示例指南](config/samples/README.md)。按文件单独应用；不要直接 `kubectl apply -f config/samples/`，部分示例需要先准备 Secret 或可用的 StorageClass。

| 文件 | 场景 |
|---|---|
| `zk_v1alpha1_zookeepercluster.yaml` | 3 节点最小集群 |
| `zk_production.yaml` | 5 节点、独立事务日志卷、PDB |
| `zk_production_small.yaml` | 资源受限环境的生产倾向配置 |
| `zk_single_node_dev.yaml` | 单节点、ephemeral |
| `zk_manual_upgrade.yaml` | 手动审批升级 |
| `zk_paused.yaml` | 暂停调谐 |
| `zk_stopped.yaml` | 计划停机 |
| `zk_admin_disabled.yaml` | 关闭 AdminServer，走 4lw |
| `zk_observability.yaml` | 自定义端口、JSON 日志、抓取注解 |
| `zk_discovery_metrics_disabled.yaml` | 关闭 discovery 和内置 metrics |
| `zk_service_loadbalancer.yaml` | 客户端 LoadBalancer 和外部发现 |
| `zk_service_nodeport.yaml` | 客户端固定 NodePort |
| `zk_client_tls.yaml` | 客户端 TLS 和证书续期 |
| `zk_client_auth.yaml` | 客户端 JAAS 用户名、密码认证 |
| `zk_private_registry.yaml` | 私有仓库拉取镜像 |
| `zk_zone_scheduling.yaml` | 多可用区调度 |
| `zk_config_tuning.yaml` | ZooKeeper 参数调优 |
| `zk_storage_delete.yaml` | 删除 CR 时清理 PVC |

## 准入 webhook

Helm 安装默认创建 **36,500 天**的自签 CA 和 **3,650 天**的服务端证书，不依赖 cert-manager。CronJob 默认每天检查，服务端证书剩余不超过 90 天时在原 CA 下续签；Operator 热加载，不需要重启。CA 私钥单独保存在签发 Secret 中，不挂载到 Operator。`failurePolicy: Fail`：如果证书或 Webhook 服务不可用，CR 写入会被拒绝。

可用 `webhook.certificates.caValidityDays`、`webhook.certificates.servingValidityDays`、`webhook.renewal.renewBeforeDays` 和 `webhook.renewal.schedule` 调整策略。前两个参数只影响**以后签发**的证书；修改 Helm values 不会换根，也不会缩短或延长正在使用的证书。续签窗口从新任务的下一次检查起生效。详见[策略示例及生效规则](docs/design/0004-webhook-certificates.md#修改证书策略不会重写已签发的证书)。

升级使用 `--atomic`，回滚使用 `helm rollback <release> <revision> --wait`。禁止 `--force`、`--take-ownership`、`--no-hooks`，不要用 `helm template | kubectl apply` 替代安装。卸载时删除 Webhook 配置但保留 CRD 和证书 Secret；确认不再使用才手动清理 Secret。不要直接删 CRD，否则会同时删除 `ZookeeperCluster` 实例。

开发用 `make deploy` 复用同一证书工具，但没有 CronJob；可用 `make webhook-certs` 手动续签，用 `make webhook-ca` 补上空的 `caBundle`。不要在同一集群混用 Helm 和 `make deploy`。

到期告警、备份恢复和双 CA 切换见 [Webhook 证书运维手册](docs/design/0004-webhook-certificates.md#运维手册)。

## 数据保留与恢复

`storage.*.reclaimPolicy` 默认 `Retain`。删除 CR 后 PVC 保留。重建同名 CR 时，Operator 会阻塞并报告 `existing PVC ... requires explicit recovery`，不会自动接管或启动。

确认卷归属后按下面步骤恢复：

```bash
NS=<namespace>

# 1. 确认 PVC 还在，并读取卷里已提交的动态配置版本
kubectl -n "$NS" get pvc
cat <<'EOF' | kubectl -n "$NS" apply -f -
apiVersion: v1
kind: Pod
metadata:
  name: pvc-inspect
spec:
  restartPolicy: Never
  containers:
    - name: inspect
      image: zookeeper:3.9.7
      command: ["sleep", "600"]
      volumeMounts:
        - name: data
          mountPath: /inspect
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: data-zk-0
EOF
kubectl -n "$NS" exec pvc-inspect -- sh -c 'ls -1 /inspect/conf/zoo.cfg.dynamic.* | sort -t. -k3 -V | tail -1'
kubectl -n "$NS" exec pvc-inspect -- sh -c 'cat /inspect/conf/zoo.cfg.dynamic.<version>'
kubectl -n "$NS" delete pod pvc-inspect

# 2. 重建同名 CR，副本数和存储布局要和保留的卷一致
kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml
# 状态里应出现 existing PVC ... requires explicit recovery

# 3. 写入恢复记录：原成员数量和已提交配置版本（十六进制，不带 0x）
kubectl patch zk zk --subresource=status --type=merge \
  -p '{"status":{"recoveryReplicas":3,"recoveryVersion":"10000016b"}}'

# 4. 把 PVC 的归属标签更新为新 CR 的 UID（data-* 和 datalog-* 都要）
CRUID=$(kubectl -n "$NS" get zk zk -o jsonpath='{.metadata.uid}')
kubectl -n "$NS" label pvc -l app.kubernetes.io/instance=zk \
  zookeeper.operator.io/cluster-uid="$CRUID" --overwrite

# 5. 观察恢复进度
kubectl -n "$NS" get zk zk -o jsonpath='{.status.operation.phase} {.status.operation.message}{"\n"}'
```

恢复时 Operator 先按 `recoveryReplicas` 启动原投票成员，确认原配置可读、quorum 形成后，再调谐新的副本目标。

如果原集群启用了 `clientTLS`，重建 CR 时必须保留相同的 `clientTLS` 并准备好原证书 Secret；不要给来自明文集群的数据卷启用 `clientTLS`，也不要给 TLS 数据卷去掉它。ZooKeeper 3.8+ 要求静态 `clientPortAddress` 与数据卷里动态配置的客户端地址一致，否则成员无法启动；Operator 也会因成员表不匹配而一直等待。

`recoveryReplicas` 非零时，记录的每个 data/datalog PVC 都必须存在，并且带新 CR 的 UID 标签。任一缺失或归属不符都会硬阻塞，不会用空卷重建。恢复期间 init 容器如果发现数据卷没有可用的动态配置，也会拒绝用 seed 重新 bootstrap。

如果确认数据可以丢，先清掉 `status.recoveryReplicas` 和 `status.recoveryVersion`，删除旧 PVC，再按新集群重建。不要靠补一个空卷来“恢复”。无法确认原成员集合或配置版本时，保持停机，人工核对卷内容。

## 状态和 conditions

`kubectl get zk` 的列：

```
NAME   READY   REPLICAS   LEADER   VERSION   AGE
zk     3       3          zk-2     3.9.7     5m
```

更详细的状态：

```bash
kubectl get zk zk -o yaml
kubectl get zk zk -o jsonpath='{range .status.conditions[*]}{.type}={.status} {.reason}: {.message}{"\n"}{end}'
kubectl get zk zk -o jsonpath='{.status.members}'
```

`status.operation.phase` 的取值：None、Planning、Reconfiguring、Scaling、Rolling、WaitingForApproval、Completed、Failed。失败时 `Degraded=True`，消息里会有具体原因。

## API 摘要

```yaml
apiVersion: zookeeper.operator.io/v1alpha1
kind: ZookeeperCluster
metadata:
  name: zk
spec:
  replicas: 3
  image:
    repository: zookeeper
    tag: "3.9.7"
    pullPolicy: IfNotPresent
  config:
    tickTime: 2000
    initLimit: 10
    syncLimit: 5
    maxClientCnxns: 60
    globalOutstandingLimit: 1000
    snapCount: 100000
    preAllocSize: 65536
    autopurge:
      snapRetainCount: 3
      purgeInterval: 6h
    adminServer:
      enabled: true
      port: 8080
    metrics:
      enabled: true
      port: 7000
    fourLetterWordWhitelist: ["ruok", "srvr", "mntr"]
    extra: {}
  storage:
    data:
      size: 20Gi
      storageClassName: fast
      reclaimPolicy: Retain
    transactionLog:
      size: 10Gi
  resources:
    requests: { cpu: 500m, memory: 1Gi }
    limits: { cpu: "2", memory: 2Gi }
  jvm:
    heapSize: 1Gi
  scheduling:
    topologySpreadConstraints: []
  podMetadata:
    labels: {}
    annotations: {}
  observability:
    logging:
      level: INFO
      format: plain
    metrics:
      serviceMonitor: false
      prometheusRule: false
  disruptionBudget:
    minAvailable: 2
  upgrade:
    strategy: RollingUpdate
  operation:
    paused: false
    stopped: false
  discovery:
    enabled: true
  services:
    client:
      type: ClusterIP
      annotations: {}
    admin:
      type: ClusterIP
```

完整字段和默认值见 [`api/v1alpha1/zookeepercluster_types.go`](api/v1alpha1/zookeepercluster_types.go) 和生成的 CRD。

## 和参考实现的关系

| | pravega | Stackable | 本项目 |
|---|---|---|---|
| 成员变更 | 容器脚本 + Kotlin | 静态成员 | Go 原生 reconfig，CAS，一次 ±1 |
| 升级顺序 | StatefulSet 默认 | StatefulSet 默认 | follower 先、leader 后、逐个 |
| 资源管理 | 手写同步 | SSA | SSA + 归属校验 |
| 平台依赖 | 无 | Stackable 组件 | 无 |

设计取舍写在 [`docs/design/0001-redesign.md`](docs/design/0001-redesign.md)。

## 测试

```bash
make test
go vet ./...
go test -race ./...
```

`make test-e2e` 在 Linux 上需要 Docker、kind、kubectl、OpenSSL 和 curl。脚本用独立 kubeconfig 部署到临时三节点 kind 集群，再运行 [`test/e2e/`](test/e2e/) 下的 Ginkgo/Gomega 套件。CI 默认运行完整套件；`make test` 不启动 kind。

```bash
make test-e2e                         # 全部示例（含认证镜像仓库）
E2E_LABEL_FILTER='graceful || shrink-recovery' make test-e2e  # 会话、Watch、驱逐和缩容中断恢复
E2E_LABEL_FILTER=smoke make test-e2e   # 安装、私有仓库、LB 发现、TLS/JAAS、扩缩容
E2E_LABEL_FILTER='client-auth || zk_v1alpha1_zookeepercluster' make test-e2e  # 对比 JAAS 与免认证，并验证 Operator 扩缩容和账号轮换
E2E_LABEL_FILTER=zk_stopped make test-e2e  # 只跑停机恢复示例
ZK_TAG=3.8.4 make test-e2e             # 默认 ZooKeeper 3.9.7；只覆盖示例的镜像 tag
```

套件直接读取 [`config/samples/`](config/samples/) 的 YAML，每份示例都有一个场景。共享 kind 集群，但场景串行运行；每个场景结束后清理自己的 CR 和测试 PVC。状态断言之外，NodePort、TLS、扩缩容、滚动更新和停机恢复还会从独立客户端 Pod 验证实际行为。LoadBalancer 场景模拟云控制器写入 Service status，不验证真实云负载均衡流量。

指定 `KUBEBUILDER_ASSETS` 可以用本地 API Server 跑 envtest，检查静态 ConfigMap 的 SSA 和 NotReady Pod 的 Eviction 判定：

```bash
KUBEBUILDER_ASSETS=/path/to/envtest/bin go test -count=1 ./internal/controller -run '^TestAPIServer$'
```

当前覆盖：

- zoo.cfg 生成、保留键拒绝、purgeInterval 校验。
- dynamic seed 排序、config hash。
- StatefulSet 关键字段：Parallel、OnDelete、探针、init 脚本、PVC。
- PDB 按已验证的投票余量计算；无法验证 quorum 时阻止 NotReady Pod 驱逐。
- `/zookeeper/config` 解析、superuser digest、JAAS/SASL 握手、reconfig server line。
- planner 的 bootstrap、成员变更、停止恢复和成员表不匹配。
- status 的 Available、Degraded、ConfigurationReady、operation。
- rollout victim 选择：follower 优先、leader 最后、排除非投票者、单节点保护。
- PVC 保留策略。
- finalizer 和 typed client 都保留显式 `false`/`0`；CRD 拒绝 `terminationGracePeriodSeconds: 0`。
- webhook 的端口冲突、保留键、4lw、JVM、PDB 下限、停止持久化要求、AdminServer ClusterIP 和存储不可变性。

## 路线图

这些还没做：

- quorum TLS、mTLS、CA 轮换和自动签发。
- Operator 托管的 znode 级 ACL。
- `ZookeeperZnode` CRD：chroot 自助服务、每租户 discovery。
- ServiceMonitor、PrometheusRule、Grafana dashboard。
- 从 pravega CR 的迁移工具。
- multi-arch、SBOM、cosign、OLM bundle。

## License

Apache-2.0。