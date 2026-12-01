# ZooKeeper Operator 重设计

> 状态：Draft / 待评审  
> 版本：v0.1  
> 日期：2026-12-01  
> 目标读者：operator 维护者、平台工程师、SRE

---

## 0. 一页纸摘要

我们要重新实现一个 Go 编写的 ZooKeeper Operator。它不追求“把现有两版的功能都抄一遍”，而是围绕 ZooKeeper 的**法定人数（quorum）不变量**重新设计控制循环：

- **成员变更走 ZooKeeper 3.5+ 的动态重配置（`reconfig`）**，由 operator 用 Go 原生客户端完成，不再依赖容器内脚本、Kotlin 工具或探针副作用。
- **升级是 leader-aware 的滚动状态机**：先 follower、后 leader，每一步都验证 quorum 与成员同步状态。
- **所有 Kubernetes 资源用 Server-Side Apply（SSA）管理**，不再有手写 `SyncXxx`、`owner-rv` 标签或 resourceVersion 比较。
- **spec 只读**：默认值来自 CRD schema 与 admission，控制器绝不把默认值写回 `spec`。
- **状态用标准 `metav1.Condition`**（`Available` / `Progressing` / `Degraded`），带 `observedGeneration`，长操作有独立的 `status.operation` 进度。
- **默认安全**：非 root、只读根文件系统、最小 4lw 白名单、不设置 `skipACL=yes`、PVC 默认 Retain、PDB 由 quorum 推导。
- **发现契约**：每个集群自动生成 `<name>-discovery` ConfigMap，内容稳定、可被应用消费，hash 写入状态。
- **可选的 `ZookeeperZnode` CRD**：把 chroot 的创建/回收、连接信息、ACL 交给平台自助管理。

一句话：**把 pravega 的“动态成员”思想留下，把 Stackable 的“声明式流水线”思想留下，其余实现全部重写。**

### 实现状态（2026-12-01）

**已落地并验证**

- `ZookeeperCluster` CRD（`zookeeper.operator.io/v1alpha1`）、SSA、标准 `metav1.Condition`、`status.operation`；
- 3 节点引导、在线 3→5 / 5→3、`stopped` / 恢复、`paused`、`Retain` 删除；
- Go 原生 `IncrementalReconfig`（CAS、一次 ±1）；
- follower 先 / leader 后的滚动升级；
- discovery ConfigMap、PDB 按 quorum、superuser digest、AdminServer JSON 解析 + 4lw 回退；
- 缩容后复用 PVC 重新加入时的动态配置重置。

**尚未落地（路线图）**

- TLS / ACL、`ZookeeperZnode` CRD、ServiceMonitor/PrometheusRule、Helm/OLM、PVC 在线扩容、多版本矩阵与迁移工具；
- API 示例中的 `sidecars`、`tls`、`auth`、`extraVolumes` 属于后续版本字段，当前 CRD 尚未包含。

实现细节与踩坑记录见 [`0002-implementation-notes.md`](0002-implementation-notes.md)。

---

## 1. 背景：为什么值得重做

ZooKeeper 的运维难点不在“起一个 StatefulSet”，而在下面几件事同时成立时仍然正确：

1. **多数派**：任何时刻存活投票成员数必须 ≥ ⌊N/2⌋+1。
2. **成员变更**：扩容/缩容不能靠“改副本数 + 重启”草率完成，静态配置的混合成员状态可能引发选举失败甚至脑裂风险。
3. **leader 切换**：滚动升级如果先杀 leader，会引入一次不必要的选举；如果并发杀多个成员，可能直接丢 quorum。
4. **数据目录**：事务日志与快照在同一个卷上会互相影响；缩容/删除时误删 PVC 等于删数据。
5. **可观测性**：ZooKeeper 自己不会告诉你“当前谁是 leader、哪些成员已同步、配置版本是多少”，operator 必须把这些变成 API 的一部分。

现有两个项目分别解决了其中一部分，但都留下了明显的结构性债务。

---

## 2. 参考实现拆解

### 2.1 pravega/zookeeper-operator（Go）

**值得保留的思想**

| 思想 | 说明 |
|---|---|
| 动态重配置 | 用 ZooKeeper 的 `reconfigEnabled` / `dynamicConfigFile` 做在线成员管理，而不是静态滚动重启。 |
| 新节点先以 observer 加入 | 新成员先不影响 quorum，追上数据后再提升为 participant（`docker/bin/zookeeperReady.sh`）。 |
| AdminServer 暴露 | 8080 端口提供 `srvr`/`mntr` 等运维信息。 |
| 外部客户端端点 | `status.internalClientEndpoint` / `externalClientEndpoint` 让使用方直接拿到连接串。 |
| 集群元数据 znode | 用 `/zookeeper-operator/<cluster>` 记录期望规模，供容器脚本协调（思想可借鉴，实现要换）。 |

**必须丢弃的实现**

| 问题 | 代码证据 | 后果 |
|---|---|---|
| 控制器把默认值写回 `spec`，然后 `Requeue` | `controllers/zookeepercluster_controller.go:85-102`；`api/v1beta1/zookeepercluster_types.go:174` | 每次调谐都改 CR，GitOps 永久漂移，`resourceVersion` 抖动，冲突重试。 |
| 用 `owner-rv` 标签 + resourceVersion 判断新旧 | `controllers/zookeepercluster_controller.go:131-171`、`:232`、`:244` | 把 Kubernetes 的内部版本号当业务状态，跨集群/恢复场景不可靠。 |
| 固定 30s 轮询 | `controllers/zookeepercluster_controller.go:118` | 与 watch 机制重复，放大 API Server 压力，事件延迟不可控。 |
| 手写 `SyncStatefulSet` / `SyncService` / `SyncConfigMap` | `pkg/zk/synchronizers.go` | 字段级同步不完整，容易丢字段；没有字段所有权概念。 |
| 在 reconcile 里同步连 ZooKeeper（5s 超时） | `controllers/zookeepercluster_controller.go:260` 起 | ZK 不可用时整个调谐被阻塞，错误语义混乱。 |
| **在 readiness 探针里执行 reconfig** | `docker/bin/zookeeperReady.sh:78-80` | 探针有副作用，kubelet 重试会重复执行成员变更；这是最危险的一处。 |
| `skipACL=yes` 硬编码、4lw 全开 | `pkg/zk/generators.go:258-262` | 任何能连到 2181 的人都能执行管理命令。 |
| 自定义 condition 结构，无 `observedGeneration` | `api/v1beta1/status.go` | 不符合 Kubernetes API 约定，`kubectl wait`/生态工具无法正确消费。 |
| 大量原始 Pod 字段透传（`containers`、`volumes`、`ports`…） | `api/v1beta1/zookeepercluster_types.go:482` 起 | API 面积巨大、非法组合多、升级兼容困难。 |
| 容器镜像内嵌 Kotlin `zu.jar` 与启动脚本 | `docker/zu/src/main/java/io/pravega/zookeeper/*` | 成员管理逻辑与 operator 版本耦合，无法独立测试。 |
| `triggerRollingRestart` 布尔字段 | `api/v1beta1/zookeepercluster_types.go` | 用“改 spec 再改回来”表达一次动作，非声明式。 |

**结论**：成员管理的“目标”是对的，但执行位置错了。新设计把 reconfig 从容器脚本/探针搬进 operator，用类型安全的 Go 客户端实现。

### 2.2 stackabletech/zookeeper-operator（Rust）

**值得保留的思想**

| 思想 | 代码证据/说明 |
|---|---|
| `dereference → validate → build → apply → update_status` 流水线 | `rust/operator-binary/src/zk_controller.rs:126-172` |
| build 是纯函数，不需要 Kubernetes client | `zk_controller/build.rs` |
| SSA + 孤儿资源清理 | `zk_controller/apply.rs:93-106` |
| apply 顺序：ServiceAccount → Service → ConfigMap → PDB → StatefulSet | `apply.rs:93-103` |
| discovery ConfigMap + `discovery_hash` | `discovery.rs`、`update_status.rs:53-88` |
| `ZookeeperZnode` CRD（chroot 自助服务） | `crd/mod.rs:305` 起 |
| `ClusterOperation`（paused/stopped） | `crd/mod.rs` |
| TLS / mTLS、日志聚合、优雅停机配置 | `crd/security.rs`、`build/graceful_shutdown.rs` |
| 类型安全的名称/标签/角色 | `ZookeeperPodRef`、`RoleGroupName` 等 |
| 条件从“已 apply 的资源”计算，而不是从内存猜测 | `update_status.rs:41-64` |

**不适合照搬的部分**

| 问题 | 说明 |
|---|---|
| 强依赖 Stackable 平台 | 需要 commons/secret/listener operator，无法作为一个独立 operator 使用。 |
| 静态成员 | 没有 `reconfig`；扩缩容只能改副本数/配置，依赖重启，成员变更语义不完整。 |
| 通用 role/role-group 抽象过重 | ZooKeeper 只有一个 server 角色，`roleGroups`/`myidOffset`/fragment 合并对多数用户是认知负担。 |
| PDB 固定只允许 1 个中断 | 对 N=5 过于保守；按 quorum 推导可以让 5 节点同时容忍 2 个中断。 |
| 允许 HPA 管理 replicas | ZooKeeper 的扩缩容不是无状态的，HPA 很容易破坏 quorum；不应作为默认能力。 |
| 自定义 `ClusterCondition` | 不是 `metav1.Condition`，生态兼容性弱。 |
| OSL-3.0 | 对希望广泛采用的项目，Apache-2.0 更合适。 |

**结论**：流水线、SSA、discovery、Znode、ClusterOperation 都值得吸收；平台耦合和通用角色抽象不要。

---

## 3. 设计原则

1. **API Server 是唯一事实来源。** 不在 spec 里写默认值，不在 znode/annotation 里藏控制器状态；需要跨调谐保留的进度写入 `status.operation`。
2. **期望状态由纯函数构建。** `build(spec, observed) → []client.Object`，不访问网络、不读时钟、不写状态，单元测试可以穷举。
3. **所有写入都是 SSA。** 字段管理器固定为 `zookeeper-operator`；禁止 `CreateOrUpdate`/读改写。
4. **安全不变量可执行。** quorum 公式写进 planner，任何会破坏不变量动作直接拒绝并给出 condition reason；PDB 默认值由公式推导。
5. **事件驱动，时间为辅。** 子资源用 watch；只有“操作进行中”才用有上限的 `RequeueAfter`。
6. **准入即失败（fail closed）。** 非法 spec 在 CRD CEL / validating webhook 被拒绝，不做静默纠正。
7. **可观测性是 API 的一部分。** 成员角色、leader、同步状态、配置版本、操作进度都进 status；关键转换发 Event。
8. **升级和成员变更是可恢复状态机。** operator 重启后从 `status.operation` 继续，不依赖内存。
9. **标准工具链。** controller-runtime + kubebuilder 布局 + envtest + kustomize/helm，不造框架。
10. **默认安全。** 非 root、只读根文件系统、最小 4lw、无 `skipACL`、PVC 默认保留、可选 NetworkPolicy。

---

## 4. API 设计

### 4.1 Group / Version / Kind

- Group：`zookeeper.operator.io`（推荐；不绑定任何公司/平台）
- Version：`v1alpha1`
- Kind：`ZookeeperCluster`（短名 `zk`）、`ZookeeperZnode`（短名 `znode`）
- Scope：Namespaced
- Subresources：`status`、`scale`（`spec.replicas` ↔ `status.replicas`）

> 备选：若希望成为 pravega 的 drop-in replacement，可继续用 `zookeeper.pravega.io/v1beta1`。本设计推荐**干净的新 API**，另提供迁移映射（见 §11）。

### 4.2 示例

```yaml
apiVersion: zookeeper.operator.io/v1alpha1
kind: ZookeeperCluster
metadata:
  name: zk
  namespace: data
spec:
  replicas: 3

  image:
    repository: zookeeper
    tag: "3.9.3"
    pullPolicy: IfNotPresent

  config:
    tickTime: 2000          # ms
    initLimit: 10           # ticks
    syncLimit: 5            # ticks
    maxClientCnxns: 60
    globalOutstandingLimit: 1000
    snapCount: 100000
    preAllocSize: 65536     # KiB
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
    extra: {}               # 长尾 zoo.cfg 键；保留键会被拒绝

  storage:
    data:
      size: 20Gi
      storageClassName: local-path
      accessModes: ["ReadWriteOnce"]
      volumeMode: Filesystem
      reclaimPolicy: Retain      # Retain | Delete（仅删除集群时生效）
    transactionLog:              # 可选；独立卷可显著降低写延迟
      size: 10Gi
      storageClassName: fast-ssd

  resources:
    requests: { cpu: 500m, memory: 1Gi }
    limits:   { cpu: "2",  memory: 2Gi }

  jvm:
    heapSize: 1200Mi             # 不填则取 memory limit 的 ~70%
    extraOptions: ["-XX:+ExitOnOutOfMemoryError"]

  scheduling:
    nodeSelector: {}
    tolerations: []
    topologySpreadConstraints:
      - maxSkew: 1
        topologyKey: topology.kubernetes.io/zone
        whenUnsatisfiable: DoNotSchedule
        labelSelector:
          matchLabels:
            app.kubernetes.io/name: zookeeper
    affinity: {}

  podMetadata:
    labels: {}
    annotations: {}

  # 以下字段属于路线图，当前 v1alpha1 CRD 尚未包含：
  # sidecars / extraVolumes / extraVolumeMounts / tls / auth
  tls:
    client:
      secretName: zk-client-tls      # PKCS12: keystore.p12 / truststore.p12 + password
    quorum:
      secretName: zk-quorum-tls

  auth:
    acl:
      enabled: false
      superUserSecretRef:
        name: zk-superuser

  observability:
    metrics:
      serviceMonitor: false   # 预留；observability milestone 实现
      prometheusRule: false
    logging:
      level: INFO
      format: plain                  # plain | json（镜像无 json encoder，M4 再评估）

  disruptionBudget:
    minAvailable: 2                  # 默认 = quorum(replicas)

  upgrade:
    strategy: RollingUpdate          # RollingUpdate | Manual

  operation:
    paused: false
    stopped: false

  discovery:
    enabled: true
```

### 4.3 字段设计说明

| 字段 | 设计理由 |
|---|---|
| `spec.image` | 用户可精确控制镜像与 digest。CRD 默认 `zookeeper:3.9.3`；webhook 校验 tag 的 major.minor 在支持矩阵内。 |
| `spec.config.*` | 只暴露常用、语义明确的键；`extra` 承接长尾。`dataDir`、`clientPort`、`server.*`、`dynamicConfigFile`、`standaloneEnabled`、`reconfigEnabled`、`admin.enableServer` 等保留键禁止用户覆盖（CEL/webhook 拒绝）。 |
| `storage.data` / `storage.transactionLog` | 对应 `dataDir` / `dataLogDir`。事务日志独立卷是 ZooKeeper 的推荐实践。 |
| `scheduling` | 显式字段优先于原始 `podTemplate`，保证 SSA 字段所有权与校验强度；覆盖 95% 场景。 |
| `sidecars` / `extraVolumes` / `extraVolumeMounts` | 受控逃生口；禁止与 operator 保留的容器名/卷名/端口冲突。 |
| `podMetadata` | 只合并用户标签/注解，operator 的 recommended labels 始终保留。 |
| `disruptionBudget.minAvailable` | 默认 `⌊N/2⌋+1`，保证驱逐时仍有 quorum。N=3 → 2，N=5 → 3，N=4 → 3。 |
| `upgrade.strategy: Manual` | 计划冻结在 `status.operation`，用户用注解 `zookeeper.operator.io/approve-upgrade: <hash>` 批准；适合变更窗口。 |
| `operation.paused` | 暂停调谐但保留现有资源；适合排障。`stopped: true` 把 STS 缩到 0 但保留 PVC。 |
| `discovery.enabled` | 自动维护连接信息 ConfigMap；关闭后用户自行拼连接串。 |

### 4.4 状态

```yaml
status:
  observedGeneration: 3
  conditions:
    - type: Available
      status: "True"
      reason: QuorumFormed
      message: "3/3 voting members ready, leader zk-0"
      lastTransitionTime: "2026-12-01T10:00:00Z"
      observedGeneration: 3
    - type: Progressing
      status: "False"
      reason: Stable
      ...
    - type: Degraded
      status: "False"
      reason: Healthy
      ...
  members:
    - id: 1
      podName: zk-0
      role: Leader
      ready: true
      synced: true
      version: "3.9.3"
    - id: 2
      podName: zk-1
      role: Follower
      ready: true
      synced: true
      version: "3.9.3"
  leader: zk-0
  quorum: 2
  replicas: 3
  readyReplicas: 3
  currentVersion: "3.9.3"
  targetVersion: ""
  endpoints:
    client: "zk-client.data.svc.cluster.local:2181"
    headless: "zk-headless.data.svc.cluster.local"
    admin: "zk-admin.data.svc.cluster.local:8080"
  discovery:
    configMapName: zk-discovery
    hash: "7f3c..."
  operation:
    type: None
    phase: Completed
    message: ""
```

**Conditions（标准 `metav1.Condition`）**

| Type | True | False |
|---|---|---|
| `Available` | leader 已选出，且 ready 的 voting member ≥ quorum | 否则 |
| `Progressing` | `generation != observedGeneration` 或 `status.operation` 处于进行中 | 稳定 |
| `Degraded` | 丢失 quorum，或存在持续不可用的成员，或最近一次操作失败 | 健康 |
| `ConfigurationReady` | 配置 ConfigMap 已 apply，且所有 Pod 的配置 hash 与期望一致 | 滚动尚未完成 |

**Printer columns**

```
NAME  READY  REPLICAS  LEADER  VERSION  AGE
zk    3/3    3         zk-0    3.9.3    5m
```

### 4.5 默认值与校验

- **静态默认值**放 CRD schema（`+kubebuilder:default`），不经过 webhook：`replicas=3`、镜像、存储大小、探测参数、4lw 白名单等。
- **依赖其他字段的默认值**（如 `disruptionBudget.minAvailable`）只在控制器内存中计算，不写回 spec。
- **CEL 校验**：
  - `replicas >= 1`
  - `storage.data.size` 必须是合法 quantity
  - `config.extra` 不允许保留键
  - `tls.client` 与 `tls.quorum` 只能引用同 namespace 的 Secret
  - `upgrade.strategy` 枚举
- **Webhook（仅当 CEL 表达不了时）**：
  - 偶数副本给出 warning（`replicas=4` 不会拒绝，但会提示 quorum 成本）。
  - 镜像 tag 的 ZooKeeper 版本与 operator 支持矩阵校验。
  - `storage` 字段创建后不可变（`size` 允许扩容时除外，M5 实现 PVC 在线扩容）。
- **不写回 spec**：这是硬性约束，代码评审必须拒绝任何 `client.Update(ctx, cr)` 修改 spec 的写法。

---

## 5. 控制器架构

### 5.1 分层

```
cmd/manager
  └─ internal/controller/cluster     协调器（唯一有副作用的层）
       ├─ internal/build             纯函数：期望资源
       ├─ internal/plan              纯函数：下一步动作
       ├─ internal/ensemble          ZooKeeper 客户端（接口 + 真实实现）
       ├─ internal/discovery         版本矩阵 / discovery 数据
       └─ internal/conditions        条件计算
api/v1alpha1                         类型 + CEL 标记 + 深拷贝
```

### 5.2 调谐流水线

```mermaid
flowchart LR
  A[Get CR] --> B{Deleting?}
  B -- yes --> C[Finalizer: 保留/清理 PVC<br/>删除 discovery]
  B -- no --> D[Ensure finalizer]
  D --> E{Paused?}
  E -- yes --> S[Update status only]
  E -- no --> F[Observe<br/>STS / Pods / ConfigMap / /zookeeper/config]
  F --> G[Build desired resources<br/>pure]
  G --> H[Plan next action<br/>pure]
  H --> I{Action}
  I -- Apply --> J[SSA apply + prune]
  I -- AddMember --> K[reconfig CAS add 1]
  I -- RemoveMember --> L[reconfig CAS remove 1]
  I -- Scale --> M[STS replicas ±1]
  I -- RestartPod --> N[delete one pod<br/>follower first, leader last]
  I -- Wait --> O[RequeueAfter bounded]
  J --> P[Status: conditions / members / operation]
  K --> P
  L --> P
  M --> P
  N --> P
  O --> P
  P --> A2[Done]
```

**关键点：每次调谐只执行一个有副作用的动作**（资源 apply 可批量，因为幂等）。这样：

- operator 重启后，只要重新观察即可继续；
- 每一步都能在 `status.operation` 里看到；
- 不会出现“一个 reconcile 里既扩成员又改 STS 又删 Pod”的不可解释状态。

### 5.3 纯函数边界

```go
// build: 不访问网络，不读时钟
func Build(spec v1alpha1.ZookeeperClusterSpec, obs Observed) ([]client.Object, error)

// plan: 只根据 spec + observed + ensemble view 决定下一步
func Plan(spec v1alpha1.ZookeeperClusterSpec, obs Observed, ensemble EnsembleView) Action
```

`Observed` 包含：STS、Pods、ConfigMap、PDB、Service、Secret 的当前对象，以及从 AdminServer 读到的 `EnsembleView`（当前配置版本、voting members、每个成员的模式/同步状态）。测试用 fake 实现。

### 5.4 Ensemble 接口

```go
type Client interface {
    // 读取当前动态配置（/zookeeper/config），返回成员列表与配置版本
    Config(ctx context.Context) (Config, error)
    // 读取某个成员/全部成员的运行时状态（AdminServer /commands/srvr、mntr）
    Members(ctx context.Context) ([]MemberStatus, error)
    // CAS 成员变更；version 来自 Config().Version，冲突时返回 ErrConflict
    AddMember(ctx context.Context, m Member, version int64) (int64, error)
    RemoveMember(ctx context.Context, id int, version int64) (int64, error)
    Close() error
}
```

真实实现：

- 用 `github.com/go-zookeeper/zk` 的 `IncrementalReconfig`（已验证 v1.0.4 提供该 API）连接集群，读取 `/zookeeper/config`，用 `Stat.Version` 做 CAS。
- 用 AdminServer HTTP（`/commands/srvr`、`/commands/mntr`、`/commands/voting_view`、`/commands/leader`）读取成员模式与 leader，不依赖 4lw。
- 连接候选地址按 Pod 顺序尝试；会话断开自动重连；reconfig 走 leader（ZK 自动转发）。

### 5.5 资源所有权（SSA）

| 资源 | 字段管理器 | 说明 |
|---|---|---|
| StatefulSet | `zookeeper-operator` | 完全拥有 spec；用户不能直接改 |
| Service（client/headless/admin/metrics） | `zookeeper-operator` | 用户只通过 `spec` 注入注解 |
| ConfigMap（config/discovery） | `zookeeper-operator` | 内容由 build 生成 |
| PDB | `zookeeper-operator` | 默认由 quorum 推导 |
| Secret（superuser，可选） | `zookeeper-operator` | 只创建一次，不覆盖用户已有 Secret |
| ServiceMonitor/PrometheusRule | `zookeeper-operator` | 检测 CRD 存在时才创建 |
| PVC | StatefulSet volumeClaimTemplates | operator **不**直接 SSA PVC；不自动删除 |

孤儿清理：按 `app.kubernetes.io/managed-by=zookeeper-operator` + ownerRef UID 列出，删除不在期望集合中的资源；**PVC 永远不参与自动清理**。

---

## 6. 关键机制

### 6.1 Quorum 安全不变量

定义：

```
quorum(n) = floor(n/2) + 1
minAvailable(n) = quorum(n)          # PDB
maxSafeConcurrentRestarts(n) = aliveVoting - quorum(n)
```

规则：

1. 任何成员移除前：`aliveVoting - 1 >= quorum(desiredConfig)`。
2. 任何 Pod 重启前：`aliveVoting - 1 >= quorum(currentConfig)`，且至少有一个 leader 或能在超时内选出 leader。
3. **成员变更一次只做 ±1**。3→5 不是一次 `reconfig` 加两个，而是 3→4、4→5；避免 quorum 阈值瞬间从 2 跳到 3 而余量不足。
4. 缩容时先 `reconfig remove`，再缩 STS；扩容时先 `reconfig add`，再扩 STS。
5. 集群不健康（无 leader、ready < quorum、配置版本不一致）时，**拒绝**开始升级/缩容；扩容可以排队等待。
6. PDB 默认 `minAvailable = quorum(N)`，而不是固定 1。N=5 时允许同时驱逐 2 个，仍然保持 3 个投票成员。

### 6.2 动态成员变更

**启动配置**

- `zoo.cfg` 由 operator 生成，包含：
  ```
  dataDir=/data
  dataLogDir=/datalog            # 若配置了独立事务日志卷
  clientPort=2181
  dynamicConfigFile=/data/zoo.cfg.dynamic
  reconfigEnabled=true
  standaloneEnabled=false
  admin.enableServer=true
  admin.serverPort=8080
  metricsProvider.className=org.apache.zookeeper.metrics.prometheus.PrometheusMetricsProvider
  metricsProvider.httpPort=7000
  4lw.commands.whitelist=ruok,srvr,mntr
  ```
- 每个 Pod 的 initContainer：
  1. 由 ordinal 计算 `myid = ordinal + 1`；
  2. 若 `/data/zoo.cfg.dynamic` 不存在，写入 seed（当前期望成员列表）；
  3. 若已存在，**不覆盖**（动态配置归 ZooKeeper 自己维护，PVC 持久化）。
- `zoo.cfg` 由 ConfigMap 提供；initContainer 复制到 **PVC 上的可写目录 `/data/conf`**。ZooKeeper 会在静态配置同目录写版本化动态配置并改写 `dynamicConfigFile=` 指针，因此这个目录必须在持久卷上；ConfigMap 只作为 seed。

**扩容（N → N+1）**

```mermaid
sequenceDiagram
  participant O as Operator
  participant Z as ZooKeeper (leader)
  participant K as Kubernetes
  O->>Z: GET /zookeeper/config (version=v)
  O->>Z: IncrementalReconfig(joining=[server.N+1=...], version=v)
  Z-->>O: new version v+1
  O->>K: STS replicas = N+1
  K-->>O: Pod N+1 created (initContainer seeds config)
  O->>Z: poll /zookeeper/config + srvr
  Z-->>O: member N+1 mode=follower, synced
  O->>K: status.operation = Completed
```

**缩容（N → N-1）**

```mermaid
sequenceDiagram
  participant O as Operator
  participant Z as ZooKeeper (leader)
  participant K as Kubernetes
  O->>Z: GET /zookeeper/config (version=v)
  O->>Z: IncrementalReconfig(leaving=[server.N], version=v)
  Z-->>O: new version v+1
  O->>K: STS replicas = N-1 (removes highest ordinal)
  O->>Z: poll config (server.N gone)
  O->>K: status.operation = Completed
```

**失败处理**

- `ErrConflict`（配置版本已变）：重新读取版本，重新计划，最多重试 N 次；超过则 `Degraded/ReconfigFailed`。
- 新成员长时间未同步（> `syncTimeout`，默认 10m）：停止操作，`Degraded/MemberSyncTimeout`，不继续下一步；不会自动回滚（回滚同样有风险）。
- operator 重启：`status.operation` 记录 `type/phase/target`，重新观察后从当前 phase 继续；幂等。
- 网络分区：reconfig 请求可能超时但已提交；重新读取 `/zookeeper/config` 判断实际结果，避免重复添加。

**为什么不用“静态配置 + 滚动重启”？** 混合成员配置下，不同节点对 quorum 的认知不同，选举可能分裂；ZooKeeper 官方从 3.5 起提供动态重配置正是为了解决这个问题。Rust 版没有做这件事，是它的能力缺口，不是我们应该模仿的简化。

### 6.3 升级

- StatefulSet 使用 `podManagementPolicy: Parallel`、`updateStrategy: OnDelete`；**operator 自己决定删哪个 Pod**，避免 STS 控制器一次性滚动。Parallel 是必要的：3 节点首次创建时，如果第一个 Pod 就因为凑不齐 quorum 而无法 Ready，`OrderedReady` 会永久阻塞后面的 Pod。
- 升级计划：
  1. 前置检查：所有成员 Ready、有 leader、`/zookeeper/config` 版本一致、没有进行中的成员变更。
  2. 计算待更新 Pod（image hash / config hash 与期望不一致）。
  3. 按角色排序：**所有 follower 先，leader 最后**；同一时刻只删一个。
  4. 删 Pod 后等待：新 Pod Ready + `srvr` 显示 `Mode: follower|leader` + 配置版本同步；再次检查 quorum。
  5. 更新 `status.operation.progress`（`2/3`），完成后写 `currentVersion`。
- `upgrade.strategy: Manual`：计划生成后停在 `WaitingForApproval`；用户给 CR 加注解 `zookeeper.operator.io/approve-upgrade: <plan-hash>` 才执行。
- **不自动回滚**：ZooKeeper 跨版本降级不受支持；失败时保持 `Degraded`，由人决定。operator 只保证“不再继续下一步”。
- 配置变更（ConfigMap hash 变化）复用同一套滚动逻辑，不区分“升级”和“改配置”。

### 6.4 配置、数据与生命周期

- **myid**：`ordinal + 1`，由 initContainer 写入 PVC；不依赖 hostname 解析。
- **数据目录**：`dataDir=/data`；可选 `dataLogDir=/datalog` 独立卷。事务日志与快照分离是性能最佳实践。
- **PVC 保留**：默认 `reclaimPolicy: Retain`；删除 CR 时 operator 只删 STS/Service/ConfigMap/PDB，PVC 保留。`Delete` 必须显式设置，且删除时先缩到 0、确认 Pod 消失，再删 PVC。
- **缩容**：默认保留被移除成员的 PVC（便于回滚/排障）；提供 `kubectl delete pvc` 人工清理，或在 `reclaimPolicy: Delete` 下由 operator 清理（M5）。
- **停止**：`operation.stopped: true` 把 STS 缩到 0，保留 PVC 和 discovery；恢复时按正常启动流程拉起。
- **删除**：finalizer 顺序：停止成员变更 → 保留/清理 PVC（按策略）→ 删除 discovery → 移除 finalizer。**删除过程中绝不调用 reconfig remove**（集群正在消失，移除成员没有意义且可能阻塞）。

### 6.5 状态与条件

- 条件计算是纯函数：输入 `spec.generation`、`status.observedGeneration`、STS/Pod 状态、`EnsembleView`、`status.operation`；输出 `[]metav1.Condition`。
- `LastTransitionTime` 只在 `Status` 变化时更新；`Reason` 用 CamelCase；`Message` 给人类看。
- 关键 Event：
  - `Normal LeaderElected` / `Warning LeaderChanged`
  - `Warning QuorumLost` / `Normal QuorumRestored`
  - `Normal ScaleUpStarted` / `Normal ScaleUpCompleted`
  - `Normal UpgradeStarted` / `Normal UpgradeCompleted`
  - `Warning ReconfigConflict` / `Warning MemberSyncTimeout`
  - `Warning PVCsRetained`
- 控制器日志用 `logr`，每条日志带 `cluster`, `namespace`, `generation`, `operation`。

### 6.6 发现契约与 Znode

**Discovery ConfigMap**（`<name>-discovery`）：

```yaml
data:
  ZOOKEEPER: "zk-client.data.svc.cluster.local:2181"
  ZOOKEEPER_HOSTS: "zk-0.zk-headless.data.svc:2181,zk-1...,zk-2..."
  ZOOKEEPER_PORT: "2181"
  ZOOKEEPER_TLS: "false"
  ZOOKEEPER_CHROOT: ""
  ZOOKEEPER_DISCOVERY_HASH: "7f3c..."
```

- 应用可以挂载/`envFrom` 这个 ConfigMap；hash 变化时重启消费者。
- 集群 status 里也写 `discovery.hash`，不强制消费者读 ConfigMap。

**`ZookeeperZnode`（M5）**：

```yaml
apiVersion: zookeeper.operator.io/v1alpha1
kind: ZookeeperZnode
metadata: { name: orders, namespace: app }
spec:
  clusterRef: { name: zk, namespace: data }
  # path 默认 /znode-<uid>，由 status 写回；管理员可显式指定
  acl:
    secretName: orders-zk-acl   # 可选；digest 用户
```

- 创建 chroot（持久节点），生成 `<name>-discovery` ConfigMap，`ZOOKEEPER` 带 `/chroot`。
- 删除时递归删除该 chroot；默认只删自己拥有的前缀（UID 路径防抢占）。
- ACL：M5 支持 digest ACL；没有 ACL 配置时继承集群默认（只读/管理员），不默认 `world:anyone`。

### 6.7 可观测性

- ZooKeeper 内置 Prometheus provider（7000）；operator 创建 metrics Service，可选 ServiceMonitor。
- 关键指标：`zk_avg_latency`、`zk_max_latency`、`zk_outstanding_requests`、`zk_znode_count`、`zk_ephemerals_count`、`zk_watch_count`、`zk_approximate_data_size`、leader/follower 状态、`zk_server_state`。
- Operator 指标：
  - `zookeeper_operator_reconcile_total{result}`
  - `zookeeper_operator_reconcile_duration_seconds`
  - `zookeeper_operator_members_ready`
  - `zookeeper_operator_quorum_size`
  - `zookeeper_operator_reconfig_total{action,result}`
  - `zookeeper_operator_upgrade_duration_seconds`
- Grafana dashboard + PrometheusRule（quorum lost、no leader、disk > 80%、snapshot 失败、延迟 P99）。

### 6.8 安全

- Pod：`runAsNonRoot`、`runAsUser: 1000`、`fsGroup: 1000`、`readOnlyRootFilesystem: true`、`seccompProfile: RuntimeDefault`、`drop: [ALL]`。
- 可写目录：`/data`（含 `/data/conf` 静态配置目录）、`/datalog`、`/logs`（emptyDir）、`/tmp`。
- 4lw：只白名单 `ruok,srvr,mntr`；生产建议只走 AdminServer + NetworkPolicy。
- **不设置 `skipACL=yes`**；superuser digest 从 Secret 注入，operator 用它对 `/zookeeper/config` 做 reconfig。
- TLS：client（2181/secure 2282）与 quorum（2888/3888）可选；支持用户提供的 PKCS12 Secret。cert-manager 集成在 M4 评估（PKCS12 生成或 initContainer 转换）。
- RBAC：operator 只需要对 `zookeeperclusters`、`zookeeperznodes`、STS、Service、ConfigMap、PDB、Pod、Event、Secret（只读）、ServiceMonitor 的权限；不绑 cluster-admin。
- NetworkPolicy（可选）：客户端 2181、quorum 2888/3888、admin/metrics 仅监控/operator。

---

## 7. 取舍矩阵

| 能力 | pravega | stackable | 新设计 |
|---|---|---|---|
| 动态成员变更 | ✅（脚本 + Kotlin） | ❌ | ✅ Go 原生 reconfig，CAS，±1 |
| 新成员安全加入 | observer → participant（探针） | 静态 | participant + readiness/sync 门禁（observer-first 作为 M3 选项） |
| 升级顺序 | STS 默认滚动 | STS 默认滚动 | follower 先、leader 最后、一步一停 |
| SSA | ❌ | ✅ | ✅ |
| spec 默认值回写 | ❌ 有 | ❌ 无 | ❌ 无 |
| 标准 conditions | ❌ 自定义 | ❌ 自定义 | ✅ `metav1.Condition` |
| discovery 契约 | ❌ | ✅ | ✅ |
| Znode CRD | ❌ | ✅ | ✅（M5） |
| TLS / ACL | ❌ / ❌（skipACL） | ✅ / 部分 | ✅ / ✅（M4） |
| PDB 按 quorum | 固定 1 | 固定 1 | ✅ 公式推导 |
| PVC 保留 | 默认 Retain | 由存储类决定 | ✅ 默认 Retain |
| 平台依赖 | 无 | Stackable 全家桶 | 无 |
| 许可证 | Apache-2.0 | OSL-3.0 | Apache-2.0 |
| 可测试的纯 build | ❌ | ✅ | ✅ |
| 可观测的 operation | 部分 | 部分 | ✅ `status.operation` |

---

## 8. 非目标

- 不做通用“任意有状态服务”的 operator 框架。
- 不管理应用在 ZooKeeper 里的业务 znode 内容（`ZookeeperZnode` 只管理 chroot 生命周期）。
- 不内置备份/恢复编排（预留 `ZookeeperBackup` 接口，M6 之后考虑）。
- 不支持 HPA 自动扩缩容；`kubectl scale` 可用，但 operator 会在成员变更期间阻止并发操作。
- 不追求“零停机升级”（ZooKeeper 单节点重启必然短暂影响该节点的客户端会话）；目标是**不丢 quorum、不丢数据、可解释**。

---

## 9. 目录结构

```
zookeeper-operator/
├── api/v1alpha1/
│   ├── zookeepercluster_types.go
│   ├── zookeeperznode_types.go
│   ├── conditions.go
│   └── zz_generated.deepcopy.go
├── cmd/manager/main.go
├── internal/
│   ├── controller/
│   │   ├── cluster/controller.go
│   │   ├── cluster/finalizer.go
│   │   └── znode/controller.go
│   ├── build/
│   │   ├── statefulset.go
│   │   ├── configmap.go
│   │   ├── service.go
│   │   ├── pdb.go
│   │   ├── discovery.go
│   │   └── zoo_cfg.go
│   ├── plan/
│   │   ├── plan.go
│   │   ├── membership.go
│   │   └── upgrade.go
│   ├── ensemble/
│   │   ├── client.go
│   │   ├── admin.go
│   │   └── fake.go
│   ├── discovery/
│   ├── conditions/
│   └── version/
├── config/{crd,rbac,manager,samples,webhook}
├── charts/zookeeper-operator/
├── docs/{design,adr,runbooks}
├── test/{envtest,e2e,integration}
├── hack/
├── Makefile
├── Dockerfile
└── go.mod
```

---

## 10. 里程碑与验收

### M0 — 设计（本文件）
- [ ] 评审通过：API、quorum 规则、成员变更顺序、升级顺序。
- [ ] 确认 API group / 是否兼容 pravega / Znode 是否进首版。

### M1 — Walking Skeleton（1–2 周）
- CRD + controller + SSA 构建 ConfigMap/Service/STS/PDB；status 条件。
- 在本机 k3s 上部署 3 节点集群，`kubectl get zk` 显示 `3/3`。
- 验收：删除 Pod 自愈；删除 CR 后 PVC 保留；`go test ./...` 通过。
- **不做**：升级、扩缩容、TLS。

### M2 — Day-2 安全（1–2 周）
- follower-first 滚动升级；ConfigMap hash 触发滚动；PDB 按 quorum；Events；operator metrics。
- 验收：3 节点从 `3.9.3` 升到 `3.9.4`（或同版本换镜像）全程 quorum 不丢；`kubectl drain` 节点时 PDB 阻止丢 quorum；升级中 kill operator，重启后继续。

### M3 — 成员变更（2 周）
- Go `reconfig` 客户端；扩 3→5、缩 5→3；CAS 冲突重试；同步超时；`status.operation`。
- 验收：扩容/缩容全程 `Available=True`；注入网络分区后操作停止且 `Degraded` 有明确 reason；operator 重启可恢复。
- 对照测试：与 pravega 版行为对齐（成员列表、配置版本）。

### M4 — 安全与可观测（1–2 周）
- client/quorum TLS；ACL + superuser Secret；NetworkPolicy；ServiceMonitor + dashboard + alerts；`PrometheusRule`。
- 验收：TLS 客户端可连接；错误证书被拒绝；无 `skipACL`；指标可见。

### M5 — 平台能力（1–2 周）
- `ZookeeperZnode` CRD；discovery 契约完善；Helm chart / OLM bundle；文档与 runbook；PVC 在线扩容。
- 验收：应用通过 discovery ConfigMap 连接；删除 Znode 后 chroot 被清理；`helm install` 一键部署。

### M6 — 硬化（持续）
- 多版本矩阵（3.8/3.9）、chaos（kill leader / 分区 / 磁盘满）、迁移工具、供应链（SBOM、cosign、multi-arch）。

---

## 11. 迁移映射（从 pravega CR）

| pravega 字段 | 新字段 | 说明 |
|---|---|---|
| `spec.replicas` | `spec.replicas` | 同义 |
| `spec.image.repository/tag` | `spec.image.repository/tag` | 同义 |
| `spec.storageType` + `spec.persistence` | `spec.storage.data` | `Persistent`/`Ephemeral` 映射 |
| `spec.persistence.reclaimPolicy` | `spec.storage.data.reclaimPolicy` | 默认 Retain |
| `spec.conf.*` | `spec.config.*` | 常用键一一映射 |
| `spec.conf.additionalConfig` | `spec.config.extra` | 保留键校验 |
| `spec.pod.*` | `spec.scheduling` / `spec.podMetadata` / `spec.resources` | 拆分为强类型字段 |
| `spec.containers`/`initContainers` | `spec.sidecars` / 受控 init | 不再透传任意 PodSpec |
| `spec.clientService.annotations` | `spec.service.client.annotations` | 新增 |
| `spec.triggerRollingRestart` | 注解 `kubectl.kubernetes.io/restartedAt` | 控制器传播到 Pod 模板 |
| `status.internalClientEndpoint` | `status.endpoints.client` | 同义 |

提供 `hack/migrate-pravega-cr.sh`（M6）：读取旧 CR，输出新 CR；不自动删除旧资源。

---

## 12. 风险与开放问题

| 风险 | 缓解 |
|---|---|
| reconfig 在分区/超时下的不确定性 | 先读 `/zookeeper/config` 确认真实结果，再做下一步；CAS；集成测试注入分区。 |
| 新成员同步慢（大数据量） | readiness 门禁 + `syncTimeout`；observer-first 作为可选加速/安全模式。 |
| operator 重启打断升级 | `status.operation` 持久化 phase；每步幂等；e2e 注入 kill。 |
| PVC 不可变（storage class/size） | 创建后拒绝修改；M5 实现在线扩容；文档明确。 |
| TLS keystore 格式 | M4 先支持用户提供 PKCS12；cert-manager 方案单独评估。 |
| 镜像版本碎片化 | operator 维护支持矩阵；webhook 校验；e2e 跑 3.8/3.9。 |
| 偶数副本 | 允许但 warning；文档解释 quorum 成本。 |
| 多集群名称冲突 | 资源名 `<cluster>-<suffix>`；标签带 UID；ownerRef 隔离。 |
| Znode ACL 设计 | M5 单独 ADR；默认不创建 world ACL。 |

**需要产品决策的开放问题**

1. API group 用 `zookeeper.operator.io`（干净）还是 `zookeeper.pravega.io`（兼容）？
2. `ZookeeperZnode` 是否进首版（M1），还是 M5？
3. 首版最低 Kubernetes 版本：1.30 / 1.31 / 1.33？
4. 是否接受 Apache-2.0 + `github.com/<org>/zookeeper-operator` 的仓库命名？
5. 文档语言：中文优先，还是中英双语？

---

## 附录 A：为什么“一次只变一个成员”

设 N=3，quorum=2：

- 一次加两个（3→5，quorum 变 3）：reconfig 提交后，配置要求 3 个投票成员。此时只有 3 个旧成员存活，**余量为 0**；任何一个旧成员抖动都会丢 quorum。
- 一次加一个（3→4，quorum 仍为 3）：余量仍为 0？等等：4 的 quorum 是 3，3 个旧成员存活，余量 0；但新成员启动并同步后，存活 4，余量 1。再加一个（4→5，quorum 3），存活 4/5，余量 1。
- 结论：3→4 的第一步同样没有余量，但它是**不可避免的最小步**；一次加两个会让“不可用窗口”更长，且新成员尚未同步就被计入 quorum。缩容同理：5→4（quorum 3，存活 5，余量 2），4→3（quorum 2，存活 4，余量 2），再缩 STS。

> 实现上，planner 在每次 reconfig 前都重新计算 `aliveVoting - quorum(desiredConfig)`，只有 `>= 0` 才允许；并且要求所有现有成员 Ready，避免“配置变更 + 成员故障”叠加。

## 附录 B：ZooKeeper 版本与配置兼容性

- 3.8/3.9 的 `zoo.cfg` 键基本一致；3.9 的 AdminServer/metrics provider 更完整。
- 3.7+ 使用 logback（不再是 log4j）；operator 生成 `logback.xml`。
- 动态重配置自 3.5 起可用；`standaloneEnabled=false` 是前置条件。
- 镜像使用官方 `zookeeper:<version>`，不维护自定义镜像；initContainer 使用同一镜像，不引入额外构建链。