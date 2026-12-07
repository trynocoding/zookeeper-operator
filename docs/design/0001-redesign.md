# ZooKeeper Operator 重设计

> 状态：初始设计。涉及仲裁、生命周期、准入和资源归属的规则以[三节点安全契约](0003-quorum-safety.md)为准。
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

### 基线与后续验证

初始实现提供了 CRD、动态重配置、OnDelete、SSA、discovery 和条件状态。三节点复核确认健康路径可运行，也复现了扩缩容、恢复、滚动、准入和归属校验的缺口。[基线实验](0002-implementation-notes.md#10-三节点复核)与[修复验收](0003-quorum-safety.md#5-三节点回归验收)记录各自的证据。

TLS、细粒度 ACL、`ZookeeperZnode`、ServiceMonitor、PrometheusRule、PVC 在线扩容和迁移工具仍属路线图。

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
6. **准入即失败（fail closed）。** 非法 spec 在 validating webhook 被拒绝，不做静默纠正。
7. **可观测性是 API 的一部分。** 成员角色、leader、同步状态、配置版本、操作进度都进 status；关键转换发 Event。
8. **升级和成员变更是可恢复状态机。** operator 重启后结合已持久化的加入和恢复记录重新观测，`status.operation` 展示对用户可见的进度。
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
| `spec.config.*` | 只暴露常用、语义明确的键；`extra` 承接长尾。`dataDir`、`clientPort`、`server.*`、`dynamicConfigFile`、`standaloneEnabled`、`reconfigEnabled`、`admin.enableServer` 等保留键禁止用户覆盖（validating webhook 拒绝）。 |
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
- **OpenAPI 约束**只保留不依赖其他字段、且各 Kubernetes 版本语义一致的规则：类型、枚举、数值范围（`replicas` 1-255）、`MaxItems` / `MaxLength` / `MaxProperties`。
- **不使用 CRD CEL**：`x-kubernetes-validations` 的成本预算和 `oldSelf` 行为随 Kubernetes 版本变化，且 map key 无法声明 `maxLength`，导致 `config.extra` 这类校验无法稳定安装。CRD 因此只承载静态 schema。
- **Validating webhook** 承担全部跨字段与不可变校验：
  - AdminServer / metrics 端口冲突，4lw 小写格式；
  - `config.extra` 保留键与属性语法（复用 `RenderZooCfg` 的校验）；
  - `jvm.extraOptions` 不得覆盖 skipACL / superDigest；
  - ServiceMonitor / PrometheusRule 未实现时拒绝；
  - `paused` 与 `stopped` 互斥，`stopped` 要求持久卷，AdminServer Service 必须为 ClusterIP。PDB 用户下限由 CRD 校验为正数，经过调谐取用户下限与 quorum 安全下限的较大值；
  - 存储容量、访问模式、卷模式、存储类、事务日志卷布局创建后不可变（更新时比较 old/new）。
- **metadata-only 更新**（finalizer、审批注解）不重复校验旧 spec，避免历史对象无法删除或审批。
- **证书与可用性**：Helm Chart 通过 Hook 安装自签 CA 和服务端证书，用 CronJob 在原 CA 下续签，不依赖 cert-manager。CA 更换必须先建立新旧 CA 的重叠信任。`failurePolicy: Fail`，证书缺失或服务不可用时 CR 写入被拒绝而不是绕过校验。见 [0004：Webhook 证书](0004-webhook-certificates.md)。
- **暂未启用**：偶数副本 warning、镜像 tag 支持矩阵校验（后续里程碑）。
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
api/v1alpha1                         类型 + OpenAPI 约束 + 深拷贝
internal/webhook/v1alpha1            准入校验（跨字段、不可变、保留键）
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

- 用 `github.com/go-zookeeper/zk` 的 `IncrementalReconfig`（已验证 v1.0.4 提供该 API）连接集群，读取 `/zookeeper/config`，用配置内容里的十六进制 `version` 做 CAS。
- 管理端口使用 `/commands/zabstate` 和 `/commands/leader` 确认投票身份、广播阶段和 leader。关闭 AdminServer 时比较 4lw `srvr` 的角色和事务 epoch。
- 连接候选地址按 Pod 顺序尝试；会话断开自动重连；reconfig 走 leader（ZK 自动转发）。

### 5.5 资源所有权（SSA）

SSA 更新前校验实际控制者 UID。同名无主资源会产生冲突。首次使用 Create 固定归属，随后迁移该创建操作的字段到 SSA，使更换端口时可以删除旧列表项。

| 资源 | 所有权和更新规则 |
|---|---|
| StatefulSet、Service、PDB | Operator 更新其生成的字段。PDB 同时考虑当前投票表和成员过渡。 |
| 静态配置 ConfigMap | 内容按版本哈希命名，创建后不可变，由 Pod 模板引用。 |
| 动态种子与 discovery | Operator 更新引导种子和连接信息，关闭 discovery 时仅删除自身拥有的对象。 |
| 管理 Secret | Operator 首次生成并监听后续事件。归属、内容变化或缺失触发人工恢复。 |
| PVC | 由 StatefulSet 创建。新卷记录 CR UID，旧卷在无法归属时保留。 |

---

## 6. 关键机制

### 6.1 Quorum 安全不变量

定义：

```
quorum(n) = floor(n/2) + 1
quorumFloor(n) = quorum(n)           # PDB 投票保护下限
maxSafeConcurrentRestarts(n) = aliveVoting - quorum(n)
```

规则：

各项变更使用 ZooKeeper 已提交的 participant 集合。Old quorum、新配置所需 quorum、Pod 探针，以及 PDB 能约束的驱逐操作都要分别观测。过渡态不能只按 `spec.replicas` 放宽 PDB。

### 6.2 动态成员变更

ZooKeeper 会写版本化动态配置并更新 `dynamicConfigFile` 指针。静态文件及其指针放在 PVC 的可写目录，ConfigMap 提供引导文件。

扩容先启动加入者并等待同步，然后按旧版本提交加入。缩容先提交移除并确认后续 quorum 写入，再缩 StatefulSet。成员变更与滚动串行。停止恢复按停止前持久记录的投票集合启动。具体状态与阻塞分支见[增减成员和停止恢复](0003-quorum-safety.md#2-增减成员和停止恢复)。

### 6.3 升级

StatefulSet 使用 `Parallel` 和 `OnDelete`。前者让多个 Pod 同时启动并形成初始多数派。后者将主动驱逐交给 Operator，Pod 重建依然由 StatefulSet 控制器执行。

手动升级先审批，再发布引用不可变静态配置的新模板。控制器按已提交投票集合及 ZooKeeper 同步状态挑选 Pod，逐个通过 Eviction API 重建。替代 Pod 恢复投票能力后才继续。无多数派余量时，控制器保持等待。[审批与驱逐安全边界](0003-quorum-safety.md#3-滚动审批与驱逐)

### 6.4 配置、数据与生命周期

- **myid**：init 容器从 Pod hostname 的末尾读取 StatefulSet ordinal，将 `ordinal + 1` 写入数据卷。
- **数据目录**：`dataDir=/data`；可选 `dataLogDir=/datalog` 独立卷。事务日志与快照分离是性能最佳实践。
- **PVC 保留**：默认 `reclaimPolicy: Retain`。指定 `Delete` 时，先前台删除受控 StatefulSet，等其 Pod 退出后，只删除归属确认的卷。
- **缩容**：默认保留被移除成员的 PVC（便于回滚/排障）；提供 `kubectl delete pvc` 人工清理，或在 `reclaimPolicy: Delete` 下由 operator 清理（M5）。
- **停止**：`operation.stopped: true` 先保存已提交的成员范围与版本，再把 StatefulSet 缩到零。恢复先按该记录重建 quorum。
- **删除**：进入 finalizer 后停止成员操作。清理顺序为受控 StatefulSet 及其 Pod、归属确认的 PVC、受控 discovery，最后移除 finalizer。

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
- RBAC 使用工作负载命名空间的 RoleBinding 以及 Operator 命名空间的选主 Role。Secret 只授予读取、监听和首次创建所需的权限。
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

## 附录 A：逐个变更成员的意义

`3→4` 时多数派从两票增加到三票。如果第四个成员尚未同步，三个旧成员必须全部在线。逐个提交限制了单次成员变化的范围，等待加入者同步才让下一步具备可验证的余量。查询已提交配置和确认后续 quorum 写入，分别用于判断成员身份和缩容交接完成。

## 附录 B：ZooKeeper 版本与配置兼容性

- 3.8/3.9 的 `zoo.cfg` 键基本一致；3.9 的 AdminServer/metrics provider 更完整。
- 3.7+ 使用 logback（不再是 log4j）；operator 生成 `logback.xml`。
- 动态重配置自 3.5 起可用；`standaloneEnabled=false` 是前置条件。
- 镜像使用官方 `zookeeper:<version>`，不维护自定义镜像；initContainer 使用同一镜像，不引入额外构建链。