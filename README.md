# ZooKeeper Operator

一个围绕 **quorum 不变量** 重新设计的 ZooKeeper Operator。用 Go 编写，基于 controller-runtime，管理 Apache ZooKeeper 3.9.x 集群的部署、在线扩缩容、leader-aware 滚动升级与数据保留。

> 设计文档：[`docs/design/0001-redesign.md`](docs/design/0001-redesign.md)  
> 实现说明：[`docs/design/0002-implementation-notes.md`](docs/design/0002-implementation-notes.md)

---

## 为什么重做

ZooKeeper 的难点不是“起一个 StatefulSet”，而是同时保证：

- **多数派**：任何时刻存活投票成员数 ≥ ⌊N/2⌋+1；
- **成员变更**：扩容/缩容不能靠“改副本数 + 重启”草率完成；
- **升级顺序**：先 follower、后 leader，任何一步都不能丢 quorum；
- **数据保留**：缩容/删除时默认不删 PVC；
- **可观测**：leader、成员角色、同步状态、操作进度都要能直接从 API 读到。

pravega/zookeeper-operator 证明了“动态成员管理”的方向，但把 reconfig 放进了容器脚本和 readiness 探针；Stackable 的 Rust 版证明了“纯函数 build + SSA + discovery”的架构，但没有真正解决在线扩缩容。本项目保留两者的思想，重写实现。

---

## 核心设计

### 1. Quorum 是硬约束，不是文档

```text
quorum(n) = floor(n/2) + 1
```

- 任何成员变更一次只做 **±1**：扩容先 `reconfig add` 再扩 STS，缩容先 `reconfig remove` 再缩 STS。
- 任何 Pod 重启前检查 `ready - 1 >= quorum(members)`；不满足就等待并给出 condition reason。
- PDB 默认 `minAvailable = quorum(replicas)`：3 节点 → 2，5 节点 → 3。

### 2. 一个可恢复的调谐状态机

每次调谐只执行 **一个有副作用的动作**：

```
observe → build (pure) → plan (pure) → apply (SSA) → act (one step) → status
```

动作包括 `AddMember`、`RemoveMember`、`Scale`、`RestartPod`、`Wait`。进度写入 `status.operation`，operator 重启后从当前 phase 继续。

### 3. Server-Side Apply，而不是手写同步

所有子资源通过 SSA 写入，字段管理器固定为 `zookeeper-operator`：

- 没有 `SyncStatefulSet` / `SyncService`；
- 没有把 `resourceVersion` 塞进 label；
- 没有把默认值写回 `spec`；
- 配置变更通过 Pod 模板上的 `zookeeper.operator.io/revision` / `config-hash` 注解精确触发滚动。

### 4. 动态成员变更

使用 `github.com/go-zookeeper/zk` 的 `IncrementalReconfig`：

1. 从 `/zookeeper/config` 读取当前成员和配置版本；
2. 以配置版本作为 CAS token，一次添加/移除一个成员；
3. 版本冲突时重新读取、重新计划；
4. 新成员以 participant 加入，readiness 要求 `Mode: follower|leader` 且 Pod Ready；
5. 缩容后保留 PVC；重新扩容复用 PVC 时，init 容器会检测本地动态配置是否包含自己的 myid，不包含则用当前 seed 重置（修复“成员被移除后重加”的经典坑）。

### 5. Leader-aware 滚动升级

- StatefulSet 使用 `updateStrategy: OnDelete`，operator 自己决定删哪个 Pod；
- 先删 follower/observer，leader 最后；
- 每一步等待新 Pod Ready、加入 ensemble、且 quorum 仍有富余；
- 支持 `upgrade.strategy: Manual`：计划停在 `WaitingForApproval`，用户给 CR 加注解 `zookeeper.operator.io/approve-upgrade: <plan-hash>` 才执行；
- 不自动回滚（ZooKeeper 跨版本降级不受支持），失败时保持 `Degraded` 并停止后续步骤。

### 6. 标准状态与发现契约

`status.conditions` 使用标准 `metav1.Condition`：

| Type | True 的含义 |
|---|---|
| `Available` | 有 leader，且 ready 投票成员 ≥ quorum |
| `Progressing` | spec 代际未处理完，或长操作进行中 |
| `Degraded` | 丢失 quorum，或最近一次操作失败 |
| `ConfigurationReady` | 所有 Pod 都使用了当前配置 hash |

同时生成 `<name>-discovery` ConfigMap：

```yaml
ZOOKEEPER: "zk-client.default.svc.cluster.local:2181"
ZOOKEEPER_HOSTS: "zk-0...:2181,zk-1...:2181,zk-2...:2181"
ZOOKEEPER_PORT: "2181"
ZOOKEEPER_TLS: "false"
ZOOKEEPER_CHROOT: ""
ZOOKEEPER_DISCOVERY_HASH: "..."
```

---

## 架构

```mermaid
flowchart TB
  subgraph API[ZookeeperCluster CRD]
    SPEC[spec: replicas / image / config / storage / scheduling]
    STATUS[status: conditions / members / leader / operation]
  end

  subgraph CTRL[controller-runtime]
    OBS[Observe<br/>STS / Pods / AdminServer / /zookeeper/config]
    BUILD[Build<br/>pure desired resources]
    PLAN[Plan<br/>one safe action]
    APPLY[Apply<br/>server-side apply]
    ACT[Act<br/>reconfig / scale / restart one pod]
    REPORT[Status<br/>conditions + members + operation]
  end

  subgraph CHILD[Child resources]
    STS[StatefulSet<br/>OnDelete / Parallel]
    CM[ConfigMap<br/>zoo.cfg / logback / dynamic seed]
    SVC[Services<br/>headless / client / admin / metrics]
    PDB[PodDisruptionBudget<br/>minAvailable = quorum]
    DISC[Discovery ConfigMap]
    SEC[Superuser Secret<br/>digest auth for reconfig]
  end

  SPEC --> OBS --> BUILD --> PLAN --> APPLY --> ACT --> REPORT --> STATUS
  BUILD --> CHILD
  OBS -->|read| STS
  OBS -->|AdminServer JSON| ACT
  ACT -->|IncrementalReconfig| ZK[(ZooKeeper ensemble)]
```

---

## 快速开始

### 前置条件

- Go 1.24+
- Docker
- Kubernetes 1.28+（本机用 k3s/kind 均可）
- `kubectl`

### 构建与部署

```bash
# 1. 生成 CRD / deepcopy / RBAC
make generate manifests

# 2. 构建 operator 镜像
make docker-build IMG=zookeeper-operator:dev

# 3. 把镜像放进集群（kind 示例；k3s/containerd 用 ctr import）
kind load docker-image zookeeper-operator:dev
# 或：
# docker save zookeeper-operator:dev -o /tmp/op.tar
# ctr -n k8s.io images import /tmp/op.tar

# 4. 部署 operator 与 CRD
kubectl apply -k config/default

# 5. 创建 3 节点集群
kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml

# 6. 观察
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
# 在线扩容（3 → 5，先 reconfig 加成员，再扩 STS）
kubectl patch zk zk --type merge -p '{"spec":{"replicas":5}}'

# 缩容（5 → 3，先 reconfig 移除，再缩 STS；PVC 默认保留）
kubectl patch zk zk --type merge -p '{"spec":{"replicas":3}}'

# 改配置触发 leader-last 滚动
kubectl patch zk zk --type merge -p '{"spec":{"config":{"syncLimit":4}}}'

# 停止（缩到 0，保留 PVC）
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"stopped":true}}}'

# 恢复
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"stopped":false}}}'

# 暂停调谐（不改变现有资源）
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"paused":true}}}'
```

### 已验证场景

| 场景 | 结果 |
|---|---|
| 3 节点首次创建 | 3/3 Ready，leader 自动选出 |
| 3 → 5 在线扩容 | 逐成员 reconfig，`Available=True` 全程保持 |
| 5 → 3 在线缩容 | 先移除成员再缩 STS，PVC 保留 |
| 配置变更滚动 | 先 follower、后 leader，全程 quorum 不丢 |
| 缩容后复用 PVC 重新加入 | init 容器检测 myid 不在当前动态配置后重置，成功加入 |
| `operation.stopped` | STS 缩到 0，PVC 与 discovery 保留 |
| 从 stopped 恢复 | 按 bootstrap 路径拉起，重建 quorum |
| `operation.paused` | 不修改子资源；改 replicas 也不会生效，恢复后继续 |
| 删除 CR（Retain） | PVC/数据保留，仅删除受控资源 |

---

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
  config:
    tickTime: 2000
    initLimit: 10
    syncLimit: 5
    autopurge:
      snapRetainCount: 3
      purgeInterval: 6h
    extra: {}
  storage:
    data:
      size: 20Gi
      storageClassName: fast
      reclaimPolicy: Retain
    transactionLog:      # 可选，独立事务日志卷
      size: 10Gi
  resources:
    requests: { cpu: 500m, memory: 1Gi }
    limits:   { cpu: "2",  memory: 2Gi }
  scheduling:
    topologySpreadConstraints: []
  disruptionBudget:
    minAvailable: 2
  upgrade:
    strategy: RollingUpdate
  operation:
    paused: false
    stopped: false
  discovery:
    enabled: true
```

完整字段与默认值见 [`api/v1alpha1/zookeepercluster_types.go`](api/v1alpha1/zookeepercluster_types.go) 和生成的 CRD。

---

## 与参考实现的取舍

| 能力 | pravega | Stackable | 本项目 |
|---|---|---|---|
| 动态成员变更 | ✅ 脚本 + Kotlin | ❌ | ✅ Go 原生 reconfig，CAS，±1 |
| 升级顺序 | STS 默认滚动 | STS 默认滚动 | ✅ follower 先、leader 最后 |
| SSA | ❌ | ✅ | ✅ |
| spec 默认值回写 | ❌ 有 | ❌ 无 | ❌ 无 |
| 标准 conditions | ❌ 自定义 | ❌ 自定义 | ✅ `metav1.Condition` |
| discovery 契约 | ❌ | ✅ | ✅ |
| PDB 按 quorum | 固定 1 | 固定 1 | ✅ 公式推导 |
| PVC 保留 | 默认 Retain | 取决于存储类 | ✅ 默认 Retain |
| 平台依赖 | 无 | Stackable 全家桶 | 无 |
| 许可证 | Apache-2.0 | OSL-3.0 | Apache-2.0 |

---

## 目录结构

```
api/v1alpha1/               API 类型、默认值/校验标记、deepcopy
cmd/                        manager 入口
internal/controller/        调谐器、plan、status、finalizer
internal/build/             纯函数资源构造（zoo.cfg / STS / Service / PDB / discovery）
internal/ensemble/          ZooKeeper 客户端（/zookeeper/config、AdminServer、reconfig）
config/                     CRD / RBAC / manager / samples
docs/design/                设计文档与实现说明
test/                       e2e 脚本（占位）
```

---

## 测试

```bash
go test ./...
go vet ./...
go test -race ./...
```

当前覆盖：

- `zoo.cfg` 生成、保留键拒绝、purgeInterval 校验；
- dynamic seed 排序、config hash；
- StatefulSet 关键字段（Parallel / OnDelete / 探针 / init 脚本 / PVC）；
- PDB 按 quorum；
- `/zookeeper/config` 解析、superuser digest、reconfig server line；
- planner 的 bootstrap / 扩容 / 缩容 / 停止 / 恢复 / 空洞 ID 复用；
- status 的 Available / Degraded / ConfigurationReady / operation；
- rollout victim 选择（follower 优先、leader 最后、未 Ready 等待、单节点特例）；
- PVC 保留策略。

---

## 路线图

- **TLS**：client / quorum TLS，用户 Secret 或 cert-manager。
- **ACL**：digest / SASL，Znode 级别授权。
- **`ZookeeperZnode` CRD**：chroot 自助服务 + 每租户 discovery ConfigMap。
- **ServiceMonitor / PrometheusRule**：ZooKeeper 内置 Prometheus provider 的完整集成。
- **PVC 在线扩容**：STS volumeClaimTemplates 不可变，需要独立 PVC patch 流程。
- **多版本矩阵 / 迁移**：3.8/3.9 e2e、从 pravega CR 迁移工具。
- **供应链**：multi-arch、SBOM、cosign、Helm chart / OLM bundle。

---

## 已知限制

- 偶数副本允许但会提示：N=4 的 quorum 是 3，容错只有 1。
- 从 1 节点扩到 2 节点会短暂丢失 quorum（2 的 quorum 是 2），这是 ZooKeeper 的数学性质。
- `operation.stopped` 期间修改 `replicas` 后恢复，成员变更会在恢复后按当前配置逐步收敛；极端情况下需要人工确认。
- `storage` 字段创建后不可变（PVC 模板不可变）；在线扩容在路线图中。
- ZooKeeper 3.9 的 AdminServer 默认返回 JSON；如果用户关闭 AdminServer，operator 会回退到 4lw `srvr`（需要保留 `srvr` 白名单）。

---

## License

Apache-2.0（与 Kubernetes / ZooKeeper 生态一致）。