# ZooKeeper Operator

一个围绕 **quorum 不变量** 重新设计的 ZooKeeper Operator。用 Go 编写，基于 controller-runtime，管理 Apache ZooKeeper 3.9.x 集群的部署、在线扩缩容、leader-aware 滚动升级与数据保留。

> 设计文档：[`docs/design/0001-redesign.md`](docs/design/0001-redesign.md)  
> 实现说明：[`docs/design/0002-implementation-notes.md`](docs/design/0002-implementation-notes.md)
> 三节点审查与目标契约：[安全契约](docs/design/0003-quorum-safety.md)

---

## 为什么重做

ZooKeeper 的难点不是“起一个 StatefulSet”，而是同时保证：

- **多数派**：计划内变更需要为已提交的投票配置保留多数派；
- **成员变更**：扩容/缩容不能靠“改副本数 + 重启”草率完成；
- **升级顺序**：优先重启 follower，每次推进前验证剩余投票者的余量；
- **数据保留**：缩容/删除时默认不删 PVC；
- **可观测**：leader、成员角色、同步状态、操作进度都要能直接从 API 读到。

pravega/zookeeper-operator 证明了“动态成员管理”的方向，但把 reconfig 放进了容器脚本和 readiness 探针；Stackable 的 Rust 版证明了“纯函数 build + SSA + discovery”的架构，但没有真正解决在线扩缩容。本项目保留两者的思想，重写实现。

---

## 核心设计

ZooKeeper 已提交配置决定投票成员。调谐器分别观测成员表、成员的 ZooKeeper Zab 协议阶段、Pod Ready 和 StatefulSet 副本数。

- 扩容先记录待加入成员，启动相应 Pod，确认该成员同步后才提交加入。缩容在确认移除后的 quorum 写入后才缩 StatefulSet。两者与滚动串行。
- 停止前记录已提交的配置版本与成员范围。恢复时先启动原成员，读到原配置并恢复 quorum 后再调谐新副本目标。
- 静态配置由不可变 ConfigMap 按 revision 固定。手动升级的审批发生在发布新 StatefulSet 模板之前。滚动逐个使用 Eviction API，探测使用 Pod 实际运行的端口。
- SSA 仅更新确认归属的对象。PVC 按生命周期保留，删除时校验归属及 UID。
- 状态分别表达已接收代际、运维进度和成员的运行状态。业务读写成功依然以客户端实测为准。

协议、旧版本反例和验收条件见[安全契约](docs/design/0003-quorum-safety.md)。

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
    PDB[PodDisruptionBudget<br/>按已验证的投票余量计算]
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
- Kubernetes 1.28+（本机用 k3s/kind 均可；不依赖 CRD CEL 校验特性）
- `kubectl`
- `openssl`（生成 webhook 自签证书）

### 构建与部署

```bash
# 1. 生成 CRD / deepcopy / RBAC / webhook 配置
make generate manifests

# 2. 构建 operator 镜像
make docker-build IMG=zookeeper-operator:dev

# 3. 把镜像放进集群（kind 示例；k3s/containerd 用 ctr import）
kind load docker-image zookeeper-operator:dev
# 或：
# docker save zookeeper-operator:dev -o /tmp/op.tar
# ctr -n k8s.io images import /tmp/op.tar

# 4. 创建 webhook 证书并部署（make deploy 依次：生成证书 Secret、
#    apply config/default、把 CA 注入 ValidatingWebhookConfiguration）
make deploy
# 等价分步：
# make webhook-certs
# kubectl apply -k config/default
# make webhook-ca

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
# 扩容（3 → 5，逐个启动并确认新成员）
kubectl patch zk zk --type merge -p '{"spec":{"replicas":5}}'

# 缩容（5 → 3，PVC 保留）
kubectl patch zk zk --type merge -p '{"spec":{"replicas":3}}'

# 改配置触发 leader-last 滚动
kubectl patch zk zk --type merge -p '{"spec":{"config":{"syncLimit":4}}}'

# 停止（缩到 0，保留 PVC）
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"stopped":true}}}'

# 恢复（先恢复停止前的投票成员）
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"stopped":false}}}'

# 暂停调谐（不改变现有资源）
kubectl patch zk zk --type merge -p '{"spec":{"operation":{"paused":true}}}'
```

### 手动审批升级

```bash
# 启用手动审批
kubectl patch zk zk --type merge -p '{"spec":{"upgrade":{"strategy":"Manual"}}}'

# 触发配置变更（不会立即滚动）
kubectl patch zk zk --type merge -p '{"spec":{"config":{"syncLimit":4}}}'

# 查看冻结的计划与批准阈值
kubectl get zk zk -o jsonpath='{.status.operation.phase} {.status.operation.planHash}{"\n"}'

# 按显示的 hash 批准；再次修改 spec 会生成新 hash，需要重新批准
kubectl annotate zk zk zookeeper.operator.io/approve-upgrade=<planHash> --overwrite
```

升级失败后，把镜像/配置改回旧值即可回滚：只要旧 revision 仍在至少一个 serving 投票
Pod 上运行，Operator 会重新发布旧模板并定向重启故障 Pod。`Manual` 策略下 spec 代际
变化会生成新的 plan hash，回滚同样需要重新批准。已发布的模板不等于已验证：如果目标
revision 尚未在已提交的健康投票者上运行，Operator 不会用它强制重建暂时不健康的旧 Pod。

### 单节点/双节点升级

单节点（或两节点且没有 quorum 余量）升级必然短暂失去 quorum，默认会等待。显式接受
这次停机：

```bash
kubectl annotate zk zk zookeeper.operator.io/allow-downtime-restart=true --overwrite
```

Operator 只对选定的 Pod 使用 UID 固定的 Delete，不修改 PDB，也不放宽节点 drain 的
保护；升级完成后可以移除注解。`Manual` 策略仍需 `approve-upgrade`。

### 准入 webhook

跨字段校验由 validating webhook 执行，不依赖 CRD CEL，因此在 Kubernetes 1.28+ 上行为一致。覆盖：

- AdminServer / metrics 端口与 2181、2888、3888 冲突，以及两者使用同一端口；
- `config.extra` 保留键（dataDir、clientPort、`server.*`、`group.*`、`weight.*` 等）与非法属性语法；
- `4lw.commands.whitelist` 必须是小写命令名；
- `jvm.extraOptions` 每个元素必须是一个不含空白的 JVM 参数，且不得覆盖 skipACL / superDigest；
  被拒绝的值不会回显到 API 错误或 Event；
- `metadata.name` 必须是 DNS-1035 label 且不超过 54 字符，确保生成的 Service 名不超过
  63 字符；仅影响创建，已有对象的 metadata-only 更新不被阻塞；
- ServiceMonitor / PrometheusRule 尚未实现；
- `paused` 与 `stopped` 不能同时开启；
- `disruptionBudget.minAvailable` 不得低于当前副本的 quorum；
- `stopped` 要求数据卷和事务日志卷均为持久化卷；
- AdminServer Service 必须为 ClusterIP；
- 存储容量、访问模式、卷模式、存储类与事务日志卷布局创建后不可变。

证书由 `hack/webhook-certs.sh` 生成自签 CA 与服务端证书，保存在
`zookeeper-operator-system/zookeeper-operator-webhook-cert`，CA bundle 注入
`zookeeper-operator-validating-webhook-configuration`。不依赖 cert-manager。

```bash
# 轮换证书（certwatcher 会自动重载，无需重启 Pod）
make webhook-certs

# 证书或服务异常时排查
kubectl -n zookeeper-operator-system get endpoints zookeeper-operator-webhook-service
kubectl -n zookeeper-operator-system logs deploy/zookeeper-operator | grep -i webhook
kubectl get validatingwebhookconfiguration zookeeper-operator-validating-webhook-configuration -o yaml | grep caBundle
```

webhook 使用 `failurePolicy: Fail`：证书、Service 或 Operator 不可用时，CR 的创建和更新会被拒绝，避免绕过校验。metadata-only 更新（finalizer、审批注解）不会被已有 spec 的历史校验阻塞。

### 数据保留与恢复

`storage.*.reclaimPolicy` 默认 `Retain`。删除 CR 后 PVC 保留，重建同名 CR 时 Operator
会安全阻塞并报告 `existing PVC ... requires explicit recovery`，不会擅自接管或启动。
维护者确认卷归属后按以下步骤恢复：

```bash
NS=<namespace>

# 1. 确认 PVC 仍在，并记录卷内已提交的成员配置版本
kubectl -n "$NS" get pvc
# 挂载任一 data PVC 读取最新 dynamic 配置（示例）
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

# 2. 重建同名 CR（与保留卷的副本数、存储布局一致）
kubectl apply -f config/samples/zk_v1alpha1_zookeepercluster.yaml
# 此时状态应显示 existing PVC ... requires explicit recovery

# 3. 写入恢复记录：原成员数量与已提交配置版本（十六进制，不带 0x）
kubectl patch zk zk --subresource=status --type=merge \
  -p '{"status":{"recoveryReplicas":3,"recoveryVersion":"10000016b"}}'

# 4. 把 PVC 归属记录更新为新 CR 的 UID（对 data-* 与 datalog-* 卷都执行）
CRUID=$(kubectl -n "$NS" get zk zk -o jsonpath='{.metadata.uid}')
kubectl -n "$NS" label pvc -l app.kubernetes.io/instance=zk \
  zookeeper.operator.io/cluster-uid="$CRUID" --overwrite

# 5. 观察恢复：先按原成员形成 quorum，再回到期望副本数
kubectl -n "$NS" get zk zk -o jsonpath='{.status.operation.phase} {.status.operation.message}{"\n"}'
```

恢复过程中 Operator 先以 `recoveryReplicas` 启动原投票成员，确认原配置可读且 quorum
形成后才调谐新的副本目标。`recoveryReplicas` 非零时，记录的每个 data/datalog PVC 都必须
存在且带新 CR UID；任一缺失或归属不符都会硬阻塞并报告，不会用空卷重建。恢复期间 init
容器若发现数据卷没有可用的动态配置，也会拒绝用 seed 重新 bootstrap 空 ensemble。

若确认数据可以丢弃，先显式清除 `status.recoveryReplicas`/`recoveryVersion` 并删除旧 PVC，
再按新集群重建；不要通过补一个空卷来“恢复”。若无法确认原成员集合或配置版本，保持停机
并人工核对卷内容，不要根据新目标猜测启动范围。`reclaimPolicy: Delete` 的卷不适用本流程。

### 三节点现场验证

在 Kubernetes `v1.37.1`、ZooKeeper `3.9.7` 上，基线提交 `4d137126` 完成三成员部署和健康路径上的 `3→5→3`，缩容后保留 PVC。覆盖扩缩容及后续滚动的 90 秒采样中，90 次客户端写入成功 89 次，一次在滚动中连接关闭。停止后改小副本、同名 StatefulSet 误删和手动审批绕过等反例见 [三节点复核](docs/design/0002-implementation-notes.md#10-三节点复核)。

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
| PDB 默认策略 | 固定 1 | 固定 1 | 按已提交配置和过渡状态保护投票多数派 |
| PVC 保留 | 默认 Retain | 取决于存储类 | ✅ 默认 Retain |
| 平台依赖 | 无 | Stackable 全家桶 | 无 |
| 许可证 | Apache-2.0 | OSL-3.0 | Apache-2.0 |

---

## 目录结构

```
api/v1alpha1/               API 类型、OpenAPI 约束、deepcopy
cmd/                        manager 入口
internal/controller/        调谐器、plan、status、finalizer
internal/build/             纯函数资源构造（zoo.cfg / STS / Service / PDB / discovery）
internal/ensemble/          ZooKeeper 客户端（/zookeeper/config、AdminServer、reconfig）
internal/webhook/v1alpha1/  准入校验（跨字段、不可变字段、保留键）
config/                     CRD / RBAC / manager / webhook / samples
hack/                       webhook 证书生成脚本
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

指定 `KUBEBUILDER_ASSETS`（包含 envtest 的 `kube-apiserver` 和 `etcd`），可以用本地 API
Server 检查静态 ConfigMap 的 SSA 及 NotReady Pod 的 Eviction 判定，不会连接现有集群：

```bash
KUBEBUILDER_ASSETS=/path/to/envtest/bin go test -count=1 ./internal/controller -run '^TestAPIServer$'
```

当前覆盖：

- `zoo.cfg` 生成、保留键拒绝、purgeInterval 校验；
- dynamic seed 排序、config hash；
- StatefulSet 关键字段（Parallel / OnDelete / 探针 / init 脚本 / PVC）；
- PDB 按已验证的投票余量计算；无法验证 quorum 时，阻止通过 Eviction API 驱逐运行中的 NotReady Pod；
- `/zookeeper/config` 解析、superuser digest、reconfig server line；
- planner 的 bootstrap、成员变更阶段、停止恢复和不匹配成员表的阻塞；
- status 的 Available / Degraded / ConfigurationReady / operation；
- rollout victim 选择（follower 优先、leader 最后、排除非投票者、单节点保护）；
- PVC 保留策略；
- webhook 的端口冲突、保留键、4lw、JVM 安全属性、PDB 下限、停止持久化要求、
  AdminServer ClusterIP 约束与存储布局不可变性。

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

## 使用与升级边界

- 单节点或双节点没有在线滚动余量。自动滚动会等待；显式设置
  `zookeeper.operator.io/allow-downtime-restart=true` 后 Operator 才会定向重启，且只绕过
  该 Pod 的 Eviction，不修改 PDB。计划停机仍单独管理。
- StatefulSet 卷模板不可变，在线扩容仍在路线图中。旧版未标记归属的 PVC 可以继续由现有
  StatefulSet 挂载，自动清理会保留它们；但在**新 ordinal** 扩容前，已存在的 PVC 必须带
  `zookeeper.operator.io/cluster-uid=<当前 CR UID>`，否则阻塞。缺失的新 ordinal PVC 由
  StatefulSet 正常创建。如果旧模板创建的卷未带 UID 标签，日后缩容再扩容前需人工确认并补上
  标签。init 容器会检查 `myid` 是否匹配 ordinal，但这不能证明卷的集群归属。
- 旧版已经停在零副本、且没有可信恢复记录的集群，应先核实停止前的成员数和保留卷。恢复
  原集群的管理 Secret 时需保留正确的 CR 所有者和原凭据。
- `metadata.name` 超过 54 字符或不是 DNS-1035 label 的历史 CR 会在 reconcile 阶段报明确
  错误；这些名称本来也无法生成合法的 Service。通过旧绕过方式写入的含空白 JVM 参数会在
  升级后 fail-closed，需要改成“一个元素一个参数”。
- 升级失败后，如果所有 Pod 都已滚到故障 revision，服务端没有可用的旧 revision 证据；
  此时需要人工恢复，而不是依赖 CR 回滚。
- 默认清单部署在 `zookeeper-operator-system`，只管理 `default`。调整管理范围时同时修改 Deployment 的 `--watch-namespace` 和工作负载 RoleBinding。旧版同名 ClusterRoleBinding 需要在确认新绑定生效后单独移除，重新 apply 不会删除它。
- AdminServer Service 限于 ClusterIP。默认管理路径核对 Zab 阶段与 leader 身份，关闭 AdminServer 时，观测改用白名单中的 4lw `srvr` 和 ZooKeeper 事务 epoch。

---

## License

Apache-2.0（与 Kubernetes / ZooKeeper 生态一致）。