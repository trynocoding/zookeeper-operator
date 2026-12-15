# 三节点验证后的安全契约

2026-12-02 · 对照提交 `4d137126eeb2b32cea1213ac1537a9786b51e2e3` · Kubernetes `v1.37.1` · ZooKeeper `3.9.7`

三个 Pod 都 Ready 时，已经提交的投票表里可能只有两名在线投票者。三节点实验中，Operator 把一个仍在提供服务的非投票 Pod 算进余量，重启了两名在线投票者中的一名，随后 ZooKeeper 重新选举。同一逻辑也允许继续向成员表加入还未创建的 Pod。成员表、可参加投票的进程、StatefulSet 的副本数和客户端服务端点必须分别观测。

本文定义修复后的行为与验收条件。旧提交的实验见 [实现说明中的三节点复核](0002-implementation-notes.md#10-三节点复核)。验收表描述通过条件，表中的故障场景需要在修复版本上重跑。

## 1. 观测与仲裁

`spec.replicas` 表示用户目标。`StatefulSet.spec.replicas` 表示 Kubernetes 当前创建目标。ZooKeeper 已提交的 `/zookeeper/config` 决定投票身份，内容中的十六进制 `version` 用于重配置的条件更新。ZooKeeper 每个工作进程的角色、有无客户端会话、Pod Ready 和端点是否发布各自具有独立的含义。

控制器先校验 CR → StatefulSet → Pod 的所有者 UID、ordinal、成员 ID 和地址映射，再使用同一成员版本下的运行时观测。成员表出现空洞、陌生成员、地址错配或无法证实已提交版本时，报告具体原因并等待。投票余量只使用已提交配置内的 participant。角色为 follower 只能证明进程角色。控制器应核对成员与 leader 的关系及同步证据，探测缺失时保守等待。ZooKeeper leader 在重配置服务端判断新旧配置的仲裁，Operator 仍负责控制提交前后的 Pod 生命周期。[ZooKeeper 重配置协议](https://zookeeper.apache.org/doc/r3.9.7/zookeeperReconfig.html)

同一 CR 同一时刻由一项运维动作占用。扩缩容中间态禁止启动滚动。应用可能影响 quorum 的 Kubernetes 修改前重新读取对象和运行时约束，删除指定 Pod 时用 UID 固定目标。操作阶段记录成员集合、待执行动作及必要的资源身份。恢复时对照 ZooKeeper 的已提交状态和 Kubernetes 对象判断下一步，超时后的写操作须先确认结果。

## 2. 增减成员和停止恢复

| 操作 | 允许推进的顺序 |
|---|---|
| 扩容 | 记录目标 ordinal 和旧配置版本 → 按 ZooKeeper 的加入者配置启动新 Pod → 证明待加入成员已连接并同步 → 以旧版本提交加入 → 确认新版本和新成员的生效状态 → 开始下一名 |
| 缩容 | 确认 StatefulSet 即将删除的最高 ordinal 与计划一致 → 校验旧集合和新集合的投票余量 → 按版本提交移除 → 等待一次 quorum 写入提交，确认新配置完成交接 → 缩 StatefulSet → 确认目标 Pod 退出 |
| 停止 | 完成在途成员变更 → 持久记录已提交的成员集合和配置版本 → 缩到零并等待 Pod 退出 |
| 恢复 | 使用停止时记录的成员集合重建 ZooKeeper quorum → 核对集群仍使用原成员身份 → 处理新的副本目标 |

扩容的引导配置只提供给经记录的加入者。原成员重建时使用自身持久配置或已提交集合。保留卷重新挂载时以持久化成员身份和已有动态配置为依据，控制器只有在明确批准该 ordinal 重新加入后才允许改写引导文件。已提交成员版本与 StatefulSet 目标数恰好相等，依然可能有成员未调度、未同步或正在退出。

`1→2` 的新多数派需要两票，因此第二个进程必须在提交前完成加入准备。缩容之后的写入必须由 ZooKeeper 投票多数派提交，普通读取、`sync` 和等待固定时长均不足以证明交接。一个更新若遇到连接丢失，要重新读取已提交配置并验证后续写入，再决定是否可继续。

停止期间必须保留恢复所需的投票数据。对已经停在零副本、且缺少可信恢复记录的旧实例，应交由维护者确认原成员集合和 PVC。无法确定原多数派之前保持停机并报告原因。不能按新的目标猜测启动范围。

恢复记录非零时，Operator 要求记录的每个 data/datalog PVC（ordinal 0..recoveryReplicas-1）
都存在、带当前 CR 的 `cluster-uid` label 且不在删除中；任一缺失或不归属都硬阻塞，不得用
空卷重建。恢复期间可变 ConfigMap 带 `recovery-required=true`，init 脚本在数据卷没有可用
动态配置时拒绝用 seed 重新 bootstrap。`recoveryReplicas` 限制在 0..255。恢复完成前
`Available=False/RecoveryPending`，`Stopped` 优先级更高。

## 3. 滚动、审批与驱逐

`OnDelete` 的缺失 Pod 会用当前 StatefulSet 模板重建。待审批版本可以被计算、保存并展示，已生效模板和它引用的静态配置必须到审批后才发布。静态配置按 revision 固定。等待审批期间发生 Eviction、节点故障或重建时，新 Pod 继续取已生效版本。审批绑定 CR UID、spec 代际和目标 revision。已生效 revision 从 StatefulSet 模板及其静态配置引用恢复。探测根据每个 Pod 实际使用的 AdminServer 端口和方式执行。[StatefulSet 更新策略](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/#update-strategies)

滚动只选归属已确认的投票成员。先重启 follower，最后重启当时已识别的 leader。逐个确认替代 Pod 的 UID、revision、Ready 和 quorum 同步，再继续。选定成员移除后仍须满足当前提交配置的多数派。无余量时默认等待。需要计划内停机的单节点或双节点操作应有显式契约。即使多数派仍存在，重连和选举仍可能影响客户端请求。

升级失败后，如果期望 revision 已经在至少一个 serving 投票 Pod 上运行，控制器可以把它
作为已知良好模板重新发布，即使其他投票者尚未同步。此时保留运行模板的逻辑不生效，
desired 模板/静态配置正常应用；随后只定向重启 revision 不一致且明确未运行（或用户显式
允许停机）的 Pod。revision 等于目标值的 Pod 即使不健康也不重启，否则只会用同一故障模板
重建。`Manual` 策略仍要求新的 approval hash。若所有 Pod 都已滚到故障 revision，没有
serving 的旧 revision 证据，需人工恢复。

调度策略只约束 Pod 放置。默认 `Preferred` 使用软反亲和，用户指定 affinity 时采用用户配置。`Strict` 追加同集群成员间的 hostname 硬反亲和。`ZoneAware` 还按同一集群的选择器追加 zone 分布约束（`DoNotSchedule`、`maxSkew: 1`、`minDomains` 默认 3）。符合条件的 zone 少于下限时，全局最小值为 0，新建集群可能无法形成多数派。[Pod 拓扑分布约束](https://kubernetes.io/zh-cn/docs/concepts/scheduling-eviction/topology-spread-constraints/)

调度策略变更沿用模板审批和滚动门禁。Pending 的加入者尚未同步，不能提交加入。替代 Pod 无法调度时，不能将它计为同步投票者。`TopologyReady` 只反映受管 Pod 的 nodeName 分布，不能证明跨区容灾或 ZooKeeper 多数派可用。

Kubernetes PDB 按 Pod Ready 计数，无法区分 ZooKeeper 投票者与非投票者。成员数稳定时，
Operator 根据已验证的同步投票者计算下限：

- 已达到 quorum：`minAvailable = ready - (readyVoting - quorum)`，最多允许驱逐与多余同步投票者同样多的 Ready Pod。`ready` 包括本集群的 Ready Pod，以及匹配选择器的所有非归属 Pod（保守计入）。
- 尚未验证 quorum：`minAvailable` 取 StatefulSet 副本目标与已观测归属 Pod 数的较大值，
  再加上匹配选择器的非归属 Pod 数和 1。`IfHealthyBudget` 在 `currentHealthy >= desiredHealthy`
  时可以驱逐运行中的 NotReady Pod，即使 `disruptionsAllowed=0`。NotReady 不表示已退出投票；
  抬高下限可避免单靠预期的 Pod 恢复 Ready 就重新放行驱逐。

PDB 状态异步更新，不能替代 ZooKeeper 的运行时仲裁检查。

扩缩容过渡期间使用保守值，状态未知时停止主动滚动和缩容，且不提前放宽预算。用户配置只允许收紧预算。PDB 由 Eviction API 执行。Operator 发起健康 Pod 驱逐时应通过 Eviction API，并处理其他驱逐已占用预算时返回的拒绝。StatefulSet 缩容直接删除 Pod，由成员退出和 quorum 写入门禁保护。[Kubernetes Pod 中断预算](https://kubernetes.io/docs/concepts/workloads/pods/disruptions/#pod-disruption-budgets)

两处显式例外使用带 UID precondition 的 Pod `Delete`，不经过 Eviction API，也不修改 PDB：

- 定向重启 stale Pod 前，替换 revision 必须已在一个已提交且正在服务的投票 Pod 上运行。
  确认后，默认只重启明确未在运行的投票者（如容器 Terminated/Waiting）或尚未加入成员表的
  PendingJoin，并要求 `readyVoting >= quorum`。用户显式允许停机时可放宽这两项限制，
  但不能跳过替换 revision 的验证。
- 用户显式设置该 annotation 时，允许在一次无 quorum 余量的单/双节点升级中重启一个
  serving 投票者。该 annotation 不放宽节点 drain 的保护。

## 4. API、资源归属与状态

| 领域 | 修复后的契约 |
|---|---|
| CRD 准入 | 静态 schema（类型、枚举、范围、长度、容量）由 CRD OpenAPI 约束承载；跨字段与不可变校验由 validating webhook 执行，不使用 CEL。CR 中持久卷请求容量只增不减，emptyDir 大小、存储类、访问模式、卷模式和持久化布局创建后保持不变。已有 StatefulSet 的卷模板保持原值，控制器单独扩容 PVC。仅支持文件系统卷。校验启用端口之间的冲突、运维开关组合及未实现的监控开关；PDB 用户下限由 CRD 校验为正数，调谐时只能提高安全下限。保留配置键和值必须经过验证与转义，避免覆盖渲染器管理的 ZooKeeper 属性。`metadata.name` 必须是 DNS-1035 label 且不超过 54 字符；`jvm.extraOptions` 每个元素必须是一个不含空白的参数，拒绝信息不回显值。webhook 不可用时按 `failurePolicy: Fail` 拒绝写入。 |
| 子资源应用 | 先校验已存在对象的控制者 UID，在确认控制权后才能强制 SSA。无主同名对象报告冲突，接管应为显式操作。保留运行中的静态配置时，仅用校验后的配置内容和 Operator 管理的字段构造 Apply 请求，不提交读出的对象。遇到静态配置错误时，在工作负载资源写入前拒绝。 |
| 删除与保留 | StatefulSet 和 Pod 删除遵循实际所有者链。PVC 使用稳定、可验证的 CR 归属记录和删除 UID 前置条件，同名、标签前缀及历史卷不足以授权删除。旧 PVC 的身份无法证实则保留并报告。缩容继续保留 PVC；扩容前遇到目标 ordinal 已有 PVC 时，即使是旧 StatefulSet，也必须确认该卷已标记当前 CR UID。 |
| 管理身份 | 同 namespace 的凭据归属必须可验证。监听凭据事件，记录正在使用的凭据版本。丢失或被修改时报告明确条件，等待恢复原凭据。计划轮换需要独立协议，避免凭据变化与成员操作交叉。命名空间作用域部署使用相应范围的 RBAC。AdminServer 默认保留在集群内部。 |
| 条件 | `Available` 根据可证实的 leader 和投票多数派计算；恢复记录非零且成员数/版本/leader 未满足记录时，`Available=False/RecoveryPending`，`Stopped` 优先。`Degraded` 保留至故障好转或被显式替换，`ConfigurationReady` 需要该代的预期成员全部完成加载和健康检查。API 接收、已发布 revision 和成员实际生效通过不同状态表达。 |

## 5. 三节点回归验收

默认使用三个故障域，每域部署一个 ZooKeeper Pod。调度场景按表中条件调整节点和可用区数量。通过客户端持续写入并记录错误、最长失败窗口、ZooKeeper 配置版本、Pod UID 和 PVC UID。每个故障实验使用独立的 CR。验证结束后重新读取写入的数据。

| 注入或操作 | 通过条件 |
|---|---|
| 默认终止参数，再将 `preStopDelaySeconds` 依次改为 0 和 10 | 默认宽限期为 60 秒，容器的 preStop 执行 `sleep 5`。每次修改都逐个替换成员。设为 0 后移除钩子，设为 10 后执行 `sleep 10`。 |
| 终止延迟为负数、等于或超过宽限期，或仅把宽限期缩短至 4 秒 | API 拒绝请求，绕过准入时资源构建也应失败。显式关闭钩子后允许 1 秒宽限期。 |
| 分别通过 `config.extra.forceSync` 和 `jvm.extraOptions` 的 `-Dzookeeper.forceSync` 覆盖同步刷盘策略 | 两个入口均拒绝覆盖。准入错误指向对应配置字段，资源构建也拒绝该配置。 |
| Operator 构造 ZooKeeper 连接地址 | 排除正在删除或没有 IP 的 Pod，保留已有 IP 但仍在启动的 Pod。 |
| 依次删除 follower 和 leader，滚动修改终止延迟，再执行 `3→5→3` | 同一客户端的会话 ID 和临时节点归属保持不变，预先注册的 Watch 在最后一次写入后仍能触发。成功读写间隔不超过 20 秒，独立客户端能读回最后的值。 |
| 正在滚动替换一个成员，或已提交移除成员但 StatefulSet 缩容受阻 | 尝试驱逐另一名 Ready 投票成员时，Eviction API 返回 429，拒绝原因指向 PDB。 |
| `1→2`，以及 `3→5` 时阻塞第 4 个 Pod | Pod 先启动。加入者无法同步时配置版本不前进，第 5 个成员保持未提交。 |
| `ZoneAware` 从 3 扩到 5，只有三个可用 hostname | 第 4 个 Pod Pending 时，已提交成员仍为原三名，不提前启动第 5 个。补足节点后逐个同步、加入。 |
| 新建五副本，两个符合条件的 zone，`minDomains=3` | 每区最多调度一个成员，无法形成多数派，`TopologyReady=False`。补足第三个 zone 和足够的独立节点后复查分布与同步状态。 |
| `Strict` 下三节点各有一个同步投票者，无备用节点，drain 其中一台 | 第一次驱逐后替代 Pod 无处调度，剩余两票同步时预算阻止再次驱逐。恢复可调度节点后等待成员重新同步。 |
| 从 `ZoneAware` 切回 `Preferred` 并清除 `minDomains` | 按审批策略更新模板，移除 Operator 追加的硬反亲和与 zone 约束，保留用户 affinity 和分布约束。 |
| 重配置提交和编排操作之间重启 Operator | 按观测确认已发生的变更，继续正确阶段。不存在重复移除，缩容前观察到 quorum 写入成功。 |
| 三节点停止后将期望副本改为一，或同时调整模板 | 恢复原成员并能读取旧数据后才调谐新目标。缺少恢复记录时明确阻塞。 |
| 等待手动审批期间执行 Eviction，同时在线修改 AdminServer 端口 | 替代 Pod 加载旧 revision。审批后先按正在运行的端口观测，再按顺序完成滚动。 |
| 只有两名在线投票者和一个 Ready 非投票 Pod | Operator 保留投票者。不可用期间条件持续反映当前故障。 |
| StatefulSet 同名归属冲突，PVC 名称与标签相同 | 外部对象 UID、资源内容和数据保持。仅删除明确属于测试 CR 的对象。 |
| 持久卷在线扩容 | 对开启 `allowVolumeExpansion` 且支持在线扩容的存储分别增大数据卷和事务日志卷。检查已有 StatefulSet 模板不变、Pod 不因容量变更重启，活动 PVC 全部 Bound、实际容量达标且文件系统扩容完成后才报告 `StorageReady=True`。拒绝缩容及修改 emptyDir 大小。 |
| 扩容冲突与恢复 | 预检只检查每种增大卷的 ordinal 0，首次读取不存在则跳过。每次读取都先校验归属并拒绝删除中的 PVC，已有请求容量达标则跳过 dry-run。版本冲突时重新读取，最多尝试三次。控制器遇到版本冲突重新调谐，不将冲突记为扩容失败。检查同名外部卷不被改写、活动或恢复卷缺失时不补建，扩副本时按新容量预留新增卷。 |
| 扩容时 PVC 开始删除 | 首次读取或冲突重试时发现删除标记，拒绝对应容量字段的更新，不再发起 dry-run。准入后活动卷开始删除时，控制器拒绝扩容该卷并报告 `StorageReady=False/ExpansionFailed`。 |
| 修改不可变卷字段、配置保留键或 PDB 下限 | API 拒绝非法存储、保留键和小于 1 的 PDB 用户下限。正数下限可以随扩缩容提交，但直接修改 CR 与 `/scale` 都不能降低实际 PDB 的安全下限。 |
| 3 个 Pod Ready，只有 2 个投票者同步 | PDB `minAvailable=3`，drain/Eviction 被阻止；不驱逐已同步投票者。 |
| 3 个投票成员仅 1 个 Ready，另外的运行中 Pod 仍可能投票 | Eviction API 拒绝驱逐运行中的 NotReady Pod，即使 `disruptionsAllowed=0`。 |
| 坏镜像升级后一个旧 Pod 短暂 Waiting，再把 CR 改回旧镜像 | 不用未验证的新版替换旧 Pod；旧 revision 在 serving 投票者上时可重新发布，故障 Pod 可定向重启为旧镜像；Manual 需新审批 hash。 |
| 停止后删除 StatefulSet 和任一原 PVC，再恢复 | 硬阻塞并报告缺失 PVC；不启动空 ensemble；补齐 PVC 后才继续。 |
| `jvm.extraOptions` 含内嵌空白、CR 名 55 字符或含点号 | webhook 拒绝；错误不回显 JVM 值；已有工作负载不变。 |

### 修复版回归记录

2026-12-02 在同一组三节点上以独立命名空间部署了工作区构建。ZooKeeper 版本仍为 3.9.7。

- 单成员已扩到两名投票成员。另一次扩容阻塞第四个 Pod 的创建并重启 Operator，成员仍为 `[1,2,3]`，PDB 可驱逐数为零。解除阻塞后达到五名投票成员，随后执行缩容和配置变更，先完成成员移除，再滚动到新配置。
- 三成员停机后把目标改为一。Operator 先恢复原三成员，再缩到一，停机前的 znode 内容可读，三个 PVC 的 UID 与恢复前一致。
- 手动审批期间的 Eviction 重建继续加载旧配置和 8080 端口。审批后逐个迁移至 18081，三名成员全部恢复 Ready。
- 同名测试 StatefulSet 和无主 ConfigMap 保留了原 UID。服务端拒绝非法卷大小、冲突端口、保留键和低于多数派的 PDB 覆盖值。命名空间外的 Secret 写权限查询返回拒绝。删除测试 Secret 后，Operator 报告需要恢复原凭据，并保留现有副本。
- 在三副本上关闭 AdminServer 后完成滚动，三个成员均恢复 Ready。4lw `srvr` 显示一致的事务 epoch，并能区分 leader 与 follower。
- 缩容后保留被移除 Pod 的测试 finalizer，StatefulSet 已是三副本时仍保持旧模板。移除测试 finalizer 后才发布新版本并开始滚动。
- 重启断点覆盖了加入者尚未创建的阶段。ZooKeeper 已提交移除后、StatefulSet 缩容前的精确重启断点仍需独立注入验证。
- 2026-12-02 将 CRD CEL 校验迁移到 validating webhook（自签证书，不依赖 cert-manager）。在 Kubernetes `v1.37.1`、ZooKeeper `3.9.7` 上验证：端口冲突、保留键 `config.extra.dataDir`、4lw 大写、JVM superDigest/skipACL 覆盖、未实现监控开关、`paused`+`stopped`、低于 quorum 的 PDB、非 ClusterIP AdminServer、存储容量/访问模式/存储类/事务日志布局变更共 13 项非法请求均在准入阶段被拒绝；合法创建、`3→5→3` 扩缩容、配置滚动和删除后 PVC 保留正常。metadata-only 更新不会重复校验历史 spec。
