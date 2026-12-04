#### 项目通用约束（适用于本仓库所有 Go 代码）

本仓库是 ZooKeeper Kubernetes Operator（Go 1.27，controller-runtime 0.22）。`docs/design/0003-quorum-safety.md` 是仲裁、成员变更、滚动和资源归属的规范性契约；改动与契约冲突时必须报告，并指出冲突的章节。

- `spec` 只读：控制器不得把默认值或规范化结果写回 `zk.Spec`。默认值由 CRD schema/admission 负责，状态只通过 `Status().Patch` 更新。
- Reconcile 必须可重入、可在任意步骤崩溃后恢复。不得依赖上一轮的内存状态，也不得假设一个操作会在一轮内完成。
- 涉及 quorum 的 Kubernetes 写操作前，必须重新读取 live 对象并校验 controller UID/所有权。未确认所有权的同名对象不得用 `ForceOwnership` 接管。
- Pod/PVC 删除必须带 UID 前置条件。缩容不得删除 PVC；PVC 删除必须有可验证的 CR 归属记录。
- 纯决策函数（`plan`、`computeStatus` 等）不得发起 API 调用或 I/O，不得修改入参。
- 可恢复的等待应返回 `RequeueAfter` 并更新条件，不要用 error 触发指数退避。真正的失败要记录到 `status.operation`/condition。
- 日志和事件中不得出现 Secret、密码、superuser digest、token 等凭据。

#### 控制器与 Quorum 专项规则（最高优先级）

- 计算投票多数派时只能使用已提交配置 `obs.config.Members` 中的 `participant`：`quorum = floor(committedParticipants/2) + 1`。禁止用 Ready Pod 数、StatefulSet 副本数、节点数，或包含 observer/non-voter 的计数代替。Ready 不等于投票成员，follower 角色也不等于已同步。
- 同一 CR 同一时刻只允许一个运维动作。`status.operation` 活跃、`PendingJoin`/`RecoveryReplicas` 非零、成员数与 StatefulSet 目标不一致、或存在待退出 Pod 时，不得启动新的扩容、缩容或滚动。
- 扩容顺序必须是：记录目标 ordinal 和旧配置 version → 启动新 Pod → 证明加入者已连接并同步 → 以旧 version 提交加入 → 确认新配置和新成员生效 → 再处理下一名。不得先改副本数再 reconfig，也不得跳过同步证明。
- 缩容顺序必须是：确认即将删除的最高 ordinal 与计划一致 → 校验旧/新集合仍有投票多数派 → 提交移除 → 用一次 quorum 写确认新配置生效 → 再缩 StatefulSet → 确认 Pod 退出。缩容过程中不得并行滚动。
- 停止/恢复必须使用已提交成员集合和记录的 `RecoveryReplicas`/`RecoveryVersion`。缺少可信恢复记录时保持停机并报告原因，不得按新 spec 猜测启动。
- `1→2` 扩容时，第二个进程必须在提交前完成加入准备；普通读、`sync` 或固定 sleep 不能证明 quorum 写已提交。
- 滚动只选归属已确认的投票成员，follower 优先、leader 最后。每替换一个 Pod 都要验证替代 Pod 的 UID、revision、Ready 和与 leader 的同步，再继续。移除 victim 后仍须满足当前已提交配置的多数派；无余量时必须等待。
- PDB 下限必须由当前已提交多数派推导，只能收紧不能放宽。操作过渡期使用保守值，状态未知时停止主动滚动/缩容。Operator 驱逐健康 Pod 必须走 Eviction API，并处理预算拒绝（429）。
- `Available` 只能由可证实的 leader 和投票多数派计算；`Degraded` 必须保持到故障恢复或被显式替换；`ConfigurationReady` 要求该代所有预期成员完成加载和健康检查。更新 condition 时必须设置 `observedGeneration`。
- `apply` 前必须对每个对象调用 `checkOwnership`；live 对象控制器 UID 不匹配时返回冲突，不得覆盖。SSA 固定 field manager，先 ConfigMap 后 StatefulSet；不得跳过所有权校验直接 `ForceOwnership`。
- 发现 ConfigMap、同名 StatefulSet、PVC、Secret 的接管必须是显式操作；不得按名称、标签前缀或历史卷推断归属。
- 所有 ensemble/API 调用必须带 `ctx` 和超时；长操作必须可取消。修改 `plan`、rollout、status、ownership 时，测试必须覆盖 1→2、3→5 阻塞第 4 个、缩容、Ready 非投票者、断点恢复、同名对象冲突和 PVC UID。