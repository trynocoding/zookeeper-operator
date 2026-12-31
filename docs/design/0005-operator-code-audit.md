# ZooKeeper Operator 代码复核与运行模型

本文把前置的 ZooKeeper 约束、Operator 处理管线、设计约束对照、复核纠偏和预测规则整理成一份学习与排查手册。可与 [设计总览](0001-redesign.md)、[持久状态与恢复](0002-implementation-notes.md)、[多数派和滚动保护](0003-quorum-safety.md)、[准入证书](0004-webhook-certificates.md)及[运维与排障](../operations.md)配合阅读。

文中的代码路径基于当前仓库代码；最后一节记录了本次静态核对与执行过的检查。除特别说明外，所有结论均以当前实现为准。

---

## 1. 先记住 ZooKeeper 的硬约束

理解 Operator 之前，先把 ZooKeeper 当成下面几个事实的组合：

1. 写操作必须由 leader 排序，并复制到多数派后才提交。
2. 已提交成员表决定投票权；判断依据是 `/zookeeper/config`，不是 Pod 数量、Pod Ready 或 `spec.replicas`。
3. 多数派是 `quorum = floor(投票成员数 / 2) + 1`。
4. 一个进程“活着”或“Ready”不等于“已同步投票者”。已同步还要求它处于正常 ZAB 广播阶段、epoch 和当前 leader 一致、认的 leader 一致。
5. 加入成员：先启动新进程并让它与 leader 同步，再提交成员表。
6. 移除成员：先提交成员表，再停止进程。
7. 成员配置含版本号，版本号可作 reconfig 的 CAS 条件；配置错误或版本冲突时应重新观测。
8. `zoo.cfg` 是静态参数；动态成员配置由 ZooKeeper 自己维护和版本化，不能每次启动用模板覆盖。
9. 成员身份和事务数据在 PVC 里：`myid`、动态配置、快照、事务日志。PVC 丢失或归属不明不能直接伪装成旧成员。

### 1.1 三个必须分开的量

| 量 | 含义 | 代码中的对应 |
|---|---|---|
| `spec.replicas` | 用户希望最终有几个成员 | CR 字段 |
| StatefulSet 副本数 `cur` | Kubernetes 当前允许存在几个 Pod | `obs.sts.spec.replicas` |
| 已提交成员数 `count` | ZooKeeper 正式投票成员数 | `len(obs.config.members)` |

此外还有 `readyVoting`：已提交 voting participant 中，真正处于 serving 且与唯一 leader 同步的数量。只有它才能用于多数派和安全驱逐计算。

---

## 2. Operator 的处理管线

核心入口在 `internal/controller/cluster_controller.go`，执行顺序是：

```text
Reconcile
  ├─ 不存在：忽略
  ├─ 删除中：finalize
  ├─ 没有 finalizer：补上并快速重排
  ├─ paused：只更新状态条件，不观测、不调谐
  └─ 正常
       → ensureSuperUser
       → createServerJAAS
       → observe
       → plan（纯函数）
       → 升级进行中时推迟成员动作
       → checkpoint（只改 status）
       → prepareResources（Build / 存储 / PDB floor）
       → applyPlan（手动审批 / PDB 门禁 / ConfirmConfig / 扩容 PVC / 存储 / apply / rollout 触发）
       → executePlan（ZooKeeper reconfig / Pod 驱逐 / 状态结算）
       → 计算 status 与 conditions
       → 根据动作设置 requeue
```

对应函数：

- `internal/controller/cluster_controller.go:162` `reconcile`
- `internal/controller/cluster_controller.go:223` `prepareResources`
- `internal/controller/cluster_controller.go:288` `applyPlan`
- `internal/controller/cluster_controller.go:366` `executePlan`
- `internal/controller/cluster_controller.go:835` `observe`
- `internal/controller/membership.go:12` `plan`

### 2.1 计划和执行分开的原则

- `plan` 只读 `CR + observed`，不访问外部系统，不依赖上一轮内存。
- 检查点动作只写 `status`，不改变 K8s 或 ZooKeeper：
  - `SaveJoin`
  - `ClearJoin`
  - `SaveRecovery`
  - `ClearRecovery`
- 检查点使用乐观锁 patch；冲突交给 controller-runtime 重排。
- 一轮最多执行一个危险动作；其他都是观测、记录、等待。
- 资源渲染 `internal/build.Build` 是纯函数。

### 2.2 `plan` 的固定优先级

`plan` 按下列顺序返回第一个命中项（概括）：

1. STS 不存在且 `stopped` → `None`
2. STS 不存在且 `recoveryReplicas != 0` → `Resize(recoveryReplicas)`
3. STS 存在但 `current == 0` 且 `recoveryReplicas != 0` → `Resize(recoveryReplicas)`
4. `pendingJoin != 0` → 见后续加入分支
5. `cfg == nil` → `Wait`
6. `!expectedMembership` → `Wait`
7. `Stopped && !available` → 等待 quorum
8. `Stopped && recoveryReplicas == 0` → `SaveRecovery`
9. `Stopped && recoveryReplicas != 0`：
   - recovered count `!= expected` → 等待
   - 或恢复未满足 → 等待
   - 若版本匹配、`allServing`、leader 且已满足 → `Resize(0)`
10. 未停止但有恢复记录且恢复未满足 → 等待
11. 恢复已满足 → `ClearRecovery`
12. 不稳定的成员数或多余 Pod → 等待
13. `!allServing`（所有已提交成员都同步）→ 等待
14. `current < spec.replicas` → 若已有 `pendingJoin` 则走加入分支，否则 `SaveJoin(current+1)`
15. `current > spec.replicas` → `RemoveMember(current)`
16. 其他 → `None`

加入分支的关键判断：

```text
pendingJoin 存在时：
  在 config 中该 ID 已是 voting member：
      current == id 且 count == id 且 allServing → ClearJoin
      否则 → Wait
  不是成员：
      count == current-1 且 current == id：
          current < id 或 current > id → 等待/清理异常
      count == current-1 且 current < id：
          current == id → AddMember
      current < id：
          若 id == count+1：Resize(id)（先创建进程）
          否则等待
      current > count：
          Resize(id)
      其他：等待或清理
```

### 2.3 成员变更前的门禁顺序

`applyPlan` 的检查顺序很重要：

1. **Manual 升级审批**
   - 仅当 live StatefulSet 模板的 revision 与期望 revision 不同。
   - `planHash = sha256(CR UID + generation + desiredRevision + configHash)`。
   - CR 上必须有 `zookeeper.operator.io/approve-upgrade=<hash>`。
   - 不满足时停在 `WaitingForApproval`，不 apply 任何资源，也不执行 `ConfirmConfig` 或 PDB 门禁。

2. **PDB 门禁**
   - 只对 `Resize`、`Shrink`、`AddMember`、`RemoveMember` 且当前有运行中 STS 的情况生效。
   - 检查 live PDB：
     - 归属当前 CR
     - `spec.minAvailable` 不低于期望值
     - `pdb.status.observedGeneration == pdb.generation`（这里比较的是 PDB 自己的 generation，不是 CR 的）
     - `disruptionsAllowed == 0`
     - `disruptedPods` 为空
   - 不满足时：把计划降级成 `Wait`，副本数保持 `cur`，本轮会先 apply 新的 PDB。

3. **Shrink 之前调用 `ConfirmConfig`**
   - 向 `/.zookeeper-operator-membership` 写入当前配置版本，再重读 `/zookeeper/config` 检查版本未前进。
   - 这是一次 ZooKeeper 写事务，必须经过 quorum 提交。
   - 版本冲突/超时按 `ErrConflict` 或 `DeadlineExceeded` 处理：标记 `Reconfiguring` 并重新观测，不直接视为故障。

4. **扩容前 PVC 检查**
   - 对新增 ordinal 的每个卷模板检查同名 PVC：
     - 不存在：允许创建
     - 正在删除：失败
     - 存在但 `cluster-uid` 不是当前 CR UID：失败，不扩 STS
   - 失败时 `pendingJoin` 保留，StatefulSet 不扩。

5. **存储协调**
   - `stopped=true` 时直接跳过；
   - 遍历期望卷模板和活动 ordinal：
     - 缺失且属于新增 ordinal、模板容量增大、无恢复记录时可预创建；
     - 存在但容量不足：带 `resourceVersion` patch 扩容；
     - `FileSystemResizePending` / 未 Bound：`StorageReady=False`；
     - API 冲突：`StorageReady=Unknown`，快速重排。
   - 非冲突错误：operation Failed，并尝试收紧 PDB。

6. **所有权检查和 apply**
   - apply 前对全部期望对象检查 controller owner UID；同名但非本 CR 所有 → 不接管，直接失败。
   - 新建用 Create；已存在用 SSA，FieldOwner 为 `zookeeper-operator`。
   - StatefulSet 保留 live 的 `VolumeClaimTemplates`（该字段不可变）。
   - 首次 Create 后迁移 managedFields 到 SSA。

7. **apply 后的滚动触发**
   - 成员变更期间如果期望 revision 已在某个已提交 serving voter 上运行（`revisionHasServingVoter`），允许把它视为已知良好版本重新发布；否则 `keepRunningRevision` 保留运行中模板。
   - `canForceRollout`：plan 为 Wait、配置/成员预期一致、无多余 Pod，且存在可安全重启的 stale Pod。
   - 或稳定状态（plan None、count 与副本匹配、无活动成员操作）且 `needsRollout` 时触发 `Rollout`。

### 2.4 `executePlan` 动作与结果

| 动作 | 副作用 | operation | requeue |
|---|---|---|---|
| `Wait` | 无 | 保留活动操作；否则 `None/Planning` | 10s |
| `Resize` | StatefulSet 已在前一步 apply | 正常为 `ScaleUp/Scaling`；停机缩零为 `None/Scaling`（`resizeOperation`） | 2s |
| `Shrink` | StatefulSet 已在前一步 apply | `ScaleDown/Scaling` | 2s |
| `Bootstrap` | 已创建 StatefulSet | `None/Scaling`，等待 ensemble 形成 | 5s |
| `AddMember` | `reconfig -add`，成功后重读配置 | `ScaleUp/Reconfiguring` | 2s 或冲突后重观察 |
| `RemoveMember` | `reconfig -remove`，成功后重读配置 | `ScaleDown/Reconfiguring` | 2s 或冲突后重观察 |
| `Rollout` | 选 victim，Eviction 或带 UID Delete | `Upgrade/Rolling`，记录 Progress | 5s / PDB 拒绝 10s / 无 victim 结算 |
| 默认 `None` | stopped、未知配置、稳定结算 | 见下 | 5s / 10s / 稳定 30–60s |

默认分支：

```text
stopped 且 STS 副本数 != 0 或仍有 Pod：
    operation = None/Scaling, "scaling down to zero"
    requeue 5s

stopped 且已无 Pod：
    settleOperation
    若之前是 active，message = "cluster is stopped"

未停止但 cfg == nil：
    operation = None/Scaling, "waiting for a trustworthy ensemble configuration"
    requeue 10s

其他：
    若 operation 曾 active：
        Upgrade 时补 Progress=total/total
        deferredMembership 时 message = "membership change pending; operation settled"
        否则 message = "cluster is stable"
    settleOperation
    若刚变为 Completed，发 OperationCompleted 事件
    若 !available，requeue 10s

最后：
    StorageReady != True 且 requeue == 0 → requeue 10s
    未 stopped 且 requeue == 0 → 30~60s 抖动
```

---

## 3. 状态公式与预测规则

### 3.1 观测派生量

```text
cfgVersionHex = hex(cfg.version)
count         = len(cfg.members)
votingSize    = cfg 中 participant 数量
quorum        = floor(votingSize / 2) + 1

votingMember(id)      = id 在 cfg 中且角色为 participant
servingMember(pod)    = Pod Ready + 探测可达 + 处于广播/正常同步 + myid 匹配
servingVoter(pod)     = servingMember 且 votingMember
synchronizedWith(pod) = epoch 与 leader 一致且 leader_id 与 leader 成员一致
leaderPod             = 唯一一个 servingVoter 且角色为 leader 的 Pod（否则空）
readyVoting           = 所有 cfg 的投票成员中，对应 Pod 为 servingVoter 且与 leader 同步的数量
available             = cfg 非空 && leaderPod != "" && readyVoting >= quorum
allServing            = readyVoting == len(cfg.members) && leaderPod != ""
```

注意：

- `allServing` 要求**所有已提交成员**都同步；
- `available` 只要求多数派，因此可能同时出现 `Available=True` 但 `allServing=False`；
- `expectedMembership=true` 要求已提交成员的 ID、地址、端口和角色与 StatefulSet 的期望身份完全一致。

### 3.2 Conditions

| Condition | 公式 |
|---|---|
| `Available` | `available && !stopped && !recoveryPending`；原因 `QuorumFormed` / `QuorumNotFormed` / `Stopped` / `RecoveryPending` |
| `ConfigurationReady` | `(stopped && len(pods)==0) || (membershipReady && podsAtRevision)`；原因 `PodsAtRevision` / `MembershipUnknown` / `MembershipMismatch` / `RolloutPending` |
| `Progressing` | `observedGeneration != generation || operationActive || !configReady || storagePending` |
| `Degraded` | `op.Phase == Failed || (!stopped && quorumLost && !availableNow)`；`quorumLost` 来自之前 `Available=True` 或之前 `Degraded` 的原因是 `QuorumLost` |
| `StorageReady` | 由 `reconcileStorage` 设置；stopped 时移除；generation 改变后尚未观测时可为 `Unknown/PendingObservation` |
| `TopologyReady` | 未 stopped 且有 STS 时，统计有 `nodeName` 的不同节点数，`>= len(pods)` 且 `>= spec.replicas` 为 True |

### 3.3 任意命令的预测方法

执行命令前按顺序默算：

1. 命令是否改变 spec？spec 变才增加 generation；metadata/status 变不会增加。
2. 是否 paused / stopped / 删除中？
3. 当前 `cfg`、`count`、`votingSize`、`quorum` 是什么？
4. `readyVoting` 是否满足 quorum？`allServing` 是否成立？是否有唯一 leader？
5. `pendingJoin`、`recoveryReplicas`、`recoveryVersion` 是什么？
6. 按 2.2 的优先级选 plan。
7. 过 2.3 的门禁（PDB → Shrink Confirm → Manual → 扩容 PVC → 存储 → 所有权）。
8. 查 2.4 得到 operation 和 requeue。
9. 用 3.2 算 conditions。

### 3.4 典型命令结果速查

| 命令/场景 | 预测结果 |
|---|---|
| 创建合法 CR | 补 finalizer → 创建 superuser Secret → 无旧 PVC 时 `Bootstrap`，创建全部子资源；`Bootstrap` 后 5s 重排；quorum 形成后 `Available=True`，全部已提交成员同步且 Pod 在期望 revision 后 `ConfigurationReady=True` |
| 创建 `paused=true` CR | finalizer 仍会加上；随后只维护 `Progressing=True/ReconciliationPaused`；不观测 ZooKeeper、不创建业务资源 |
| 创建 `stopped=true` CR | 只准备 superuser Secret；不创建 STS/Service/ConfigMap；`Available=False/Stopped`，`ConfigurationReady=True`（无 Pod）；operation 结算为 `Completed`，message 为 `cluster is stopped` |
| 存在旧 selector PVC、无恢复记录、新建普通 CR | `checkBootstrapPVCs` 失败，要求显式恢复；不创建 STS/子资源；operation Failed |
| 同名对象非本 CR 所有 | 所有权检查失败，不接管、不覆盖；operation Failed |
| 3→5 | 第一轮 `SaveJoin(4)` 只写 status；下一轮 `Resize(4)` 前先把 PDB 提到 4 并等待 `disruptionsAllowed=0`；再扩 STS；zk-3 同步后才 `AddMember(4)`；配置包含 4 且全部 serving 后 `ClearJoin`；随后处理成员 5 |
| 5→3 | 先 `RemoveMember(5)`，PDB 门禁通过后 reconfig；再 `Shrink(4)` 前 `ConfirmConfig` 证明移除已提交；再缩 STS；随后移除 4、缩到 3 |
| 在 `pendingJoin=4` 时把 spec 改回 3 | `pendingJoin > count && > spec` → `ClearJoin`；之后若 `count == current-1 && allServing` → `Shrink(3)` |
| 扩容时新 ordinal 已有非本 CR PVC | `checkScaleUpPVCs` 失败；STS 不扩，`pendingJoin` 保留；需人工改 label 或删除卷 |
| 修改镜像/静态配置/JVM/资源/调度/日志 | 生成新静态 ConfigMap 和新 revision；STS 使用 `OnDelete`，不会自动动现有 Pod；下一轮进入 `Rollout`，逐个驱逐 follower，leader 最后 |
| 只改 `spec.replicas` 或动态 seed | 静态 `ConfigHash`/revision 不变，不触发滚动；只走成员变更 |
| `Manual` 模式修改模板 | 停在 `WaitingForApproval`，保存 `planHash`；不 apply 任何资源；Pod 重建继续用旧模板 |
| `Manual` 下加正确 `approve-upgrade=<hash>` | metadata-only 更新不增 generation；下一轮 hash 匹配后继续 apply/滚动 |
| `Manual` 下只改 replicas（模板未变） | 旧 WaitingForApproval 会在 `executePlan` 默认分支被结算为 Completed，消息 `membership change pending; operation settled`；下一轮成员变更继续，不需要新的升级审批 |
| 升级中第一个新 Pod 起不来 | 已替换一个旧 Pod 后，剩余 `readyVoting` 通常不再有多余值；不会继续驱逐；operation 记录等待 quorum headroom 的消息 |
| 坏镜像后改回旧镜像，且旧 revision 仍在 serving voter 上 | `revisionHasServingVoter(old)=true`，允许发布旧模板；失败的 stale Pod 可带 UID precondition 定向 Delete，前提满足 quorum 条件 |
| 坏镜像把所有 Pod 都滚完后改回旧镜像 | 旧 revision 已无 serving voter，`keepRunningRevision` 保留 live 坏模板；不会自动发布旧模板，需要人工介入 |
| 无 quorum 余量时滚动 | 默认等待；加 `zookeeper.operator.io/allow-downtime-restart=true` 才可绕过 PDB 直接 Delete（仍需满足 Manual 审批） |
| `paused=true` | 只更新 Progressing 条件；不观测 ZooKeeper；无周期重排；已有 Pod 和 STS 继续运行 |
| 暂停期间删除 CR | 删除判断在 paused 之前，仍执行 finalize：删 STS、按回收策略处理 PVC、移除 finalizer |
| `stopped=true` | 等成员过渡完成和 available；`SaveRecovery` 记录成员数/版本；`Resize(0)`；PVC 保留；ConfigMap 标注 `recovery-required`；最终无 Pod 后结算 |
| 停机后修改 spec.replicas 再恢复 | 必须先按 `recoveryReplicas` 起原成员，等版本、成员数、全部同步票和 leader 满足，`ClearRecovery` 后才处理新目标 |
| 删除恢复记录中的任一 PVC 后恢复 | `checkBootstrapPVCs` 失败，不启动空集群 |
| 删除 CR | finalize：带 UID 删 STS 并等待消失 → 校验 PVC 归属 → 只删 `reclaimPolicy=Delete` 的 PVC → 删除 discovery ConfigMap → 移除 finalizer |
| 增大 PVC 容量 | webhook 对 ordinal 0 做 dry-run 校验；controller patch 活动 PVC；等待 Bound、容量达标、文件系统扩容完成；`StorageReady` 更新；不重启 Pod |
| 删除活动 PVC | 普通扩容路径不会补建；`StorageReady=False/WaitingForCapacity`；恢复记录中的卷会直接阻塞恢复 |
| 客户端认证 Secret 缺失/不合法 | `ensureServerJAAS` 失败；已有 STS 时先收紧 PDB；operation Failed；旧 Pod 继续用旧配置 |
| 修改 superuser Secret | STS 已存在时拒绝自动重建/替换；operation Failed；旧 Pod 继续运行 |
| clientTLS 校验失败或 CA 变化 | observe 失败，不进入 plan/apply；不会发布新模板 |
| Console API 查询 | Basic Auth 合法且 namespace 在范围内：200；未认证 401；凭据文件问题 503；非范围 namespace 403；非 GET 405；不存在 404；路径不规范 404；限流 429；读取超时/失败 503 |
| Helm 证书命令 | `bootstrap` 生成或补签 leaf，不覆盖有效 leaf；`inject-ca` 只补空 caBundle 或验证非空信任；`renew` 不创建 Secret；策略变更只影响后续新证书；`new-root` 只写目录不写集群 |

---

## 4. 设计约束与代码落点

| 设计约束 | 代码落点 | 结论 |
|---|---|---|
| 扩容先记录 `pendingJoin`，再扩 STS；同步后 AddMember；确认后 ClearJoin | `membership.go:12`、`cluster_controller.go` checkpoint、`executePlan` | 已落实 |
| 缩容先 RemoveMember，再 ConfirmConfig 证明提交，再缩 STS | `plan` 的 `count == current-1 && allServing → Shrink`；`applyPlan` 的 `ConfirmConfig`；`ensemble/client.go` | 已落实 |
| reconfig 以 `/zookeeper/config` version 作 CAS | `ensemble/client.go` `AddMember`/`RemoveMember`/`reconfig` | 已落实 |
| `/zookeeper/config` 是成员真相；不匹配就等待 | `expectedMembership`、`ParseConfig`、`observe` | 已落实 |
| 用 AdminServer/4lw 判断同步和角色 | `observe.go` 的 member 状态探测和 `leaderPod` | 已落实 |
| `readyVoting` 作为多数派依据 | `status.go`、`disruptionFloor` | 已落实 |
| PDB 按同步投票者余量计算并作为成员变更门禁 | `observe.go` `disruptionFloor`；`applyPlan` `membershipDisruptionsBlocked` | 已落实 |
| 成员变更期间保持运行模板，避免发布未验证 revision | `prepareResources` 的 `keepRunningRevision` 与 `revisionHasServingVoter` | 已落实 |
| 滚动 follower 优先、leader 最后，stale Pod 需满足安全前提 | `chooseRolloutVictim`、`stalePodRestartable`、`safeStalePod` | 已落实 |
| Manual 审批绑定 UID、generation、revision、config hash | `planHash` 与 `applyPlan` manual 分支 | 已落实 |
| 停机记录成员数/版本；恢复先还原原成员 | `plan` 的 recovery 分支、`recoverySatisfied`、`checkBootstrapPVCs`、init 容器 | 已落实 |
| 动态配置和静态配置分离；静态变化才滚动 | `build/config.go`、`ConfigHash`、`RevisionAnnotation`、init 容器 | 已落实 |
| PVC 不缩容；在线扩容不动 STS 模板；新 ordinal 预建目标容量 PVC | `storage.go`、webhook `checkExpansion`、apply 保留 live templates | 已落实 |
| 删除顺序与 PVC 回收策略、PVC 归属检查 | `finalizer.go`、`pvcBelongsTo` | 已落实 |
| 不接管非自有对象；SSA 只操作自有对象 | `ownership.go`、`apply` | 已落实 |
| 准入校验、不可变字段、配置/JVM 安全覆盖 | `internal/webhook/v1alpha1`、`RenderZooCfg` | 已落实 |
| 认证/TLS 凭据不可变并与运行模板 hash 绑定 | `client_auth.go`、`client_tls.go`、`build/client_auth.go`、`build/client_tls.go` | 已落实 |
| 证书生命周期独立；不换根、不覆盖非空信任 | `internal/webhookcert` 及 Helm Hook/CronJob | 已落实 |
| Console API 只读、Basic Auth、单 namespace、限流 | `internal/api` | 已落实 |

---

## 5. 讲解纠偏与实现边界

以下内容是对早期口头讲解的收紧，也是排障时容易误判的地方。

### 5.1 Manual 等待期间改 replicas 的两种结果

- 同时改了模板/镜像/静态配置：live revision 与 desired revision 不同，`applyPlan` 停 `WaitingForApproval`，成员动作被推迟。
- 只改 `spec.replicas`：template revision 不变，manual 判断跳过；`executePlan` 默认分支把旧 `WaitingForApproval` 结算为 `Completed`，消息 `membership change pending; operation settled`；下一轮继续扩缩容。

因此不能简单说“WaitingForApproval 期间任何扩缩容都会被挡住”；准确说是**只要模板 revision 仍有差异，审批就挡住 apply；不改变模板的规格变化没有待审批升级，会被放行并结算旧操作。**

### 5.2 PDB 门禁使用的 generation

在 `membershipDisruptionsBlocked` 中比较的是：

```text
pdb.Status.ObservedGeneration == pdb.Generation
```

即 PDB 对象自己的 generation，不是 CR 的 generation。还要求 live PDB 归属当前 CR、`minAvailable` 不低于期望、`disruptionsAllowed == 0`、`disruptedPods` 为空。

### 5.3 `status.operation` 不是决策真相，但会作为门禁输入

`plan` 不读取 `status.operation`；但 `reconcile` 和 `applyPlan` 使用：

- `upgradeOperationActive`
- `membershipOperationActive`
- `shouldPrioritizeMembership`
- `operationActive`（用于 `Progressing`）

所以它的定位是“观测/审计状态 + 部分门禁输入”，不是成员关系或配置来源。

### 5.4 错误路径的 PDB 收紧

当前实现会在以下失败路径先尝试调用 `tightenDisruptionBudget`，再记录失败：

- 观测前的硬错误：`ensureSuperUser`/`observe` 失败 → `failBeforeObservation`，先用 `observedForProtection` 读取 STS/Pod 并计算保守 floor；读取失败会与原始错误合并，配置未知时按未验证 quorum 下限（含 `+1`）计算；
- `ensureServerJAAS` 失败；
- `build.Build` 失败（例如 legacy CR 绕过 webhook 后有非法配置）；
- `keepRunningRevision` 失败；
- 成员变更 PDB 门禁读取失败；
- `ConfirmConfig` 返回非可重试错误；
- `checkScaleUpPVCs` 失败；
- `reconcileStorage` 返回错误（冲突时也会尝试收紧）；
- `apply` 失败。

`failWithProtection`（`cluster_controller.go`）统一处理其中的构建/门禁/apply 等路径：只在 `obs.sts != nil && statefulReplicas(obs.sts) > 0` 时调用 `tightenDisruptionBudget`，并把 PDB 收紧错误与原始错误合并返回。`executePlan` 中的 AddMember/RemoveMember/驱逐失败通过 `failWithStatusProtection` 在写 status 前再次按当前 floor 收紧 PDB。

ZooKeeper 连接/读配置/成员状态探测失败属于“软观测失败”：`observe` 返回带 `ensembleErr` 的结果，后续 `cfg=nil` 使 `disruptionFloor` 进入未验证 quorum 分支（含 `+1`），仍会通过 `prepareResources` 收紧 PDB。

### 5.5 Failed 操作可能被后续 Wait 覆盖

`executePlan` 的 `actionWait` 使用 `waitOperation`：

- 当前操作若是 `Failed`，`operationActive` 为 false；
- `waitOperation` 会启动一个 `None/Planning` 操作，覆盖旧的 Failed。

因此 Failed 状态不是独立、永久粘性的布尔位；`Degraded` 也按 conditions 公式重新计算。稳定路径上的 `settleOperation` 只是其中一种转换。

### 5.6 停机时的 operation 标签

停机计划返回 `Resize(0)`（`actionResize`），`executePlan` 通过 `resizeOperation` 区分：

```text
stopped && stsReplicas == 0 → Type=None, Phase=Scaling, message="scaling down to zero"
否则                          → Type=ScaleUp, Phase=Scaling, "waiting for StatefulSet to reach N replicas"
```

下一轮无 Pod 后由默认分支转为 `Completed` 和 `"cluster is stopped"`，不再出现停机中间态标成 ScaleUp 的展示问题。

### 5.7 恢复卷布局无法仅靠代码重建

`checkBootstrapPVCs` 能检查：

- selector 匹配 PVC 的归属；
- 当前 CR 期望的卷名（`data`，以及存在 `transactionLog` 时的 `datalog`）在 `0..recoveryReplicas-1` 上存在、属于当前 CR UID、不在删除中。

它不能推断已删除 CR 的原始存储布局。若旧集群有 `datalog` 而新 CR 未声明，代码不会主动要求；保留原始 CR 清单与存储布局一致仍是操作流程责任，见 [恢复文档](../recovery.md)。

### 5.8 硬观测错误保留已观测 status

`ensureSuperUser` 或 `observe` 返回硬错误时，当前调用 `failBeforeObservation`，不再用 `&observed{}` 覆盖状态：

1. `observedForProtection` 只读取 STS/Pod（不拨号 ZooKeeper），用于计算保守 PDB floor；读取失败会与原始错误合并，配置未知时 floor 按未验证 quorum 加 `+1`；
2. 若存在运行中的 STS，先 `tightenDisruptionBudget`（见 5.4）；
3. `updateFailureStatus` / `statusAfterObservationFailure`：
   - 保留上次成功观测的 `members`、`leader`、`readyReplicas`、`replicas`、`quorum`；从未成功观测时 `quorum` 保持 0，不从 `spec.replicas` 回填；
   - 更新 `ObservedGeneration` 和 `status.selector`；
   - operation 置为 Failed；
   - `Available=False / ObservationFailed`、`Progressing=True / ObservationFailed`、`Degraded=True / OperationFailed`；
   - `StorageReady` 按 `markUnobservedStorage` 处理；`ConfigurationReady`、`TopologyReady` 只在条件代际等于当前 generation 时保留，代际落后时置为 `Unknown / ObservationFailed`。

因此硬观测错误不会再把状态清成空集群；但不要把 `Available=False / ObservationFailed` 当成 ZooKeeper 已失去 quorum，它表示 Operator 当前无法完成观测。

### 5.9 `keepRunningRevision` 的触发范围

仅当 `obs.sts != nil && (plan.kind != None || stopped)` 且不是“回滚且未停止”时调用。稳定路径（plan None、未停止）不调用；此时若静态 ConfigMap 被删除，`Build` 会生成期望静态 ConfigMap并由正常 apply 重建。

### 5.10 Manual 审批与 Shrink 的确认顺序

`applyPlan` 顺序是：

```text
Manual 审批检查 → 成员 PDB 门禁 → Shrink 的 ConfirmConfig → 扩容 PVC 检查 → 存储 → apply
```

Manual 审批在第一项执行：只要 live StatefulSet 模板的 revision 与期望 revision 不同且尚未批准，就在执行 `ConfirmConfig`、PDB 门禁和任何资源 apply 之前停在 `WaitingForApproval`。因此在“已有待缩容状态（`count == current-1`）、同时修改模板、Manual 策略”的组合下，审批等待期间不会向 ZooKeeper 写入确认 znode，也不会 apply 资源或修改运行模板；新增测试 `TestManualApprovalBlocksShrinkConfirmation` 固定该顺序。

---

## 6. 复核范围与验证

本次核对直接阅读了以下代码与测试：

- `internal/controller/`: `cluster_controller.go`、`membership.go`、`observe.go`、`status.go`、`storage.go`、`finalizer.go`、`ownership.go`、`client_auth.go`、`client_tls.go`、`metrics.go` 及对应 `*_test.go`
- `internal/build/`: `resources.go`、`statefulset.go`、`config.go`、`client_auth.go`、`client_tls.go`、`names.go`、`labels.go`、探针/配置渲染代码及测试
- `internal/ensemble/`: `client.go`、`protocol_test.go`、`sasl_test.go`
- `internal/webhook/v1alpha1/`
- `internal/webhookcert/`
- `internal/api/`
- `cmd/main.go`、`cmd/certtool/`
- `docs/design/`、`docs/operations.md`、`docs/recovery.md`、`docs/configuration.md`

执行的检查：

```text
go test ./internal/...
```

结果：`internal/api`、`internal/build`、`internal/controller`、`internal/ensemble`、`internal/webhook/v1alpha1`、`internal/webhookcert` 全部通过；`internal/version` 无测试文件。未执行 kind/Helm/e2e 集群测试。

本次修复新增并运行了单元测试：

```text
go test ./internal/controller -run 'TestFailWithProtectionRaisesDisruptionBudget|TestManualApprovalBlocksShrinkConfirmation|TestResizeOperationLabelsStopWithoutScaleUp|TestFailureStatusPreservesObservedFields|TestDisruptionFloorWithoutCommittedConfiguration' -v
```

结果通过。这些测试覆盖：`failWithProtection` 在失败时把 PDB `minAvailable` 提升到计算出的 floor；Manual 审批阻止 `ConfirmConfig`；停机缩零的 operation 标签；失败状态保留观测字段并处理条件代际；未知配置时的未验证 quorum floor。当前环境未设置 `KUBEBUILDER_ASSETS`，需要 Kubernetes API server 的环境测试会被跳过。

### 6.1 推荐的代码阅读顺序

1. `api/v1alpha1/zookeepercluster_types.go`：输入字段、status、operation、conditions
2. `internal/controller/cluster_controller.go`：`Reconcile` → `reconcile` → `prepareResources` → `applyPlan` → `executePlan`
3. `internal/controller/membership.go`：完整 `plan` 状态机
4. `internal/controller/observe.go`：`observed` 字段、`readyVoting`、`disruptionFloor`、`chooseRolloutVictim`
5. `internal/controller/status.go`：conditions 与 operation 结算
6. `internal/build/config.go` + `statefulset.go`：静态/动态配置和 init 容器
7. `internal/ensemble/client.go`：`Config`、`Status`、`reconfig`、`ConfirmConfig`
8. `internal/controller/storage.go`、`finalizer.go`、`ownership.go`
9. `internal/webhook/v1alpha1/`、`internal/webhookcert/`、`internal/api/`

### 6.2 修复记录与后续改进项

复核后已修复的项：

1. **硬观测错误保留已观测 status**：`failBeforeObservation` + `statusAfterObservationFailure`（见 5.8）。
2. **错误路径补齐 PDB 收紧**：`failWithProtection` 已用于 `build.Build`、`checkScaleUpPVCs`、`checkBootstrapPVCs`、`apply`、成员门禁、`ConfirmConfig`、`keepRunningRevision` 等路径；新增 `TestFailWithProtectionRaisesDisruptionBudget`。`observedForProtection` 读取失败不再被静默忽略。
3. **区分 `Resize(0)` 的 operation 展示语义**：`resizeOperation` 在停机缩零时标记 `None/Scaling`。
4. **未知 quorum 的 floor 补齐 `+1`**：`disruptionFloor` 在 `obs.config == nil` 时按未验证 quorum 取 `max(current, pods) + unownedPods + 1`，与 0003 §3 契约和 headroom<0 分支一致；新增 `TestDisruptionFloorWithoutCommittedConfiguration`。
5. **失败状态代际一致**：`statusAfterObservationFailure` 不再从 `spec.replicas` 回填 `quorum`；`ConfigurationReady`/`TopologyReady` 仅在条件代际等于当前 generation 时保留，否则置为 `Unknown / ObservationFailed`；测试覆盖同代保留与换代失效。
6. **Manual 审批前移到 `ConfirmConfig` 之前**：`applyPlan` 的第一项检查即 Manual 审批，等待审批期间无 ZooKeeper 副作用；新增 `TestManualApprovalBlocksShrinkConfirmation`。

仍可按需跟进的项（不是当前主流程阻塞）：

1. **恢复流程继续保留“原卷布局需人工确认”的运维约束**，在文档和事件中提示可能的 `datalog` 缺失风险。

> 本文档随本次修复同步更新；后续若再调整上述行为，应更新对应章节及测试。
