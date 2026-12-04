# 实现说明：从设计到可运行

> 基线实现：`4d137126eeb2b32cea1213ac1537a9786b51e2e3`
> 三节点复核：2026-12-02
> 修复目标见[安全契约](0003-quorum-safety.md)

这份文档记录实现过程中**必须知道**的 ZooKeeper 行为、踩过的坑，以及为什么代码长成现在这样。设计意图见 [`0001-redesign.md`](0001-redesign.md)。

---

## 1. 静态配置必须放在可写卷上

ZooKeeper 3.5+ 的动态重配置并不是“只读 `dynamicConfigFile` 指向的文件”这么简单：

- `QuorumPeer` 的 `configFilename` 是**静态 `zoo.cfg` 的路径**；
- 收到 reconfig 后，它会在静态配置**同目录**写 `zoo.cfg.dynamic.next` / `zoo.cfg.dynamic.<version>`；
- 还会调用 `editStaticConfig` 把静态文件里的 `dynamicConfigFile=` 改成版本化文件路径。

所以如果把 `zoo.cfg` 以只读 ConfigMap 挂到 `/config`，第一次 reconfig 就会报：

```
java.io.FileNotFoundException: /config/zoo.cfg.dynamic.next.tmp (Read-only file system)
```

### 实现

init 容器把静态配置复制到 PVC 的 `/data/conf`，主容器用 `zkServer.sh --config /data/conf start-foreground`。这样：

- 静态配置、动态配置、版本化文件都在 PVC 上；
- Pod 重启后 ZooKeeper 自己改写的 `dynamicConfigFile` 指针不会丢；
- 配置升级时 init 容器只更新静态键，保留 ZooKeeper 写下的动态指针。

关键代码：`internal/build/statefulset.go` 的 init 脚本。

### 复用 PVC 的坑

缩容时被移除的成员，其 PVC 上的动态配置会在 reconfig 过程中**删掉自己**。重新扩容复用该 PVC 时，如果直接启动就会：

```
java.lang.RuntimeException: My id 4 not in the peer list
```

init 容器因此要检查**静态配置实际指向的那个动态文件**（不一定是 `/data/zoo.cfg.dynamic`，可能是 `zoo.cfg.dynamic.<version>`）是否包含 `server.${MYID}=`；不包含就用当前 seed 重置静态/动态配置。这是“缩容后再扩容”必须处理的边界。

---

## 2. 为什么 PodManagementPolicy 是 Parallel

最初使用 `OrderedReady`，3 节点首次创建会死锁：

- Pod 0 用 3 成员 seed 启动；
- 3 成员的 quorum 是 2，Pod 0 单独无法选出 leader，readiness 永远 false；
- `OrderedReady` 不会创建 Pod 1，quorum 永远凑不齐。

`Parallel` 让所有 Pod 同时启动，3 个节点可以立即完成选举。扩缩容由 operator 的 planner 控制，不依赖 STS 的 Ordered 语义。

> 备选方案是“首节点单成员 bootstrap，再逐个 add”，但对 1→2 的 quorum 跳变仍然不友好，最终选择更简单的 Parallel。

---

## 3. 调谐中的两个写入点

`reconcile` 的顺序：

1. 读取 CR、确保 superuser Secret；
2. 观察 STS / Pod / `/zookeeper/config` / AdminServer；
3. `plan` 决定 ZooKeeper 动作以及本轮的 StatefulSet 目标副本数；
4. 纯函数 `build` 生成 ConfigMap / Service / PDB / Discovery / STS；
5. SSA apply（ConfigMap 先，STS 最后）；
6. 执行成员变更，或在 planner 返回 `None` 时检查滚动并删除 Pod；
7. 更新 status。

副本数可在第 5 步改变，滚动删除仍可在第 6 步发生，因此一次调谐可能同时触发 StatefulSet 缩容和另一 Pod 重启。基线的 `status.operation` 记录进度，恢复依赖重新观测，缺少版本化的操作记录。

---

## 4. 成员变更的顺序

扩容（N → N+1）：

1. `IncrementalReconfig(joining=[server.N+1], version=v)`；
2. 等 ConfigMap 更新（seed 包含新成员）；
3. STS 副本 +1；
4. 新 Pod 启动并加入；
5. 重复直到目标副本数。

缩容（N → N-1）：

1. `IncrementalReconfig(leaving=[server.N], version=v)`；
2. STS 副本 -1；
3. 被移除的 Pod 退出，PVC 保留。

基线 planner 用成员数量和 StatefulSet 的期望副本数推进。两个数相同时，即使刚创建的 Pod 尚未同步，也可能开始下一名。ZooKeeper 3.9.7 会检查新配置能否形成已同步多数派，因此 `1→2` 会卡在第一步。[ZooKeeper 服务端校验](https://github.com/apache/zookeeper/blob/0cc8919035e246f6a6e3ebb4ef1df15c4243bce7/zookeeper-server/src/main/java/org/apache/zookeeper/server/PrepRequestProcessor.java#L519-L536)

---

## 5. Superuser digest 与 reconfig 权限

`reconfigEnabled=true` 只是打开了功能，不代表任何人可写。operator 需要一个能通过 ACL 的身份：

- 每个集群自动创建 `<name>-superuser` Secret（`username`/`password`）；
- JVM 参数注入 `-Dzookeeper.DigestAuthenticationProvider.superDigest=super:<sha1-base64>`；
- Go 客户端 `AddAuth("digest", "super:<password>")` 后执行 reconfig。

基线生成的 Secret 由 CR 拥有。Secret 删除事件本身不会调度该 CR。后续因其他事件触发调谐时，controller 会生成新 Secret 并改变目标 revision。轮换期间的权限和版本过渡需要独立约束。

---

## 6. AdminServer 返回的是 JSON

ZooKeeper 3.8/3.9 的 `/commands/srvr` 默认返回：

```json
{
  "server_stats": {
    "server_state": "follower"
  }
}
```

不是旧版的 `Mode: follower` 文本。因此：

- readiness 探针用 `grep '"server_state": "..."'`；
- operator 的 Ensemble 客户端解析 `server_stats.server_state`；
- 如果用户关闭 AdminServer，客户端回退到 4lw `srvr`（要求白名单保留 `srvr`）。

`/commands/ruok` 在 3.8/3.9 也返回 JSON（`{"error": null}`），liveness 探针据此判断。

---

## 7. revision hash 必须包含 config hash

最初 `revisionHash` 排除了 `config-hash` 注解，导致“只改 `zoo.cfg`”时：

- ConfigMap 变了；
- STS 模板的 `config-hash` 注解变了；
- 但 `revision` 注解没变；
- `needsRollout` 只看 revision，于是永远不滚动。

修复：先写 `config-hash`，再计算 revision（只排除 revision 自身），并且 `needsRollout` 同时比较两个注解。

---

## 8. 滚动升级的 quorum 门禁

`chooseRolloutVictim` 的规则：

- 所有 Pod 必须 Ready，否则等待（避免“修一个坏节点”变成“升级卡死”）；
- `len(members) > 2` 时要求 `ready - 1 >= quorum`，其中 `ready` 数的是标签匹配的 Pod，因此 Ready 非投票者会被计入；
- follower/observer 优先，leader 最后；
- 单节点 / 双节点是特例：没有 quorum 富余，允许重启（承认短暂不可用）。

StatefulSet 使用 `OnDelete`。缺失 Pod 会从已发布的模板重建。基线先更新模板和 ConfigMap，再检查手动审批，因此独立驱逐可使新版本提前生效。

---

## 9. 数据保留

- `storage.data.reclaimPolicy` 默认 `Retain`；
- 删除 CR 时 finalizer：
  1. 按名称删除 StatefulSet，基线缺少 controller UID 校验；
  2. 等待 Pod 消失；
  3. 按标签及名称前缀套用回收策略，基线无法确认 PVC 属于哪次 CR 创建；
  4. 删除 discovery ConfigMap；
  5. 移除 finalizer。
- 缩容**不删 PVC**；重新扩容会复用。需要清理时由用户显式删除。

---

## 10. 三节点复核

2026-12-02 在 `wk-research` 上测试基线提交。Kubernetes 为 `v1.37.1`，ZooKeeper 为 `3.9.7`。基线的三个投票者分别在 `master`、`worker1`、`worker2`。故障只注入独立的 `zkaudit-4d13712` 命名空间。

| 实测场景 | 观测 |
|---|---|
| `1→2` 与阻塞的 `3→5` | `1→2` 被服务端拒绝，旧成员仍可写入。另一次第 4 个 Pod 仍 Pending 时，第 5 个成员已提交。 |
| `3→0→1` | 唯一启动的 Pod 保留旧三成员配置，无法提供服务。按原三成员恢复后可以读回停机前数据，三个 PVC 的 UID 保持。 |
| 删除同名 CR、强制 SSA | 所有者为另一个对象的零副本 StatefulSet 被删除。另一个无主 ConfigMap 被覆盖并接管。 |
| 缩容和配置修改同时提交 | `ports-2` 因缩容被删，`ports-0` 因滚动被删，两个删除发生于同一秒。 |
| 投票者与 PDB | Ready 非投票 Pod 被算进滚动余量，重启投票者后重新选举。另一实验中 StatefulSet 仍有五成员，PDB 已允许驱逐三名。 |
| 手动升级与 AdminServer | 无审批时 Eviction 重建使用新配置。修改 AdminServer 端口后，旧 Pod 正常服务，但控制器在目标端口探测失败。 |
| 状态和准入 | 同一代观测到 `Degraded=True/QuorumLost` 后变为 `False/Healthy`，而 `Available` 仍为 False。CR 接纳卷大小修改，StatefulSet 拒绝卷模板变更。 |
| Secret 与 RBAC | 健康 CR 的 Secret 被删除后，观察 15 秒仍未重建。显式触发 CR 事件后才重建。命名空间外的 Secret 写删权限用授权查询确认。 |

健康路径完成 `3→5→3`，缩下来的 PVC 保留。覆盖扩缩容和随后滚动的 90 秒客户端采样有 89 次成功写入和一次连接关闭。这里的记录描述基线行为，修复版本的验收目标见[三节点回归验收](0003-quorum-safety.md#5-三节点回归验收)。
