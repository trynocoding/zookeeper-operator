# 实现说明：从设计到可运行

> 状态：Implemented (MVP)  
> 对应版本：v0.1  
> 日期：2026-12-01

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

## 3. 一个 reconcile 只做一个危险动作

`reconcile` 的顺序：

1. 读取 CR、确保 superuser Secret；
2. 观察 STS / Pod / `/zookeeper/config` / AdminServer；
3. 纯函数 `plan` 决定 `AddMember` / `RemoveMember` / `Scale` / `RestartPod` / `Wait`；
4. 纯函数 `build` 生成 ConfigMap / Service / PDB / Discovery / STS；
5. SSA apply（ConfigMap 先，STS 最后）；
6. 执行一个动作；
7. 更新 status。

这样 operator 重启后只需要重新观察即可继续，不需要内存状态机；`status.operation` 只是给人看的进度，不是控制输入。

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

**为什么一次只 ±1**：N=3 → 5 如果一次加两个，配置 quorum 会瞬间从 2 变成 3，而新成员尚未同步；逐成员变更把“不可用窗口”压到最小。planner 每次 reconfig 前都重新计算 `alive - quorum`。

---

## 5. Superuser digest 与 reconfig 权限

`reconfigEnabled=true` 只是打开了功能，不代表任何人可写。operator 需要一个能通过 ACL 的身份：

- 每个集群自动创建 `<name>-superuser` Secret（`username`/`password`）；
- JVM 参数注入 `-Dzookeeper.DigestAuthenticationProvider.superDigest=super:<sha1-base64>`；
- Go 客户端 `AddAuth("digest", "super:<password>")` 后执行 reconfig。

没有使用 `skipACL=yes`。Secret 由 CR 拥有；如果被删除，operator 会重建并触发滚动（digest 变了）。

---

## 6. AdminServer 返回的是 JSON

ZooKeeper 3.9 的 `/commands/srvr` 默认返回：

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

`/commands/ruok` 在 3.9 也返回 JSON（`{"error": null}`），liveness 探针据此判断。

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
- `len(members) > 2` 时要求 `ready - 1 >= quorum`；
- follower/observer 优先，leader 最后；
- 单节点 / 双节点是特例：没有 quorum 富余，允许重启（承认短暂不可用）。

STS 使用 `OnDelete`，所以 operator 不删 Pod 时，STS 控制器不会自己滚动。

---

## 9. 数据保留

- `storage.data.reclaimPolicy` 默认 `Retain`；
- 删除 CR 时 finalizer：
  1. 删除 STS；
  2. 等待 Pod 消失；
  3. 按卷策略删除 PVC（`data-` / `datalog-` 前缀分别判断）；
  4. 删除 discovery ConfigMap；
  5. 移除 finalizer。
- 缩容**不删 PVC**；重新扩容会复用。需要清理时由用户显式删除。

---

## 10. 已验证的运行结果

在单节点 k3s（Kubernetes 1.31）上实际运行：

```
NAME   READY   REPLICAS   LEADER   VERSION   AGE
zk     3       3          zk-2     3.9.7     5m
```

条件：

```
Available=True/QuorumFormed     3 ready members (2 required), leader "zk-2"
Progressing=False/Stable        cluster is at the desired revision
Degraded=False/Healthy          quorum is available
ConfigurationReady=True         all pods use the current configuration
```

已验证：

- 3 → 5 → 3 在线扩缩容；
- 配置变更触发 follower → leader 滚动；
- 缩容后复用 PVC 重新加入；
- `stopped` / 恢复；
- `paused` 期间修改 replicas 不生效，恢复后继续；
- 删除 CR 时 PVC 保留。

---

## 11. 已知边界

- `storage` 字段创建后不可变（StatefulSet volumeClaimTemplates 限制）；在线扩容待实现。
- `operation.stopped` 期间修改 replicas 后恢复，seed 与 PVC 上旧动态配置可能短暂不一致；operator 会在 quorum 恢复后逐步收敛。
- 偶数副本允许，但 quorum 成本更高；1→2 扩容会短暂不可用。
- 未实现 TLS / ACL / Znode / ServiceMonitor；这些是路线图项。
- operator 依赖 Pod IP 连接 AdminServer 与 ZooKeeper；在 operator 与集群网络隔离的环境中需要额外配置。