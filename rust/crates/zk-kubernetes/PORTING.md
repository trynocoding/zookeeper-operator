# Kubernetes API 适配

以 [兼容契约](../../../migration/PARITY-CONTRACT.md) 和固定 Go 提交 `72c79f06072c5118c3dc8f4135f995c7ebede824` 为准。适配器采用 kube 5.3.0、k8s-openapi 0.29.0 的 Kubernetes 1.34 API 类型。

| Go 调用 | Rust 实现 |
| --- | --- |
| `observe` 中的 StatefulSet 与 Pod live read、`observeExternalClient` | [资源观测](src/operations.rs) |
| `apply`、`applyOwnedObject`、`keepRunningRevision` | [有序资源申请及运行配置保护](src/apply.rs) |
| `csaupgrade.UpgradeManagedFieldsPatch` | [Update 字段迁移](src/managed_fields.rs) |
| `checkpoint`、状态与 finalizer 补丁、PVC 检查、删除与 eviction | [API 调用](src/operations.rs) |
| client-go LeaseLock、controller-runtime 默认选主参数 | [Lease 获取及续签](src/lease.rs) |

默认的资源写入先读取整组对象并核对控制者 UID。缺失对象使用 Create 保留名称。下一轮将该 field manager 的 Create 字段迁入 Apply 字段，在同一 manager 下用 force SSA 更新，以便删去已禁用的端口。迁移补丁和 Apply 分别使用各自读到的 resourceVersion，转换可能分配新版本。使用旧版本继续 Apply 会与刚完成的 managedFields 更新冲突。已经由其他 field manager 写入的注解保持独立。[Go apply](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/controller/cluster_controller.go#L582-L648) · [Go 迁移入口](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/controller/ownership.go#L47-L54) · [client-go v0.34.1](https://github.com/kubernetes/client-go/blob/v0.34.1/util/csaupgrade/upgrade.go#L121-L174)

复跑入口为 `envtest-controller`。独立 Rust 探针使用 envtest 发放的 TLS 凭据连接 API server。真实 API 覆盖范围限于探针与 Go 比较用例列出的请求。本地 Kubernetes 1.34.1 探针已验证以下路径。

- 同名外部 ConfigMap 阻止整组首次写入。Create → SSA 移除已关闭的端口，并保留其他 field manager 的静态 ConfigMap 注解。调整副本时延续原运行修订。
- 过期的状态 Merge Patch 返回 409，新版本成功保留并发写入的 annotation。
- PDB 拒绝 eviction 并返回 429。探针用过期 Pod UID 直接删除时收到 409，使用当前 UID 时成功。kube-rs 默认重试 429，适配器关闭该重试，让调谐逻辑收到 PDB 拒绝并重新观测。
- 两个候选者完成 Lease 获取、续签、到期接管。旧持有者携带上次版本续签时无法覆盖新持有者。测试缩短了存量 Lease 的期限，正常创建写入 15 秒。
- SASL 账号 Secret 重建时选择新 JAAS 版本，旧 Secret 仍可读取。运行 StatefulSet 存在时删除管理凭据，适配器拒绝生成替代凭据。

完整 Manager 的选主轮询、失去 Lease 后的工作队列关闭及多 Pod 接管仍需按运行入口验收。[原始输出](../../../migration/evidence/2026-12-11/envtest.log)
