#### 项目通用约束（适用于本仓库所有 Go 代码）

本仓库是 ZooKeeper Kubernetes Operator（Go 1.27，controller-runtime 0.22）。`docs/design/0003-quorum-safety.md` 是仲裁、成员变更、滚动和资源归属的规范性契约；改动与契约冲突时必须报告，并指出冲突的章节。

- `spec` 只读：控制器不得把默认值或规范化结果写回 `zk.Spec`。默认值由 CRD schema/admission 负责，状态只通过 `Status().Patch` 更新。
- Reconcile 必须可重入、可在任意步骤崩溃后恢复。不得依赖上一轮的内存状态，也不得假设一个操作会在一轮内完成。
- 涉及 quorum 的 Kubernetes 写操作前，必须重新读取 live 对象并校验 controller UID/所有权。未确认所有权的同名对象不得用 `ForceOwnership` 接管。
- Pod/PVC 删除必须带 UID 前置条件。缩容不得删除 PVC；PVC 删除必须有可验证的 CR 归属记录，不能只按名称、标签前缀或历史卷推断。
- 纯决策函数（`plan`、`computeStatus`、`build` 辅助函数等）不得发起 API 调用或 I/O，不得使用当前时间/随机数，不得修改入参。
- 可恢复的等待应返回 `RequeueAfter` 并更新条件，不要用 error 触发指数退避，也不要忙循环。真正的失败要记录到 `status.operation`/condition，不能吞掉。
- 日志和事件中不得出现 Secret、密码、superuser digest、token 等凭据。
- 生成物 `api/v1alpha1/zz_generated.deepcopy.go`、`config/crd/bases/*.yaml`、`config/rbac/role.yaml` 不得手改；修改类型或 marker 时必须同时重新生成。