#### 项目通用约束（适用于本仓库所有 Go 代码）

本仓库是 ZooKeeper Kubernetes Operator（Go 1.27，controller-runtime 0.22）。`docs/design/0003-quorum-safety.md` 是仲裁、成员变更、滚动和资源归属的规范性契约；改动与契约冲突时必须报告，并指出冲突的章节。

- `spec` 只读：控制器不得把默认值写回 `zk.Spec`；默认值由 CRD schema/admission 负责。
- 纯决策函数不得发起 API 调用或 I/O，不得修改入参。
- 生成物 `api/v1alpha1/zz_generated.deepcopy.go`、`config/crd/bases/*.yaml`、`config/rbac/role.yaml` 不得手改；修改类型或 marker 时必须同时重新生成。

#### API 与 CRD 专项规则

- `v1alpha1` 以兼容为先：不得重命名、删除或重新编号已有 JSON 字段；新增字段必须是 optional 并有清楚注释。枚举、范围和默认值用 kubebuilder marker 表达。
- 默认值属于 CRD schema/admission，不得在控制器中写回 `spec`。状态字段只由 status 子资源更新。
- 修改类型或 marker 必须同时包含重新生成的 `zz_generated.deepcopy.go`、`config/crd/bases/*.yaml`，必要时更新 `config/rbac/role.yaml`。只改生成物或只改类型都算不完整。
- 保持存储字段不可变校验、端口冲突校验、PDB 下限校验、`paused`/`stopped` 互斥校验。放宽任何 `XValidation` 都需要明确理由和安全论证。
- condition 使用 `metav1.Condition`，必须设置 `observedGeneration`；不要新增自制的 condition 字符串协议。
- 类型或状态中不得存放明文密码、token、Secret 内容；敏感字段使用 Secret 引用。
- RBAC marker 遵循最小权限；不得为了方便扩大 verbs/resources 或引入 cluster-admin。