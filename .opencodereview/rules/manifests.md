#### 部署清单与 Config 专项规则

- `config/crd/bases/*.yaml` 和 `config/rbac/role.yaml` 由 controller-gen 生成。手工修改必须拒绝，除非同一改动同步修改了 `api/v1alpha1` 类型或 kubebuilder marker，并可追溯到 `make manifests`。
- kustomization/manager 部署必须保留安全默认值：非 root、只读根文件系统、drop ALL、合理的 requests/limits、探针、明确的 namespace 和镜像来源。不得为了方便加入 privileged、hostPath、hostNetwork 或放宽 seccomp。
- RBAC 遵循最小权限：不得新增 `*` verbs/resources、cluster-admin 绑定，或超出控制器实际需要的权限。权限变更必须与代码中的 kubebuilder marker 一致。
- sample CR 必须与 CRD schema/default 保持一致；不得通过 sample 绕过校验或展示不支持的组合。
- PDB/Service/ConfigMap 的关键值必须与 quorum 契约一致：AdminServer 仅 ClusterIP，PDB 下限不得低于多数派，渲染器保留键不得由用户配置覆盖。
- ConfigMap 中的 `zoo.cfg`、`logback.xml`、动态配置必须与 `internal/build` 的渲染结果一致；不得在 manifest 中硬编码会绕过 `ConfigHash` 的配置。
- 不要把 Secret 明文、token 或凭据写入 YAML；使用 Secret 引用。