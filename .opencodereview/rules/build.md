#### 项目通用约束（适用于本仓库所有 Go 代码）

本仓库是 ZooKeeper Kubernetes Operator（Go 1.27，controller-runtime 0.22）。`docs/design/0003-quorum-safety.md` 是仲裁、成员变更、滚动和资源归属的规范性契约；改动与契约冲突时必须报告，并指出冲突的章节。

- `spec` 只读：控制器不得把默认值或规范化结果写回 `zk.Spec`。默认值由 CRD schema/admission 负责。
- 涉及 quorum 的 Kubernetes 写操作前，必须重新读取 live 对象并校验 controller UID/所有权。
- 纯决策函数（`build` 辅助函数等）不得发起 API 调用或 I/O，不得使用当前时间/随机数，不得修改入参。
- 日志和事件中不得出现 Secret、密码、superuser digest、token 等凭据。
- 生成物不得手改；修改类型或 marker 时必须同时重新生成。

#### 资源渲染与配置专项规则

- 输出必须确定性：遍历 map 前排序，成员、端点、白名单、环境变量等顺序稳定；不得使用时间、随机数、临时目录名或集群外部状态。
- `ConfigHash` 必须覆盖 `zoo.cfg` 与 `logback.xml`；`revisionHash` 必须包含 config-hash，只排除 revision 自身。只改配置必须同时改变 config-hash 和 revision，否则滚动不会触发。
- `reservedConfigKeys` 中的键（`server.*`、`clientPort`、`dataDir`、`dynamicConfigFile`、`reconfigEnabled`、`4lw.commands.whitelist`、`admin.*` 等）只能由渲染器写入。用户 `spec.config.extra` 命中保留键必须拒绝，且不得因大小写、空白或前缀差异绕过。
- 安全默认值不得放宽：非 root、只读根文件系统、`drop: ALL`、`allowPrivilegeEscalation=false`、最小 4lw 白名单、不设置 `skipACL`、AdminServer 仅 ClusterIP、PVC 默认 `Retain`。
- 持久卷 size 只增不减，扩容只能更新归属已验证的 PVC，必须使用乐观锁；emptyDir 大小、accessModes、volumeMode、storageClassName、事务日志布局不可变；仅支持 filesystem 卷；不得为了“修复”而重建或改写已有 PVC 模板。
- 不得原地修改入参 CR 或共享 map/slice；需要修改时先 `DeepCopy`。资源构造只负责期望状态，不设置 ownerReference（由 controller 统一设置）。
- label/selector 必须稳定；`ClusterUIDLabel` 只能来自 CR UID，不能伪造或用名称/前缀替代。
- PDB 的 `minAvailable` 必须由已提交多数派推导，不能低于 quorum；发现渲染结果低于契约时应报告。