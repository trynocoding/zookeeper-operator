# ZooKeeper Operator 行为兼容契约

## 基线与交付边界

Go 参考实现固定为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。最终交付独立的原生 Rust `/manager` 和 `/certtool`，两个入口均通过进程边界验证。部署沿用当前 CRD、Helm Values、Kustomize、工作负载及 Kubernetes API 合同。验收从干净安装开始，覆盖项目承诺的 ZooKeeper 滚动升级、回滚、停止恢复和数据留存。行为改进需单独审批。

本文定义判定规则和放行条件。[行为规格](behavior-spec.md)定义动作和故障场景，[兼容性清单](compatibility-checklist.md)列出可观察接口。可执行基线覆盖动态成员配置编解码、`ZookeeperCluster` 和 `ZookeeperClusterList` 的 JSON 数据模型，以及配置文件、哈希和完整 Kubernetes 资源组的渲染。Go 调用依据为[解析入口](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/ensemble/client.go#L117-L215)、[成员格式化](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/ensemble/types.go#L73-L97)、[API 类型](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/api/v1alpha1/zookeepercluster_types.go)和[配置渲染](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/config.go)。

## 比较规则

| 观察面 | 判定 |
| --- | --- |
| 配置、版本标识与协议 | 动态配置原文和成员行、静态配置文件、DNS/资源名、对外标识及参与 hash 的输入与输出逐字节一致。ZooKeeper 配置版本、成员 ID 和有序成员数组按 Go 的实际值比较。 |
| CRD 和 JSON/YAML 对象 | 按字段及 Kubernetes API 实际校验、默认和持久化结果比较。忽略映射键顺序，保留数组顺序、字段缺失与 `null`、空与非空、显式 `false` 和 `0`。Quantity 可按 API 数值语义比较，参与 hash 或成为字面输出时按原字节比较。 |
| API 状态、错误与进程 | 保留 HTTP 状态码、Kubernetes `Status.reason` 和结构化 causes、AdmissionReview UID 回传关系、CLI 退出码、对外 stdout/stderr 诊断、业务状态及 Event reason。条件/事件消息和 CLI 文案默认逐字比较，对已明确记录的实例变量使用同一映射。首个单元逐字节比较 parser 的错误消息并同时比较错误类别。 |
| 运行日志和指标 | 结构化业务事件、告警用途的字段及项目公开指标的名、标签、类型和值规则保持一致。允许变化的范围为进程内部调试日志的文本、行号、框架前缀及无因果依赖记录的打印顺序。框架指标的具体改动须有单独的批准记录。 |
| 生成值与时间 | 按各独立环境内的对象身份映射 UID，保留引用、所有权和删除前置条件。以场景的同一事件作时间原点，比较事件先后、超时与重试、证书有效期和轮转窗口。证书序列号、密钥及随机凭据可取不同值，仍验证链、SAN、KeyUsage、私钥匹配、有效区间和权限。 |
| 并发及外部副作用 | 允许独立对象或独立观测的先后变化，前提是状态轨迹和请求结果满足同一因果约束。保留 checkpoint 先于有关副作用、版本 CAS、leader/epoch 和 PDB gate、quorum 确认先于 StatefulSet 缩容、owner UID 与 finalizer 删除顺序。用同版本 API server 和 ZooKeeper 的两套隔离环境重放，也可由影子实例只读观测。 |

### Kubernetes `resourceVersion`

在每套环境中从读结果捕获 `resourceVersion`，检查后续请求是否原样透传该值、受检版本相同还是变化、过期写入是否被拒绝，以及重新读取和后续动作是否与该路径的 Go 行为一致。独立运行的版本令牌只映射引用关系，比较器无需解析成整数。Kubernetes 1.35 对同类资源的版本排序保证有适用范围，独立环境仍各自生成版本。ZooKeeper 的配置版本是独立的业务数值，继续按 Go 定义比较，并验证 CAS 前置条件。[Kubernetes 1.34 API](https://v1-34.docs.kubernetes.io/docs/reference/using-api/api-concepts/#resource-versions) · [Kubernetes 1.35 API](https://v1-35.docs.kubernetes.io/docs/reference/using-api/api-concepts/#resource-versions)

例如，另一个写入者在读写之间更新同一个对象时，固定版本探针可分别观察到陈旧 Update 返回 `409`，JSON Patch `test` 失败返回 `422`，以及两次拒绝后活跃值和版本保持不变。观察状态写入的乐观锁、SSA 前置条件和注入 CA 的 JSON Patch 时，各自断言实际 HTTP 结果、持久化数据和上层恢复行为。Go 的 CA 注入函数把补丁错误交给调用方。[SSA](../internal/controller/cluster_controller.go#L625) · [状态更新](../internal/controller/status.go#L27) · [注入 CA](../internal/webhookcert/reconcile.go#L247) · [Kubernetes 1.34.1 JSON Patch](https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/apiserver/pkg/endpoints/handlers/patch.go#L376-L387)

## Oracle 与 JSONL 协议

[校验脚本](scripts/differential-test.sh)从 Git 对象库导出固定 Go 提交，复制当前的测试入口并用 Go 1.27.4 构建。生产源码与 `go.mod`、`go.sum` 来自同一个 Git 树，构建关闭 cgo 并使用 `-mod=readonly`。首个 Cargo workspace 固定 [Rust 1.96.0](../rust/rust-toolchain.toml)和 [Cargo.lock](../rust/Cargo.lock)。本地在 Linux amd64 复跑，GitHub Actions 的 `unit` job 使用同一校验脚本。后续集成测试须在运行记录中固定 Kubernetes、ZooKeeper、镜像 digest 和故障脚本版本。历史 Go 测试配置见[可行性报告](feasibility-report.md)。

每行一个 JSON 对象。样本的 `id` 必须唯一，`input` 提供操作及输入，`want` 保存固定 Go 结果。所有 `_b64` 字段使用标准 Base64 编码，比较所代表的原始字节。ZooKeeper `version` 在成功输出中使用十进制字符串，成员 ID 和端口字段使用 int32 JSON 整数。JSON 对象键顺序无关，数组顺序、字段存在性和整数格式均参与判定。

| 输入操作 | 输入字段 | `want` 或 `result` |
| --- | --- | --- |
| `parse_config` | `raw_b64`，包括空串及任意字节 | 成功为 `config` 对象，含 `raw_b64`、`version` 和按 Go 返回顺序排列的 `members`。每个成员含 `id`、`host_b64`、`role_b64`、`quorum_port`、`election_port`、`client_port`、`client_host_b64` 和 `server_line_b64`。解析失败则为 `error` 对象，含 `kind` 和 `message_b64`。 |
| `server_line` | `member` 对象，字段与上列成员相同，但输入不含 `server_line_b64`。省略字段按 Go 零值构造。 | `server_line_b64`。 |

错误类别为 `no_dynamic_config`、`invalid_config_version`、`duplicate_member_id`、`invalid_member_id`、`invalid_server_address`、`invalid_port`、`invalid_role`。基线的 `ErrNoDynamicConfig` 通过 `errors.Is` 识别，其余类别按固定提交的错误前缀标记，并保留完整消息。无法识别的 Go 错误或无效 JSONL 是验证失败。合法用例中的 parser 错误是可比较结果，照常计入执行数。

```sh
bash migration/scripts/differential-test.sh
bash migration/scripts/differential-test.sh compare
printf '%s\n' '{"id":"empty","input":{"op":"parse_config","raw_b64":""}}' |
  bash migration/scripts/differential-test.sh run
```

默认 `check` 比较[已录制样本](cases/ensemble-config.jsonl)，接受另一个文件或 `-`。`run` 从 stdin 读取带 `id` 与 `input` 的请求，逐行输出 `{id,result}`。`record [FILE|-]` 重新执行输入并将带 `want` 的 JSONL 输出到 stdout。变更样本时先写入独立临时文件，审查差异，再用其替换旧样本。正常校验禁止缺失预期、空样本和重复 ID，报告计划、执行、比较、差异和无效行数量。差异打印行号、用例 ID、期望和实际结果，验证失败返回非零。

`compare [FILE|-]` 用 Python 3 把同一组 JSONL 请求发送给独立的 Go 和 Rust 进程，按 `id` 比较已录制 `want`、实时 Go 输出和 Rust 输出。遇到差异会打印用例 ID 和三个结果。缺失、重复或额外的输出、非法 JSON 或进程失败都会使验证退出非零。首轮差分证据见 [Rust 迁移记录](../rust/crates/ensemble-config/PORTING.md)。

`compare-crd [FILE|-]` 对 [CRD 样本](cases/zookeeper-crd.jsonl)使用同一比较方式。`crd_cluster` 和 `crd_cluster_list` 以 `object` 传入原始 JSON 对象，输出重新序列化后的 `object`，或者统一的本地解码错误 `invalid_crd_json`。存储、JVM 和资源要求中的 Quantity 按 Go 的实际输出字符串比较。`envtest-crd` 另外验证真实结构校验、持久化和 status 更新。复跑方式及范围见 [CRD 迁移记录](../rust/crates/zk-api/PORTING.md)。

`compare-config [FILE|-]` 使用[渲染样本](cases/zookeeper-config.jsonl)。`render_config` 比较两个静态文件、动态 seed 的 Base64 原始字节、哈希及错误文本。`render_config_maps` 比较两类 ConfigMap 的 Kubernetes 对象，Go Oracle 为对象写入 `v1` 与 `ConfigMap` 类型标识后再比较。配置里的 Base64 字段保留原始字节，ConfigMap 的字符串使用和 Go 一致的 JSON 字节转换。`hash_config` 接收两个独立的 Base64 字节串。执行结果见[配置渲染迁移记录](../rust/crates/zk-build/PORTING.md)。

`compare-resources [FILE|-]` 使用[资源渲染样本](cases/zookeeper-resources.jsonl)。`render_resources` 传入 `cluster`，可附带与配置渲染相同的 `members`、`cluster_domain`、`jaas_secret_name`，以及 `replicas`、`disruption_floor`、`super_user_digest`、`jaas_admin_hash`、`client_tls_ca_hash` 和 `external_client`。`replicas` 省略时使用 CR 的期望副本数，显式 `0` 用于停止场景。其余可选字段使用 Go 零值，成员来源遵循配置渲染的规则。

成功结果包含带 GVK 的 StatefulSet、两个配置 ConfigMap、四个 Service、PDB、发现 ConfigMap（关闭时为 `null`）和 `config_hash`。对象比较保留字段缺失、空对象、显式零值及数组顺序。PVC 模板跟随 Go 的内嵌对象形式。`zoo_cfg_b64`、`logback_b64`、`dynamic_seed_b64` 和 `init_script_b64` 保留原始字节。`revision_input_b64` 是移除修订注解后的 Pod 模板 Go JSON 字节。Go Oracle 用同一输入复算 SHA-256 前 16 位十六进制，校对 StatefulSet 中的实际注解。`load_balancer_endpoints` 读取 `service` 和 `client_port`，比较排序、去重后的 `endpoints` 原文。

`envtest-resources` 使用 Kubernetes 1.34.1，在成对隔离的命名空间对同一批 Go/Rust 渲染结果执行严格 CREATE 和 GET。比较 API 默认化及保存的对象。UID、resourceVersion、创建时间和 Service 地址分配通过各自环境的 CREATE/GET 校验。零容量负例比较 HTTP 422、`Invalid` 和结构化 causes。入口及结果见[资源渲染迁移记录](../rust/crates/zk-build/PORTING.md)。

## 控制器与适配器扩展

`compare-controller` 以快照、operation 转换、入口和存储检查重放固定 Go planner 路径。与当前动作配对比较副本数、加入 Seed、PDB gate 前后的决定、滚动候选、审批和状态。Go 端通过实际 Reconcile 捕获暂停、检查点和删除阶段的补丁、删除请求和 Event。比较器仅将本次生成的时间映射到 fixture 时钟，历史时间参与比较。[控制器记录](../rust/crates/zk-controller/PORTING.md)

`envtest-controller` 使用 Kubernetes 1.34.1 验证 Go/Rust 检查点补丁的版本引用、409 Conflict、清除字段与持久化。Rust 进程另通过 kube-rs 直接调用同一版本服务器验证 Create → SSA、PDB、UID、Lease 和 Secret 操作。[Kubernetes 适配器记录](../rust/crates/zk-kubernetes/PORTING.md)

`compare-jaas` 比较 JAAS 文件 Base64 原始字节和错误文本。样本账户使用公开测试字符串。[JAAS 样本](cases/zookeeper-jaas.jsonl)

`ensemble-parity.sh` 分别启动 Go/Rust 探针使用的 ZooKeeper ensemble，比较执行后的配置、成员和可用性判断。版本按单次运行关联提交前后的值，执行日志保留重配应答类别和故障原始记录。[ZooKeeper 适配器记录](../rust/crates/zk-ensemble/PORTING.md)

## 运行入口

`certtool-parity.sh` 与 `manager-parity.sh` 对固定 Go 进程和 Rust 进程运行独立的 Kubernetes 1.34.1 场景。比较 CLI、证书性质、API 前置条件、AdmissionReview、状态和运行接口。日志记录每套执行数和差异。[certtool](../rust/crates/zk-pki/PORTING.md) · [Manager](../rust/crates/zk-manager/PORTING.md)

`cutover-parity.sh` 记录真实 ZooKeeper 读写及 Go → Rust → Go 期间的镜像、Lease、成员版本、PVC/PV、Pod revision 和 CA 变化。[运行方式与本地结果](deployment.md)

### 已批准的框架指标豁免

2026-12-11 用户分两次批准指标差异。第一次豁免实测的 134 个 Go 运行时 `go_*` 指标。第二次豁免 Rust 依赖 kube-runtime 5.3.0 未导出的 11 个框架指标和 Rust 进程采集器未导出的 3 个进程指标，并批准 Rust 输出新增的 `process_threads`。[缺失清单](approved-go-only-metrics.txt)按批准批次列出可以在 Rust 输出中缺失的 Go 指标，[新增清单](approved-rust-only-metrics.txt)列出允许 Rust 多出的指标。对已归档的 kind 采样重放，同名同类型 20 个，批准缺失 148 个，未批准缺失 0 个，批准新增 1 个。[豁免前差分](evidence/2026-12-11/metric-family-parity.log) · [放行后门禁](evidence/2026-12-11/metric-family-parity-approved.log)。原生直方图的编码和运行日志选项仍需单独核对。

重放时，对两边部署的 `/metrics` 提取每行 `# TYPE` 的第 3 和第 4 列，并分别保存为两列文本。运行 `bash migration/scripts/metrics-parity.sh GO_FAMILIES RUST_FAMILIES`。两边同名但类型不同、未批准的缺失、未批准的新增项或无效输入均返回非零。新增清单按名称和类型整体匹配，已批准新增的指标改变类型同样返回非零。

## 放行条件

- **当前 Go 基线。** 同一份样本从干净提交构建两次，全部用例执行且均匹配。改动任一 `want` 的受检字段须触发对应 ID 的失败，退出非零。
- **首个 Rust 单元。** 在 CI 的同一份样本上运行两个独立进程并比较所有 `id` 和结果，报告两边执行数与差异数。允许的首个单元行为差异为零。后续范围的例外必须有书面批准，并记录具体字段或用例、理由和验收方式。缺失、跳过和未经批准的差异均阻断相应范围。
- **运行与切换。** 完成兼容性清单上所有适用接口的双实现证据，包括真实 kind 生命周期、Helm PKI、ZooKeeper TLS/SASL 互操作和故障恢复。提交隔离重放报告并经用户确认切换及回退验证后，可以从主线删除 Go 实现。继续保留可取回的 Go 基线提交、Oracle 构建方式、样本和验收报告。
