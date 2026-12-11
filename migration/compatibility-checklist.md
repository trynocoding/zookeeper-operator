# 兼容性验收清单

以下为后续迁移门槛。每项都需在 Go 基线 `72c79f06072c5118c3dc8f4135f995c7ebede824` 上记录实际行为，并与 Rust 候选对照。[动态配置编解码](../rust/crates/ensemble-config/PORTING.md)和[CRD 数据模型](../rust/crates/zk-api/PORTING.md)已有差分证据。Kubernetes 1.34.1 已执行 CRD、渲染对象及检查点的 API 验证。[控制器迁移记录](../rust/crates/zk-controller/PORTING.md)列出已对照的动作、状态、删除与 PVC 场景。完整子资源及运行时集成仍需按下表验收。

| 项目 | 必须兼容的外部面 | 验收依据 |
| --- | --- | --- |
| CRD | `zookeeper.operator.io/v1alpha1`、Kind/ListKind、namespaced、plural `zookeeperclusters`、shortName `zk`、columns、OpenAPI 字段/默认/枚举及 status/scale 路径。保留 camelCase、`storageClassName: ""`、`maxClientCnxns: 0`、禁用 Admin/metrics/discovery 等 wire 表达。 | server dry-run、get、scale、status patch。对比双部署的 schema 与实际存储值。 [API types](../api/v1alpha1/zookeepercluster_types.go#L581) · [CRD](../config/crd/bases/zookeeper.operator.io_zookeeperclusters.yaml) |
| Admission HTTPS | `/validate-zookeeper-operator-io-v1alpha1-zookeepercluster`、AdmissionReview v1、CREATE/UPDATE、Fail、None、请求 UID、拒绝的 code/reason/field causes。元数据修改可以批准升级或维护 finalizer。 | 比较允许、拒绝、损坏 body、非匹配版本、DELETE API 行为，保留拒绝字段和约束。 [清单](../config/webhook/manifests.yaml) · [validator](../internal/webhook/v1alpha1/zookeepercluster_webhook.go#L38) |
| Kubernetes 资源身份和写入 | 资源 names/GVK/namespace、selector、label、annotation、模板与 PVC 名称、ownerReferences/UID、`zookeeper.operator.io/finalizer`、`zookeeper-operator` field manager、Create 后 managedFields 转换与带 resourceVersion 的 force SSA。discovery 删除和 eviction 使用 UID 前提。 | 按真实对象、所拥有的字段以及对同名外部对象的行为比较。当前分支的 Create→SSA 在每次全新安装都发生。 [names](../internal/build/names.go#L13) · [apply](../internal/controller/cluster_controller.go#L582) · [ownership](../internal/controller/ownership.go#L28) |
| workload 与文件 | ZooKeeper 镜像/拉取 Secret、init/main 命令/参数/环境、容器权限、卷/挂载/路径、Probe、Headless Service + Parallel/OnDelete、配置文件字节、JAAS/TLS 文件。Admin/metrics 禁用时核对 Pod 端口、监听与 Service 对象各自结果。 | 比较 Go 期望对象、API server 默认后的对象、kubelet 产物和请求结果。 [StatefulSet](../internal/build/statefulset.go#L19) · [services](../internal/build/resources.go#L112) · [config](../internal/build/config.go#L52) |
| 地址发现与版本标识 | Client/Headless/Admin Service DNS 与端口（明文 2181、TLS 2282、quorum 2888、election 3888）。NodePort/LB 含义、排序的地址、所有 `ZOOKEEPER_*` 键，config hash、revision、plan hash 与批准/可停机注解。 | 固定 fixture 比较原始配置和哈希字节。测试不同 map 顺序、LB hostname/IPv6 和显式空值。 [API 端口](../api/v1alpha1/zookeepercluster_types.go#L16) · [discovery](../internal/build/resources.go#L223) · [revisionHash](../internal/build/statefulset.go#L379) · [planHash](../internal/controller/observe.go#L443) |
| ZooKeeper 及成员状态机 | digest、SASL DIGEST-MD5、带 CA/域名验证的 TLS、AdminServer JSON、4lw 文本、配置语法与版本、membership CAS、确认 znode 数据与 Auth ACL、checkpoint 和动作顺序、wait/retry/fail 分类。 | 真实 ZooKeeper 的会话、客户端读写、配置 epoch/version、ACL 和错误/中断后观察。 [ensemble](../internal/ensemble/client.go#L31) · [SASL](../internal/ensemble/sasl.go#L37) · [membership](../internal/controller/membership.go#L12) |
| 用户可见状态 | `Available`、`Progressing`、`Degraded`、`ConfigurationReady` 的条件状态、reason、generation、operation 类型、阶段、计划/进度、members/leader、端点、Event reasons。用于审批或自动化判断的字段/值逐项相同。 | 从 API 读取完整转换轨迹。清点 condition/Event 消费者和框架日志字面依赖，待人工确认。 [status](../internal/controller/status.go#L20) · [动作执行](../internal/controller/cluster_controller.go#L343) |
| 运行与管理 | 两个镜像入口 `/manager`、`/certtool`，默认 UID/GID 65532，manager flags（含绑定的 zap flags）、镜像/版本元数据、ServiceAccount/RBAC scope、Lease 名/命名空间/行为，metrics/health/readiness 端口和路径、证书 Gauge 名和 NaN 规则。 | 已对照 flags、SIGTERM、探针和项目证书 Gauge，并在真实集群记录切换时的 Lease 持有者。指标差异已按[兼容契约](PARITY-CONTRACT.md#已批准的框架指标豁免)获批，原生直方图编码和日志选项仍需核对。 [Manager 记录](../rust/crates/zk-manager/PORTING.md) [切换](deployment.md) [Dockerfile](../Dockerfile) · [manager](../cmd/main.go#L30) · [指标](../cmd/webhook_metrics.go#L14) · [Helm manager](../charts/zookeeper-operator/templates/manager.yaml) |
| certtool / Helm / Kustomize | certtool 五子命令与参数、PEM 文件权限、CA 与 leaf 期限、更新/冲突策略、旧 CA 继续验证、安装/续签/回滚/uninstall hooks 与隔离。Chart Values/schema、渲染文件及 Kustomize 对接。 | certtool CLI、证书性质、真实 API 及竞争写入已通过对照。Helm 和 Kustomize 保留原部署接口。 [certtool 记录](../rust/crates/zk-pki/PORTING.md) [CLI](../cmd/certtool/main.go#L29) · [PKI](../internal/webhookcert/reconcile.go#L123) · [Chart](../charts/zookeeper-operator/values.schema.json) · [Kustomize](../config/default/kustomization.yaml) |
| 数据承诺与干净安装 | 全新安装后，验证 ZooKeeper rolling upgrade、回滚坏修订、PVC 保留/删除、停止恢复和客户端数据持久性。按项目阶段约定，验收以当前 schema 和全新部署为起点。 | 在不同的隔离环境验收两套实现。项目明确支持的 ZooKeeper 生命周期行为需得到独立验证。 [AGENTS](../AGENTS.md) · [lifecycle e2e](../test/e2e/lifecycle_test.go) · [finalizer](../internal/controller/finalizer.go#L22) |

## 本地证据索引

- [固定 Go 基线生命周期](evidence/2026-12-11/README.md)验证干净 kind 安装与基线 19 个 Ginkgo 场景。
- [Rust Kubernetes 适配器](../rust/crates/zk-kubernetes/PORTING.md)记录真实 API 请求及边界。
- [Rust ZooKeeper 适配器](../rust/crates/zk-ensemble/PORTING.md)记录隔离 ZooKeeper 3.9.7 互操作。

## 待放行

- 指标门禁已放行。用户批准了 134 个 Go 运行时指标、11 个 kube-runtime 5.3.0 未导出的框架指标和 3 个进程指标的缺失豁免，并批准 Rust 新增的 `process_threads`。Prometheus 原生直方图编码与日志选项继续核对。 [兼容契约](PARITY-CONTRACT.md) · [放行后门禁](evidence/2026-12-11/metric-family-parity-approved.log)
- 可复跑验收已接入 CI 工作流，远端结果以 PR 的检查记录为准。生产切换和删除 Go 实现需要另行确认。
