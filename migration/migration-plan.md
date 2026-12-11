# 迁移顺序与人工审核门槛

当前阶段为两个 Rust 入口的部署和全链路验收。基线 `72c79f06072c5118c3dc8f4135f995c7ebede824`。目标交付两个原生 Rust 可执行文件 `/manager`、`/certtool`，按当前 CRD 在干净集群验收。现有 Go 留作基线及差分的独立进程。[兼容契约](PARITY-CONTRACT.md)规定比较规则与审批边界。[配置编解码](../rust/crates/ensemble-config/PORTING.md)和[CRD 数据模型](../rust/crates/zk-api/PORTING.md)各有独立的执行证据。

[资源渲染](../rust/crates/zk-build/PORTING.md)已完成配置文件、配置 ConfigMap、StatefulSet 和 PVC 模板、四个 Service、PDB 与发现 ConfigMap 的本地差分和 Kubernetes 1.34.1 API 验证。[Planner/status 与检查点](../rust/crates/zk-controller/PORTING.md)已有进程差分和检查点 API 验证。[Kubernetes 适配器](../rust/crates/zk-kubernetes/PORTING.md)已有资源、Lease 和 SASL 凭据读写的真实 API 验证。[ZooKeeper 会话](../rust/crates/zk-ensemble/PORTING.md)已有真实 ensemble 的互操作验收。原生 [Manager](../rust/crates/zk-manager/PORTING.md) 和 [certtool](../rust/crates/zk-pki/PORTING.md) 已接入；部署、切换和回退方式见[运行说明](deployment.md)。

## 推荐架构

```mermaid
flowchart LR
    M["/manager"] --> Q["watch / queue / Lease / shutdown"]
    M --> W["Admission HTTPS / readiness / metrics"]
    Q --> R["观察 → 规划 → 执行 → 状态"]
    W --> G["纯校验"]
    R --> D["纯领域层：config parser / planner / renderer"]
    G --> D
    R --> K["Kubernetes adapter：live read / patch / eviction"]
    R --> Z["ZooKeeper adapter：session / reconfig / status probes"]
    T["/certtool"] --> P["PKI：策略 / 签发 / 校验"]
    T --> K
    W --> P
```

Tokio 负责生命周期，kube-rs 提供 Kubernetes 调谐和对象客户端，Serde 管理 wire 类型，rustls 负责 Webhook TLS。每轮拥有不可变输入快照和短生命周期 session，通过显式动作执行器顺序推进。Kubernetes status/checkpoint、ZooKeeper config 及数据卷继续承载恢复事实。部署初期复用 CRD、Helm、Kustomize 的外部合同，检查 Rust 产物与现有架构/UID/文件权限。选主或单实例控制队列启动，Webhook 每实例服务。 [manager](../cmd/main.go#L56) · [reconcile](../internal/controller/cluster_controller.go#L158) · [接口](../internal/ensemble/types.go#L62) · [依赖候选](go-rust-mapping.md)。

## 第一个迁移单元

**`internal/ensemble` 中的动态成员配置编解码子集**。核心是 `ParseConfig` / `parseMember`，配对 `Member.ServerLine`。直接生产调用点只有 `ZKClient.Config → ParseConfig`。`build.RenderDynamicSeed` 与 `ZKClient.AddMember` 分别调用 `ServerLine`。网络会话独立于该子集。[Go Oracle](oracle/main.go)已录制[首批 JSONL](cases/ensemble-config.jsonl)，原文、成员字段和格式化结果中的 Go 字符串以 Base64 保留原始字节。Rust 侧按同一协议重放。 [唯一读入口](../internal/ensemble/client.go#L117) · [成员格式](../internal/ensemble/types.go#L73) · [seed 使用点](../internal/build/config.go#L251) · [reconfig 使用点](../internal/ensemble/client.go#L335)。

第一单元门槛为已有 parser/Member 用例全录制，并覆盖无版本、无成员、重复、十六进制上界和溢出、端口边界、角色默认及拒绝、显式/省略/通配 client host、CRLF、空白/注释、原始非 UTF-8、忽略未知项。将 parser 接入 adapter 以前继续用 Go 接收真实 `/zookeeper/config` 并录制去标识样本。CI 按 case ID 报执行数、差异和可复现输入，并保持零未经批准的差异。

## 实施与验收顺序

| 阶段 | 实施内容 | 进入下一阶段的依据 |
| --- | --- | --- |
| 1. 本轮评估 | 现有包、接口、运行与风险调查，运行 Go 基线，编写七份评估文档。 | 人工审核首个单元、推荐端状态、兼容范围和验证方案。 |
| 2. 行为基线 | 建立 Go oracle 的进程级 fixture/extractor 与真实环境观测。固定镜像 digest、工具链、k8s/zk 版本、故障时点和归一化规则。先在 Go 上运行正反场景。 | 每项兼容及故障合同都有可复现用例、确定的 API 及数据观测点、清晰的失败输出。外部接口无可验证基线时暂停其迁移。 |
| 3. 首个纯模块 | 实现解析/格式化，运行 Go/Rust 差分。CR wire model/Quantity 可独立推进。类型可用后整合配置与资源渲染，再推进 planner/status。 | 每个小单元达到对照门槛，hash/有序输出、null/显式值和类型化错误用例通过。 |
| 4. 验证高风险适配 | 在阶段 2 完成后即可验证依赖候选的小范围互操作。按 API server patch/Lease 和 ZooKeeper session/reconfig 两条边界验证。建立带版本 CAS、SNI 分离和认证重连的设计，确认选择的 crate 能留住所需能力。 | 真实 K8s 证明 SSA、eviction 和 leader failover，真实 ZooKeeper 证明错误分类、loss-after-commit 与版本重观测。候选不足时先审适配范围。 |
| 5. 两个入口和发布 | 接通控制器的执行、最终清理与事件。独立迁移 certtool/PKI、Admission、metrics、热加载。沿 Helm/Kustomize 当前入口干净部署，保留真实 ZooKeeper 读写客户端作为外部验收。 | 全套样例、升级、停/启、删/留存与 PKI 生命周期通过，差分报告复核动作顺序、状态与数据。 |
| 6. 运行对照与交付审核 | 在两个隔离且等价的集群重放，验证失败恢复与多次重启。保留 Go oracle 构建资料，用户审核后决定 Rust 发布范围与回退路径。 | 完整需求和兼容清单均能对应执行证据，已批准差异有书面记录。 |

阶段 4 的早期验证与纯模块推进可分别进行。两个实现有写权限时分别面向各自集群和 ensemble。按 Go 的 `/status` checkpoint 与版本 CAS 验收动作顺序，即使最终对象相同也要检查中间态。[差分用例](behavior-spec.md) · [兼容清单](compatibility-checklist.md)

## 整体迁移验收后的独立修复

### PVC 存储大小的省略与零值

**延期到阶段 6 整体验收完成后，同步处理 Go 与 Rust。** 当前迁移按固定 Go 基线比较，保留 `omitted` 等差分用例。需要成功创建 PVC 的渲染和运行用例明确指定正容量。

在 Kubernetes 1.34.1 envtest 中，原始 JSON 省略 `size` 时由 CRD 补成 `20Gi`。类型化请求会把零值序列化为 `"0"`，现有 Webhook 允许创建该 CR，StatefulSet 则因 PVC 请求容量为零被拒绝。已有零值改为正值也触发现有的容量不可变校验。[CRD 迁移证据](../rust/crates/zk-api/PORTING.md#证据与行为边界) · [PVC 模板](../internal/build/statefulset.go#L275) · [容量不可变校验](../internal/webhook/v1alpha1/zookeepercluster_webhook.go#L192)

独立修复应保留字段省略与显式零的区别，在准入阶段拒绝 PVC 的非正容量，并同步更新 CRD 产物、Go/Rust 差分基线和 envtest 用例。验收覆盖省略后采用 `20Gi`、显式零被拒绝、显式正容量按请求进入 PVC 模板。若需处理已落库的零容量对象，单独核对现有 StatefulSet 和 PVC 后决定恢复路径。

## Rust Anything 使用边界

已执行 5.2.0 的 `analyze . --lang go --json` 和 `analyze . --lang go --whole-app`。分析给出 10 个目录单元，3 ready、7 caution、0 blocked、0 keep。`start_here` 为 webhookcert、API、build、ensemble。ready 的目录是 cmd/certtool、internal/version、test/e2e/client。基础报告 44 个依赖条目中 43 unknown、1 good。whole-app 把三个 main 都识别成 CLI，实际两个是交付入口，另一个是 E2E probe。规模字段采用工具自己的源码口径，12 个包及实际依赖方向以 `go list` 为准。[入口](../cmd/main.go#L30) · [certtool](../cmd/certtool/main.go#L20) · [E2E probe](../test/e2e/client/main.go#L26) · [包图](dependency-graph.md)

- 可用 **静态清点、单函数录制和差分**。Go bridge 使用 cgo 和生成 wire，工具的适用面集中于确定性函数。首个子集可评估以工具录制普通值，字节保真和指针/错误返回边界以独立进程 fixture 驱动。bridge 的实际输入输出支持待验证。
- 整体适配程度有限。controller 的外部输入主要是 Kubernetes watch 和时间，输出是异步多系统状态。通用 CLI/HTTP replay 可辅助 certtool 和 Admission。lease、pod/PVC、znode、SNI/SASL 与 crash window 用仓库专用验收脚本。
- 工具标为 caution 的 webhookcert 含时间、随机、API 冲突和签名权限，API 包涉及全仓 wire 行为，build 涉及生成资源和 revision。首个解析子集具有更窄边界。分析没有执行 bridge、record、diff、app lift 或 gate，也没有对全应用迁移完成度作承诺。

人工审核应确认推荐的双入口、第一单元、核心差分门槛和框架指标/日志兼容范围。待验证的 crate 互操作项见 [映射表](go-rust-mapping.md)。
