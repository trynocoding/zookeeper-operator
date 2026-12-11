# ZooKeeper Operator 迁移可行性评估

**迁移有条件可行。** 实施风险主要集中在控制器的跨系统一致性和 ZooKeeper 连接兼容。 配置编解码、资源渲染和 planner 适合逐单元迁移。推荐原生 Rust 的 manager 与 certtool，使用进程级差分及两个隔离环境做验收。第一单元是 `ParseConfig`／`Member.ServerLine`，后续推进取决于实际行为验证。[实施顺序](migration-plan.md) · [Go/Rust 映射](go-rust-mapping.md)

## 基线与证据等级

- 仓库 `github.com/zookeeper-operator/zookeeper-operator`，当前源码 `main@72c79f06072c5118c3dc8f4135f995c7ebede824`。跟踪文件按该 commit。本地已有工具文件不作为 Go 基线。Go 1.27.4 linux/amd64，Kubernetes Go API v0.34.1，controller-runtime v0.22.4，go-zookeeper v1.0.4。测试基线分别用 Kubernetes envtest 1.34.1、kind 镜像 1.35.0 和 ZooKeeper 3.9.7。[go.mod](../go.mod) · [项目 CI](../.github/workflows/ci.yaml#L31) · [E2E 脚本](../hack/test-e2e.sh#L13)
- **源码核对**指固定基线的行为分支，**实验验证**指本次执行并记录的观测，**待验证**指测试未覆盖、候选仅查阅 API、需真实互操作或仍缺对比结果。提交中的设计及历史测试页提供背景，本轮结果以实际输出为准。
- Go 工具识别 12 个仓库包。56 个 Go 文件共 12,916 物理行，其中手写生产/工具 6,587、测试 5,680、生成 649。两个交付入口外还含 E2E 客户端。实际状态由 Kubernetes API/对象、ZooKeeper 原生配置与卷负责，迁移工作集中在控制平面。[完整目录和包图](dependency-graph.md) · [架构](architecture.md)

## 主要风险

| 优先级 | 问题与影响 | 接受条件 |
| --- | --- | --- |
| P0 | **把超时当失败重试，或凭 Ready 直接缩容。** 一次版本化 Reconfig 在调用方超时后可能成功。只看 Pod Ready 可能错把未同步成员算作可用 voter。 | 保留版本 CAS、PDB generation gate、leader/epoch 判断和缩容前 quorum 确认。用丢响应或进程崩溃验证下一轮从事实恢复。 [reconfig](../internal/ensemble/client.go#L346) · [缩容](../internal/controller/cluster_controller.go#L269) · [voters](../internal/controller/status.go#L336) |
| P0 | **替代 ZooKeeper 客户端的 TLS 与认证。** 候选 `zookeeper-client 0.11.3` 将拨号 host 同时用于服务器名校验，Go 使用 Pod IP + Service FQDN。DIGEST-MD5 重连和 Auth ACL 也需互操作验证。 | 真集群通过明文/digest、SASL、TLS、TLS+SASL，检查错误证书/凭据、连接释放和已提交的超时写。 [Go TLS](../internal/controller/client_tls.go#L67) · [Go SASL](../internal/ensemble/sasl.go#L37) · [候选 TLS 源码](https://github.com/kezhuw/zookeeper-client-rust/blob/0739fd59ebeac7fb2685bb33ac2670b81dc6843c/src/tls/client.rs#L165-L168) |
| P0 | **API 数据与对象所有权。** 程序 patch 可能影响显式 false/0，错误改变 SSA 或 owner preconditions 会造成误接管、误删或 rollout 不收敛。 | 验证 CM/STS 受管字段删除、同名 UID 竞争、resourceVersion 冲突、finalizer 及 PVC 保留顺序。 [finalizer](../internal/controller/finalizer.go#L22) · [ownership](../internal/controller/ownership.go#L28) · [apply](../internal/controller/cluster_controller.go#L625) |
| P1 | **重算相同字段却生成不同 revision/plan hash。** Go JSON 和 Rust 序列化在字段序、转义及空值上可能不同。批准注解或 Pod 替换因此受影响。 | 对配置文件、hash 和名称保留字节级 golden，并用审批测试验证已知 hash 与失效批准。 [revision](../internal/build/statefulset.go#L379) · [planHash](../internal/controller/observe.go#L443) |
| P1 | **Manager 运行语义需重建。** Go 框架承担 watch/queue、选主、Webhooks、探针及证书热加载。候选 `kube-lease-manager 0.12.0` 需要现有 RBAC 缺少的 Lease PATCH。 | 对照原权限、双副本失联、watch 重连与时钟/证书更新。CA 和 leaf 的权限及信任链按真实 Helm 生命周期检查。 [main](../cmd/main.go#L56) · [Lease RBAC](../config/rbac/service_account.yaml#L23) · [候选 Lease 源码](https://github.com/alex-karpenko/kube-lease-manager/blob/db0db8ae2b40b3d7b2aac966c7ab00a2a8a6145a/src/state.rs#L167-L192) · [Helm E2E](../hack/test-e2e-helm.sh#L147) |

## 已执行的 Go 基线

| 检查 | 当次结果 |
| --- | --- |
| `make test` | 退出 0，默认路径可跳过 envtest、Helm render 和 kind E2E。 |
| `make vet` | 退出 0。 |
| `go mod verify` | 模块缓存校验通过，返回 `all modules verified`。 |
| `GOTOOLCHAIN=go1.27.4 go test -race -count=1 ./...` | 退出 0，含既有 Go 自动测试，按默认环境跳过 opt-in 检查。 |
| `make test-helm` | Helm v3.14.1，lint 1 个 chart、0 失败，render 测试通过。 |
| `KUBEBUILDER_ASSETS=<1.34.1 assets> ZK_TEST_HELM=1 GOTOOLCHAIN=go1.27.4 go test -count=1 -coverprofile=<临时路径> -v ./...` | 退出 0，135 个顶层测试通过，`TestAPIServer` 的 7 个子场景通过，`TestE2E` 在此调用按环境跳过。 |
| kind Ginkgo 与 Helm PKI | Ginkgo 19/19 通过，0 失败、0 跳过。Helm PKI 生命周期脚本退出 0。 |

每包 statement coverage 为 build 94.2%、controller 62.8%、ensemble 58.5%、admission 90.6%、webhookcert 78.6%，该命令 coverage profile 合计 56.8%。证书 CLI 和 manager 入口没有同包测试，aggregate 受这些 0% 项及 API 生成代码影响。envtest 在独立 API server 测试 SSA、PDB/JAAS、显式值及 CRD 校验，Kubernetes 工作负载、Webhooks 与业务数据仍要在 kind 检查。[envtest](../internal/controller/apiserver_test.go#L27) · [Helm 门控](../test/chart/chart_test.go#L62) · [Ginkgo 门控](../test/e2e/suite_test.go#L53)

## kind 记录

- 使用本机 kind v0.32.0、Helm v3.14.1、kubectl v1.31.9 和 Kubernetes v1.35.0，在基线 commit 的临时 `git archive` 副本开两个独立集群。kubectl 输出 client/server minor skew 超出 ±1 的提示，本轮结果对应这组实测版本。CI 固定 kind v0.31.0、Helm v3.19.0 和 kubectl v1.35.0。 [CI](../.github/workflows/ci.yaml#L19)
- Docker 默认 bridge 缺 `docker0`，在 `go mod download` 步骤失败。使用 `docker build --network=host` 按原 Dockerfile 重试后得到 Ginkgo 镜像。Helm 使用在同一 commit 用主机 Go 1.27.4、CGO 关闭编出的两个入口，装入同一 distroless base，保持二进制名与 UID。两种构建都用了本轮独有的临时 tags。
- **Helm PKI E2E 通过**。以 `HELM_TEST_IMAGE` 指定本轮镜像并运行 `make test-e2e-helm`，退出 0。验证失败安装的清理、真实准入、升级与回滚、双副本证书热更、CronJob 续签、保留 CA、签名 Secret 恢复、双 CA 及换根、卸载重装。日志报告 `Helm certificate lifecycle checks passed.`。 [测试脚本](../hack/test-e2e-helm.sh)
- **Lease 权限已验证**。在 Kustomize 测试安装中，以 manager ServiceAccount 调用 `kubectl auth can-i`，结果为 Lease `get/create/update=yes`、`patch=no`。该权限差异与候选库的实际用法不兼容。 [RBAC](../config/rbac/service_account.yaml#L23) · [Lease 候选源码](https://github.com/alex-karpenko/kube-lease-manager/blob/db0db8ae2b40b3d7b2aac966c7ab00a2a8a6145a/src/state.rs#L251-L263)
- **Ginkgo E2E 19/19 通过**。使用 `make test-e2e`，临时副本中的 harness 和 manager manifest 指向本轮镜像并跳过重复构建，htpasswd 容器设为 `--network none`。真实私有 registry 与测试断言沿用仓库流程。随机种子 `1796898782`，耗时 1239.980 秒，0 失败、0 挂起、0 跳过。覆盖 18 个样例及一项 TLS+SASL 额外组合，包含 znode 读写、扩缩容、PVC 留存与删除、停止恢复、滚动配置和证书、认证及轮转。 [测试脚本](../hack/test-e2e.sh) · [样例门槛](../test/e2e/suite_test.go#L62) · [TLS+SASL](../test/e2e/client_auth_test.go#L90)
- TLS 试验中读取到 client Service 端口 2282，观测到 3→5→3 的成员事件，叶证书滚动最终为 `3/3`、`Available=True`、`ConfigurationReady=True`。两个 kind 集群及临时 registry 已清理。原始日志位于本机 `/tmp/zk-migration-kind-lifecycle.log` 和 `/tmp/zk-migration-kind-helm.log`。 [TLS 验证路径](../test/e2e/client_access_test.go#L83)

## 待验证

Rust 侧尚无实现、构建或差分结果。完整 Cargo 依赖解析、ZooKeeper TLS Host/SNI 与重连、Lease 与队列时序、Create→SSA 受管字段迁移，以及故障中断的端到端恢复均待验证。本轮 kind 使用 ZooKeeper 3.9.7，跨 ZooKeeper 版本的镜像滚动、真实云 LoadBalancer 和目标存储提供方也是待验证项。 [差分设计](behavior-spec.md) · [兼容清单](compatibility-checklist.md)

本阶段交付评估及 Go 行为基线。推荐架构、首个单元和实施顺序待人工审核。
