# Go 基线与适配器本地验收

## Go 基线生命周期

用 `git archive` 导出 `72c79f06072c5118c3dc8f4135f995c7ebede824`。Go 1.27.4 从该归档构建 `/manager` 和 `/certtool`。由于本机 Docker 的远端 GCR 代理不可用，测试镜像复用了本机已有的 distroless 运行层，并用固定提交编译出的两个二进制覆盖入口。只在临时归档中替换了镜像名并跳过脚本里的重复镜像构建。

- Go manager SHA-256 `c74243e9653982951396021e8ca4576830f8f97a3b0b1d758c848d3ec702ee88`
- Go certtool SHA-256 `b346aef5ad0723e5dff45b29c835175c95e36e649c3247b82f69f0370d7e42ec`
- 镜像标签 `zookeeper-operator:go-parity-3eEXHQUA`，导入 kind 的 manifest `sha256:238ff1b8a25445244a86ea1b57d2e242300079396fd0a568251326d2e201f6b3`。[镜像 digest](go-kind-images.txt)
- kind v0.32.0，Kubernetes v1.35.0，Docker 29.6.0，ZooKeeper 3.9.7。使用新建的三节点 kind 集群，运行 `hack/test-e2e.sh` 的 19 个 Ginkgo 场景。19 通过，0 失败，0 跳过，耗时 1271.151 秒，脚本已清理集群。[原始输出](go-kind.log)

该结果覆盖固定 Go 基线现有 Ginkgo 场景。完整 Go/Rust 对照、滚动期间的连续可用性、故障注入与切换回退使用后续独立验收。

## 适配器与差分

- Go / Rust 六套 JSONL 分别执行 61、31、64、48、118 和 16 条，合计每边 338 条，0 跳过，0 差异。
- Kubernetes 1.34.1 三套 envtest、本地真实 kube-rs API 探针及 Go 的 API 测试通过。[envtest 原始输出](envtest.log)
- ZooKeeper 3.9.7 的 digest、SASL/TLS 和提交后超时各用 Go 与 Rust 独立 ensemble，3 组最终观测一致。日志记录故障时刻、znode 版本及回复码，并保留连接丢失的中间观测。[ZooKeeper 原始输出](ensemble-parity.log)

## certtool 进程与 API

Go 与 Rust 分别执行 28 项 CLI、1 项离线证书、19 项真实 Kubernetes 1.34.1 API 场景，各 48 项，0 跳过，0 差异。探针在写入前使读取版本过期，真实 API 返回 422 并拒绝陈旧 CA 注入，返回 409 后两边均重新读取 Secret 并保留并发更新。[原始输出](certtool-parity.log)

## Manager 进程差分与回归

- Go 与 Rust Manager 分别执行 12 项 CLI 和 52 项 Kubernetes 1.34.1 运行观测，各 64 项，0 跳过，0 差异。运行观测含 30 个通过真实 HTTPS 发送的 AdmissionReview，6 个探针端点、2 个证书 Gauge、8 项进程/请求指标以及命名空间隔离、状态、前台删除和 SIGTERM。[Manager 原始输出](manager-parity.log)
- 六套既有 Go/Rust 对照重新执行，合计每边 338 项，0 跳过，0 差异。Kubernetes 1.34.1 的 CRD、资源、控制器与 certtool API 验收重新通过。[复跑输出](rust-regression.log)

## Go → Rust → Go 本地切换

Kubernetes 1.35.0、ZooKeeper 3.9.7。固定 Go 镜像启动 ZooKeeper，用 Docker scratch 中的原生 Rust 调试构建切换 Manager 并回退。持续客户端在 57 秒内完成 185 次成功写入，最后读回 185。两次均收到新镜像 Pod 的 Lease 持有者，重新调谐发现 ConfigMap。切换前后 3 个成员、配置版本 `100000000`、ZooKeeper Pod 与 PVC UID、PV 名称、Pod revision 和 webhook CA SHA-256 比对一致。[原始日志](cutover-parity.log)

## Helm

两个 Rust 入口与 Kubernetes 1.35.0、Helm 3.14.1 使用同一测试镜像 `zookeeper-operator:rust-gnu-cutover`，index `sha256:5e2c7e98a7b1c3d0fad0602a32fabe4a9afaf41a166b118e196000b60e8a9ae0`。干净安装、预期失败的原子安装、服务账号权限、升级/回退、原 CA 续签、签发 Secret 恢复、双 CA 换根、双 Manager 挂载热更、错误信任拒绝、卸载重装全部通过。[原始输出](rust-helm.log)

## 静态发布构建

Rust 1.96.0 Alpine 构建阶段采用本机已下载的 Cargo registry cache，最终 scratch 镜像沿用 `Dockerfile.rust` 的布局，两个程序以 UID/GID 65532 启动。镜像 `zookeeper-operator:rust-native-verified`，index `sha256:9d444cb1a1820b8de5fd14f970fee022c5cda4595f2a043067acd33eb380dd8d`，linux/amd64 manifest `sha256:e4f972569919144b5869308ed1c9a0a8fc6d09d4e84e7335c8782a613fa56a43`。

- `/manager` SHA-256 `5fbd4ef7d7f363b3baa2ceee2942fad10ee4246201f0a0a3e1f607c36c679c02`
- `/certtool` SHA-256 `62b130148832d170227149e84a22c3e7075d0be73302b4dcf4c995adcf2aabb7`

镜像中导出的两个 ELF 均为 x86-64 static PIE，并直接执行各自的进程差分。Manager 64 项、certtool 48 项，每边均 0 跳过、0 差异。[构建](rust-native-build.log) · [进程对照](release-process-parity.log)

早期 GNU 测试镜像的 19 项中有 1 项缺少调谐计数器，JAAS 账户 Secret 更换用例因此无法通过该计数器断言。发布构建已通过进程级计数器对照，并单独记录整个 kind 套件的结果。[早期摘录](rust-preview-kind.txt)

静态发布镜像复跑 Go → Rust → Go。Rust 期间强制移除持有 Lease 的 Pod，继任者约 18.2 秒后获取 Lease 并完成发现 ConfigMap 调谐。测试累计 298 次成功写入并逐次回读，最大成功间隔 358.5 ms，0 次瞬态操作错误，回退后读回 298。ZooKeeper 成员、配置版本、Pod/PVC/PV 和 webhook CA 比对一致。[发布镜像切换原始记录](release-cutover-parity.log)

## Helm 错误投影与成员缩容故障

- 固定 Go 与 Rust 静态发布镜像均通过 Helm 生命周期。测试注入证书与私钥错配，等待两副本各自报错，再验证两副本仍返回安装时的证书，真实准入继续通过。随后验证续签、签发 Secret 恢复、双 CA 换根、升级回退与卸载重装。[Go Helm](go-helm.log) · [Rust Helm](release-helm.log)
- 通过 Kubernetes ValidatingAdmissionPolicy 在测试中阻断 StatefulSet 副本数更新。Go 与 Rust 各执行计划中的 1 个故障场景。两边均在 ZooKeeper 已提交 `[1,2]`、StatefulSet 仍为 3 副本时强制移除 Manager leader。继任者在同一限制下尝试恢复，移除限制后缩容为 2 个副本，保留 3 个 PVC UID，且未产生新的 ZooKeeper 成员版本。Go 成功读写 87 次，最大间隔 2.671 s；Rust 成功读写 90 次，最大间隔 1.290 s。[Go 故障](go-shrink-recovery.log) · [Rust 故障](rust-shrink-recovery.log)
- 固定 Go TLS 叶证书滚动期间成功读写 201 次，最大间隔 1.805 s，发生 3 次瞬态操作错误。Rust 发布镜像相同场景成功读写 221 次，最大间隔 1.550 s，发生 1 次瞬态操作错误。[Go TLS 专项](go-tls-continuity.log) · [Rust 全量日志](release-kind.log)
- 真实 `/metrics` 的名称与类型采样比较发现 20 个公共系列。用户书面批准豁免本次的 134 个 `go_*`，其余仍有 14 个缺失和 1 个新增，指标差分脚本按放行规则返回非零。[全部名称与类型](metric-families.txt) · [豁免后差分](metric-family-parity.log)

CI 的指标步骤复用 Manager 进程对照时的实收 `/metrics` 清单。envtest 通过 `--leader-elect=false` 启动，两边各少一个 Lease leader Gauge，门禁在该环境同样给出 134 项获批豁免、14 项缺失、1 项新增。[本地 CI 同路径门禁](ci-metrics-gate-local.log)

用户随后批准豁免 kube-runtime 5.3.0 未导出的 11 个框架指标和 Rust 进程采集器未导出的 3 个进程指标，并批准 Rust 新增的 `process_threads`，Rust 代码不变。对同一份 kind 采样重放门禁：同名同类型 20 个，批准缺失 148 个，未批准缺失 0 个，批准新增 1 个。[放行后门禁](metric-family-parity-approved.log) 按 CI 同路径重新执行 Manager 进程对照后，envtest 样本的门禁同样给出 148 项获批豁免、0 项未批准差异和 1 项获批新增。[放行后 CI 同路径门禁](ci-metrics-gate-approved.log)

静态发布镜像的 JAAS 专项重跑通过。该用例先等待调谐计数稳定，再替换同名、不同 UID 的 immutable 账户 Secret。新一轮调谐在用例时限内起动，滚动后新账户可读出原 znode，旧账户认证失败。[JAAS 回归](rust-jaas-targeted.log)

本地 kind 主套件使用环境已有的 kubectl 1.31.9，Go 与 Rust 的 Kubernetes server 均为 1.35.0。另以 kubectl 1.34.1 直连该服务器，验证 `/readyz`、服务端 dry-run 准入和经 Service 代理读取证书指标。CI 安装 kubectl 1.35.0。[镜像和服务端版本](release-kind-images.txt) · [受支持客户端检查](kubectl-supported-smoke.log)

## 静态发布镜像 kind 全量

在隔离的三节点 Kubernetes 1.35.0 kind 集群，以 ZooKeeper 3.9.7 运行固定 Go 基线的 19 项生命周期场景。Rust 静态发布镜像执行 19 项，通过 19 项，0 失败，0 跳过，耗时 1307.314 秒。固定 Go 基线的独立全集群运行同样通过 19 项，0 失败，0 跳过。新增的成员缩容故障作为专项在两套隔离集群分别执行并通过。 [Go 全量](go-kind.log) · [Rust 全量](release-kind.log) · [Rust 镜像及集群版本](release-kind-images.txt)
