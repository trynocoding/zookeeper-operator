# Go 包依赖与目录规模

基线为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。计数使用 `git ls-files` 与物理行数，包含空行、注释和生成文件。工作树已有未跟踪的 `.agents/`、`.claude/`、`skills-lock.json`，以及被忽略的 `.idea/`、`bin/`。这些内容属于本地工具、配置或构建产物，均未计入。

| 版本控制内路径 | 文件 | 行 | 用途 |
| --- | ---: | ---: | --- |
| 根目录 | 8 | 1,333 | Make、镜像、Go 模块、说明与许可 |
| `.github/` | 1 | 76 | CI 与两类 kind 测试 |
| `.opencodereview/` | 8 | 157 | 审查规则 |
| `api/v1alpha1/` | 3 | 1,365 | CRD 模型、GVK 注册及生成 deepcopy |
| `cmd/` | 3 | 257 | manager、指标注册、certtool |
| `internal/` | 43 | 9,734 | 资源构建、调谐、ZooKeeper、准入、PKI、版本 |
| `config/` | 30 | 3,478 | CRD、RBAC、manager、Webhook、Kustomize、18 个集群样例 |
| `charts/zookeeper-operator/` | 10 | 2,553 | 生成清单、模板与 values/schema |
| `docs/` | 5 | 1,546 | 设计及历史测试记录 |
| `hack/` | 2 | 330 | 临时 kind 生命周期与 Helm PKI 脚本 |
| `test/` | 7 | 1,560 | Helm、Ginkgo、外部 ZooKeeper 测试客户端 |
| 合计 | 120 | 22,389 | 全部受版本控制文件 |

| Go 包目录 | 手写生产或工具代码 文件/行 | 测试 文件/行 | 生成 文件/行 |
| --- | ---: | ---: | ---: |
| api/v1alpha1 | 2 / 716 | 0 | 1 / 649 |
| cmd | 2 / 141 | 0 | 0 |
| cmd/certtool | 1 / 116 | 0 | 0 |
| internal/build | 7 / 1,348 | 4 / 754 | 0 |
| internal/controller | 8 / 2,574 | 10 / 2,269 | 0 |
| internal/ensemble | 3 / 750 | 2 / 485 | 0 |
| internal/version | 1 / 11 | 0 | 0 |
| internal/webhook/v1alpha1 | 1 / 231 | 1 / 396 | 0 |
| internal/webhookcert | 3 / 540 | 3 / 376 | 0 |
| test/chart | 0 | 1 / 179 | 0 |
| test/e2e | 0 | 5 / 1,221 | 0 |
| test/e2e/client | 1 / 160 | 0 | 0 |
| 合计 | 29 / 6,587 | 26 / 5,680 | 1 / 649 |

手写代码的 6,587 行包含 160 行 E2E 工具，交付程序的手写基线为 6,427 行。Go 共 56 个文件、12,916 行。控制器占手写交付代码约 40%，约束最多的边界集中在调谐、ZooKeeper 会话和准入 PKI。

- `config/` 下有 `crd/bases`、`default`、`manager`、`rbac`、`samples`、`webhook`。Kustomize 从 default 汇总项目对象及命名规则。
- `charts/zookeeper-operator/` 下有 `crds`、`generated`、`templates`，配合 `Chart.yaml`、`values.yaml`、`values.schema.json`。Make 同步 CRD、RBAC、Webhook 清单。
- `docs/design` 有四份设计资料，`docs/ai` 有一份历史发布测试记录。`.opencodereview/rules` 与 CI 配置属于开发工具。 [Kustomize](../config/default/kustomization.yaml) · [Makefile](../Makefile#L52)

## 编译依赖

[实验验证] 使用 Go 1.27.4 在 linux/amd64 运行下列命令。箭头指向被导入包，虚线来自 `TestImports/XTestImports`。只展开仓库包。

```bash
go list -json -test ./...
go list -deps -json ./...
go list -deps ./cmd ./cmd/certtool
go list -deps -test ./...
go list -m all
go mod graph
```

```mermaid
flowchart LR
    M["cmd / manager"] --> A["api/v1alpha1"]
    M --> C["internal/controller"]
    M --> W["internal/webhook/v1alpha1"]
    M --> V["internal/version"]
    M --> P["internal/webhookcert"]
    T["cmd/certtool"] --> P
    T --> V
    C --> A
    C --> B["internal/build"]
    C --> E["internal/ensemble"]
    W --> B
    W --> A
    B --> A
    B --> E
    H["test/chart"] -.-> P
    G["test/e2e"] -.-> A
    G -.-> B
    U["test/e2e/client"]
```

`go list -deps -json ./...` 得到 834 个唯一包，其中标准库 236、仓库内 12、第三方 586，第三方包来自 59 个模块。两个交付入口的依赖并集为 831 个包。加入 `-test` 后有 988 个包或 Go 工具生成的测试变体。模块构建清单含主模块共 156 项，`go mod graph` 输出 701 条版本边。模块图包括传递依赖的版本要求，包图给出实际的导入边。

| Go 直接模块 | 版本 | 仓库消费者与边界 |
| --- | --- | --- |
| `k8s.io/api`、`k8s.io/apimachinery` | v0.34.1 | Kubernetes 对象、GVK、Quantity、条件、错误与字段校验。由 API、build、controller、webhook、webhookcert 和测试使用 |
| `k8s.io/client-go` | v0.34.1 | manager Scheme、controller 事件与 managedFields 转换、certtool API 与 kubeconfig、webhookcert 冲突重试 |
| `sigs.k8s.io/controller-runtime` | v0.22.4 | Manager、缓存/直读、工作队列、选主、指标、准入、测试 fake/envtest。ensemble 使用其日志上下文 |
| `k8s.io/utils` | v0.0.0-20250604170112-4c0f3b243397 | controller 与 E2E 的指针辅助 |
| `github.com/go-zookeeper/zk` | v1.0.4 | ensemble 的会话、Auth、Get、Reconfig、Create/Set，E2E client 的业务 znode 操作 |
| `github.com/prometheus/client_golang` | v1.22.0 | manager Webhook 证书到期 Gauge |
| `github.com/onsi/ginkgo/v2`、`github.com/onsi/gomega` | v2.22.0 / v1.36.1 | Ginkgo 端到端编排与断言 |
| `sigs.k8s.io/yaml` | v1.6.0 | 测试装载样例及 Helm 渲染结果。发布 YAML 由 API server、kubectl 或 Helm 消费 |

[源码核对] 仓库包由 Go 工具识别，版本以 [go.mod](../go.mod#L1) 和 [go.sum](../go.sum) 为准。构建和测试依赖分别见 [Makefile](../Makefile#L13)、[Dockerfile](../Dockerfile)、[CI](../.github/workflows/ci.yaml)。网络和持久化依赖见 [architecture.md](architecture.md)。
