# 安装选项与开发测试

本地首次运行见[快速开始](../README.md#快速开始)。下面两种安装方式各自使用全新环境，不能在同一集群混装。安装账户需要创建 CRD、Webhook 配置及 RBAC 的权限。

## Helm 部署到已有集群

使用 Helm 3.19、Kubernetes 1.34+。将当前源码构建的镜像发布到节点能访问的仓库，提前创建工作负载命名空间。下例假定该命名空间为 `default`，请将镜像和标签替换为实际值。

```bash
helm install zookeeper-operator ./charts/zookeeper-operator \
  --namespace zookeeper-operator-system --create-namespace --atomic --timeout 5m \
  --set image.repository=YOUR_REGISTRY/zookeeper-operator --set-string image.tag=YOUR_TAG
kubectl create --dry-run=server -f config/samples/zk_v1alpha1_zookeepercluster.yaml
```

- 通过 [values.yaml](../charts/zookeeper-operator/values.yaml) 的 `watchNamespace` 和 `clusterDomain` 配置监控范围和 DNS 域。工作负载与 release 使用不同命名空间，示例和证书 SAN 也要同步修改。
- 私有镜像的拉取 Secret 放在 release 命名空间，指定 `--set 'imagePullSecrets[0].name=registry-credentials'`。业务镜像另用 [spec.imagePullSecrets](../config/samples/README.md#私有仓库拉取)。
- 两个以上可调度节点可设置 `--set highAvailability=true,replicaCount=2`，让 manager 跨节点部署。多个副本提供准入服务，选出的 leader 负责调谐。ZooKeeper 成员分布由 CR 单独控制。
- Chart 用 Hook 初始化证书并注入 CA，CronJob 负责续签。请保留 Hook，先验证准入，再创建业务实例。卸载前先处理 CR 和保留数据。卸载保留 CRD 和证书 Secret，详见[证书手册](design/0004-webhook-certificates.md)。

## Kustomize 开发部署

准备 Go 1.27.5 或更高版本、Docker、kubectl 和独立测试集群。Makefile 读取 [go.mod](../go.mod) 选择精确工具链。先确认 kubectl 上下文。

```bash
make build
make docker-build
# 把 zookeeper-operator:dev 导入目标节点后再执行
make deploy
kubectl create --dry-run=server -f config/samples/zk_v1alpha1_zookeepercluster.yaml
kubectl get sc
# 仅在有 local-path 类时直接使用
make sample
kubectl -n default get zk -w
```

默认镜像在 [manager 清单](../config/manager/manager.yaml) 中指定。修改 [RoleBinding](../config/rbac/service_account.yaml) 的工作负载 namespace 时，[Kustomize](../config/default/kustomization.yaml) 会同步 manager 环境变量和 Webhook 选择器。开发部署用 `certtool` 引导证书和注入 CA，没有 Helm 的定时续签任务。`make undeploy` 会删除包含 CRD 的资源，请只在可丢弃的环境使用。

## 对照 CI 选择测试

[CI 工作流](../.github/workflows/ci.yaml) 在 kind 上分别用 Kubernetes 1.34.3 搭配 ZooKeeper 3.8.4、Kubernetes 1.35.0 搭配 ZooKeeper 3.9.7 跑完整样例。修改 API 类型或标记后检查生成的 Go、CRD、RBAC、Webhook 及 Chart 副本，一并提交。CI 在干净检出上要求生成后工作区无变化。

```bash
make fmt vet test generate manifests test-helm
make test-envtest
go test -race ./...
go run honnef.co/go/tools/cmd/staticcheck@v0.8.2 ./...
go run golang.org/x/vuln/cmd/govulncheck@v1.9.0 ./...
git status --short
make test-e2e
make test-e2e-helm
```

未设置 `KUBEBUILDER_ASSETS` 时，`make test` 跳过 `TestAPIServer`。CI 单独执行 `make test-envtest`，首次运行会用 `setup-envtest` 获取 Kubernetes 1.34.1 的测试二进制，获取失败会使任务失败。离线运行时可将 `KUBEBUILDER_ASSETS` 指向已有的二进制目录。envtest 启动独立的 API Server 和 etcd，测试负责模拟 StatefulSet 和 PDB 控制器的状态更新。

普通 Go 测试不会创建 kind 集群。E2E 脚本使用独立 kubeconfig，需要 Linux、Docker、kind、kubectl、OpenSSL 和 curl。默认 kind 节点为 v1.35.0。[示例套件](../hack/test-e2e.sh) 使用三个节点和认证镜像仓库，每份示例对应一个场景。LoadBalancer 测试模拟分配地址，未验证云端流量。[Helm 套件](../hack/test-e2e-helm.sh) 单独检查安装和证书生命周期。

```bash
E2E_LABEL_FILTER=client-auth make test-e2e
E2E_LABEL_FILTER='graceful || shrink-recovery' make test-e2e
KIND_NODE_IMAGE=kindest/node:v1.34.3 ZK_TAG=3.8.4 make test-e2e
go test ./internal/controller -run TestPlan
go test -race ./...
KUBEBUILDER_ASSETS=/path/to/envtest/bin make test-envtest
```

需要重放用例顺序时，将日志中的 Random Seed 传给 `ZK_E2E_SEED`。筛选标签会改变执行集合，随机种子也无法复现网络时序。排查连接失败时，保留客户端首个异常、目标地址和时间，再对照成员状态、Service 和 EndpointSlice。
