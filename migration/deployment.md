# 使用 Rust Operator 镜像

`Dockerfile.rust` 构建包含 `/manager` 和 `/certtool` 的镜像，默认以 UID/GID 65532 运行。Go Oracle 固定为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。生产切换以[兼容契约](PARITY-CONTRACT.md)的放行结果和用户确认为前提。

## 构建与干净安装

```sh
make docker-build-rust IMG=zookeeper-operator:rust-dev
docker run --rm --entrypoint /certtool zookeeper-operator:rust-dev version
docker run --rm zookeeper-operator:rust-dev --help
```

Helm 沿用当前 Chart，为 `image.repository` 和 `image.tag` 设置同一个 Rust 镜像。Manager Deployment、签发与注入 Job 和续签 CronJob 都从该镜像启动。使用本地 kind 镜像时，先将镜像加载到节点并将测试 release 的 `image.pullPolicy` 设为 `Never`。仓库脚本可从干净集群复跑完整流程。

```sh
HELM_TEST_IMAGE=zookeeper-operator:rust-dev make test-e2e-helm
```

Kustomize 沿用 `config/default` 的资源。可在测试副本的 `kustomization.yaml` 加入镜像替换，并用 `make deploy` 指定副本目录和原生 `certtool` 路径。该命令先创建命名空间和证书，再应用现有 CRD、RBAC、Deployment 和 webhook 配置，随后注入 CA。

```yaml
images:
  - name: zookeeper-operator
    newName: zookeeper-operator
    newTag: rust-dev
```

```sh
make deploy DEPLOY_CONFIG=/path/to/test/config/default CERTTOOL=/path/to/certtool
```

## 切换与回退验收

[切换脚本](scripts/cutover-parity.sh)自动创建隔离的 kind 集群。它从固定 Go 镜像启动 3 个 ZooKeeper 成员，开启独立的持续写入客户端，按 `Go → Rust → Go` 顺序替换 Manager Deployment 镜像。每次替换都等待 Deployment 与 Lease 持有者交接。Rust 期间验证 Kubernetes 准入和 CA 注入复用，并通过删除发现 ConfigMap 验证获得 Lease 的进程实际调谐。回到 Go 后检查发现 ConfigMap 重建。每一步比较 ZooKeeper 配置原文的成员行和版本、PVC/PV 与 Pod UID、Pod revision 和 Webhook CA hash，最后读回客户端报告的值。

```sh
GO_OPERATOR_IMAGE=<固定Go镜像> \
RUST_OPERATOR_IMAGE=<Rust镜像> \
RUST_CERTTOOL=<Rust证书工具路径> \
bash migration/scripts/cutover-parity.sh
```

静态发布镜像的切换包含 Rust leader Pod 强制移除与接替。持续客户端完成 298 次写入和逐次回读，最大成功间隔 358.5 ms，回退后读回 298。测试的轮换对象为 Manager，ZooKeeper 成员滚动由独立生命周期套件检查。[发布镜像切换原始记录](evidence/2026-12-11/release-cutover-parity.log)
