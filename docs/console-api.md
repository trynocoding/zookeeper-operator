# Console 查询实例配置

`GET /api/v1/namespaces/{namespace}/zookeeperclusters/{name}/configs`

可将 [OpenAPI 3.1 契约](console-openapi.yaml) 导入 Console 客户端工具。

接口默认关闭。启用后，Console 后端通过 HTTPS 和 HTTP Basic 访问 Operator 的 Webhook Service，使用独立的 8443 端口。443 只用于准入请求。所有 manager 副本都能处理查询。健康探针和准入请求沿用原有路径。

## 启用

按 [快速开始](../README.md) 准备镜像和新集群。安装 Helm release 时，先在 **Operator 所在命名空间** 创建专用 Secret。下面的 Bash 命令从终端读取密码。

```bash
ns=zookeeper-operator-system
kubectl create namespace "$ns"
read -rsp 'Console password: ' password; echo
printf %s "$password" | kubectl -n "$ns" create secret generic zk-console --type=kubernetes.io/basic-auth \
  --from-literal=username=console --from-file=password=/dev/stdin
unset password
helm install zookeeper-operator ./charts/zookeeper-operator -n "$ns" \
  --set-string image.tag=dev --set-string api.basicAuthSecret=zk-console --wait
```

使用 Kustomize 时，先按上面的步骤创建命名空间和 Secret，再按[安装流程](development.md) 执行 `make deploy DEPLOY_CONFIG=config/console`。网络策略可以单独限制 8443，只允许 Console 后端访问。

### 凭据和权限

- `--api-bind-address` 为空时关闭服务。启用时必须显式指定单个 `--watch-namespace` 和 `--api-auth-dir`。账号能读取该命名空间所有受管集群的静态配置，Console 需要自行校验终端用户权限。
- Secret 以只读卷挂载。用户名和密码须为非空 UTF-8 文本，不能含控制字符或末尾换行，用户名不能含冒号。缺失或无效时接口返回 503，控制器和准入仍可工作。挂载配置中的 `optional: true` 仅允许缺少 Secret 时 Pod 启动，认证始终强制执行。
- 更新同名 Secret 即可轮换。每次请求读取卷中当前凭据，kubelet 将新版本投射到 Pod 前，旧凭据仍然有效。多个副本可能在不同时间切换。紧急吊销时先通过网络策略限制访问，并逐副本确认旧凭据失效。
- 每个 manager 副本对整个接口共享每秒 20 次、突发 40 次的请求额度，认证失败也计入。收到 429 时遵循 `Retry-After`。这是本项目的初始配置，未做容量压测。

## 发起请求

创建名为 `zk` 的示例集群后，用下面的命令取得 Service DNS 和公开的 CA 证书。Console 只需要信任该 CA，无需读取签名私钥。CA 更换时同步更新信任。

```bash
webhook=zookeeper-operator-validating-webhook-configuration
service=$(kubectl get validatingwebhookconfiguration "$webhook" \
  -o jsonpath='{.webhooks[0].clientConfig.service.name}')
kubectl get validatingwebhookconfiguration "$webhook" \
  -o jsonpath='{.webhooks[0].clientConfig.caBundle}' | base64 -d > console-ca.crt
host="$service.$ns.svc"
path=/api/v1/namespaces/default/zookeeperclusters/zk/configs
echo "https://$host:8443$path"
kubectl -n "$ns" port-forward "service/$service" 18443:8443 &
forward_pid=$!
# 等待终端打印 Forwarding 后执行，curl 会提示输入密码。
curl --fail-with-body --cacert console-ca.crt --noproxy '*' \
  --resolve "$host:18443:127.0.0.1" -u console "https://$host:18443$path"
kill "$forward_pid"
```

集群内直接访问上面打印的 HTTPS 地址，使用同一 CA。请将凭据保存在 Console 后端。

## 解读响应

以下 JSON 省略了部分文件内容。按 `configs[instance.configHash]` 读取文件。相同版本只传输一次。

```json
{
  "namespace": "default",
  "name": "zk",
  "instances": [
    {"podName": "zk-0", "myid": 1, "configHash": "d4f94e126d18ccfd"},
    {"podName": "zk-1", "myid": 2, "configHash": "06f622c69c3afac3"},
    {"podName": "zk-2", "myid": 3, "configHash": "06f622c69c3afac3"}
  ],
  "configs": {
    "d4f94e126d18ccfd": {"zoo.cfg": "…\nmaxClientCnxns=87\n…", "logback.xml": "…"},
    "06f622c69c3afac3": {"zoo.cfg": "…\nmaxClientCnxns=60\n…", "logback.xml": "…"}
  }
}
```

- `instances` 按 Pod 序号排列，包含当前受管的 Pending 和 Terminating Pod。尚未创建 Pod 或已缩到零时返回空数组。`myid` 由序号加一推算。
- 文件来自各 Pod 引用的静态 ConfigMap。例如在 ZooKeeper 3.9.7 上，启动后工作副本中的 `dynamicConfigFile` 可以变为带版本号的路径，接口仍返回下发的 `/data/zoo.cfg.dynamic`。接口没有读取容器文件、进程内配置或 Secret。请勿在 `spec.config.extra` 等静态配置中写入敏感值，文件内容会原样返回。
- 查询读取 controller-runtime 的本地缓存，存在同步延迟，多种资源之间没有原子快照。更新期间可同时看到多个版本。配置哈希一致不能证明所有进程都已加载文件或就绪，请另查 CR 状态。
- 若引用缺失、归属或内容校验失败，该实例返回 `"error":"ConfigUnavailable"` 并省略 `configHash`。其他实例仍可用，Console 可以稍后重试。

| HTTP 状态 | 含义 |
| --- | --- |
| 200 | 成功，逐项检查实例的 error |
| 400 | 命名空间或 CR 名不合法 |
| 401 | 凭据缺失或错误，附带 WWW-Authenticate |
| 403 | 超出 watch namespace |
| 404 | CR 或路由不存在 |
| 405 | 请求方法不支持 |
| 429 | 超出请求额度 |
| 500 | 服务内部错误 |
| 503 | 认证配置不可用、缓存读取失败或超时 |

错误使用 [RFC 9457](https://www.rfc-editor.org/rfc/rfc9457.html) 的 `application/problem+json` 格式，例如 `{"status":404,"title":"Not Found","detail":"ZookeeperCluster not found"}`。客户端根据 HTTP 状态码处理，避免匹配错误文本。
