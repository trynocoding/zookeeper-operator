# 创建集群前要决定什么

先确定存储布局、是否启用 TLS、是否强制认证。这些设置创建后不能切换。部署前可用 `kubectl explain zk.spec --recursive` 查看已安装的 API，或核对[字段定义](../api/v1alpha1/zookeepercluster_types.go)。要测试组合配置，对准备好的文件执行 `kubectl create --dry-run=server -f 文件名`。

## 容量和副本

默认 3 副本，镜像为 `zookeeper:3.9.7`。名称须符合 DNS-1035 label，最长 54 个字符。默认数据卷每个成员 20Gi，基础示例显式改为 5Gi。独立事务日志卷也按成员分配，例如[五成员示例](../config/samples/zk_production.yaml)共申请 5 × (20Gi + 10Gi) = 150Gi，尚未计入存储系统自身冗余。

- `spec.storage.data` 挂载到 `/data`，可选的 `transactionLog` 挂载到 `/datalog`。只支持 Filesystem。省略存储类时依赖集群默认类。
- 创建后固定存储类、访问模式、卷模式、临时卷开关和独立日志卷的有无。持久卷只能[增大容量](operations.md#在线扩容-pvc)。
- 临时卷使用 emptyDir，Pod 被替换时数据丢失。请仅用于[单节点演示](../config/samples/zk_single_node_dev.yaml)。持久卷默认保留，删除行为见[数据恢复](recovery.md)。

## 资源与调度

`resources` 原样传给 ZooKeeper 容器。`jvm.heapSize` 不填时，Operator 取 memory limit 的 70%；没有 limit 时用 1Gi，最低 256Mi。

`jvm.extraOptions` 一个元素一个参数。元素里不能有空白，不能覆盖 `skipACL` 或 `superDigest`。

调度字段：`nodeSelector`、`tolerations`、`affinity`、`topologySpreadConstraints`、`priorityClassName`、`preStopDelaySeconds`、`terminationGracePeriodSeconds`。未设置 `scheduling.affinity` 时，默认优先把同一集群的成员分到不同 hostname；节点不足时仍允许同节点调度。显式配置 `affinity` 会替换默认规则。

可通过 `spec.availability` 选择高可用策略。

```yaml
spec:
  replicas: 3
  availability:
    mode: ZoneAware
    minDomains: 3
```

- `Preferred` 为默认策略，采用上面的软反亲和规则。
- `Strict` 在已有 affinity 上追加硬反亲和，同集群每个 hostname 只允许一个成员。节点不足时新 Pod 保持 Pending。
- `ZoneAware` 在 Strict 基础上为 `topology.kubernetes.io/zone` 增加 `DoNotSchedule`、`maxSkew: 1` 的分布约束。仅此模式可设置 `minDomains`，默认 3。需要节点带 zone 标签且调度器支持 minDomains。请勿同时自定义相同的硬 zone 分布约束。

**启用 ZoneAware 前先核对可用区数量。** 如果符合调度条件的 zone 少于 `minDomains`，调度器按 0 计算全局最小值。配合 `maxSkew: 1`，新建集群时每个 zone 最多能放一个成员。例如只有两个可用 zone 且沿用默认值 3 时，即使有五台节点，五副本集群也最多只能调度两个成员，无法形成三票多数派。扩容时，待加入的 Pod 如果一直 Pending，控制器会等待它同步，原有投票配置不会因这次调度失败而扩大。

可用 `kubectl describe pod <Pending 的 Pod>` 查看调度事件。确认节点标签、亲和性和卷绑定后，补足可用区，或根据实际容灾要求调整策略。降低 `minDomains` 会改变允许的成员分布。

切换策略会改变 Pod 模板，沿用升级审批和 quorum 保护。先核查节点数量及本地卷的节点绑定，避免重建后 Pod 无法调度。`TopologyReady` 以受管 Pod 的实际 nodeName 判断是否分散到不同节点，不验证物理机房或 zone 标签。用 `kubectl get pods -o wide` 和 `kubectl get nodes -L topology.kubernetes.io/zone` 复核。

从私有仓库拉取 ZooKeeper 镜像时，在同一命名空间创建 `kubernetes.io/dockerconfigjson` Secret，再设置 `spec.imagePullSecrets: [{name: regcred}]`。凭据用于主容器和 init 容器，不会修改 ServiceAccount。

Pod 默认非 root（uid/gid 1000）、只读根文件系统、丢弃全部 capability、RuntimeDefault seccomp、不挂 ServiceAccount token。

## 给 ZooKeeper Pod 添加平台标签和注解

平台需要按租户筛选 Pod、按工单号追踪变更时，可在 CR 中显式配置以下字段。所有成员共用这组值。CR 自身的 `metadata.labels` 和 `metadata.annotations` 不会自动复制到 Pod。

```yaml
spec:
  podMetadata:
    labels:
      platform.example.com/tenant: "team-a"
    annotations:
      platform.example.com/ticket: "CHG-1024"
```

自定义标签不会加入 StatefulSet 或 Service 的选择器。请使用平台自己的域名前缀，Operator 写入的同名标签和注解优先。

**修改或删除生效的键会改变 Pod 模板版本。** 已有 Pod 需要按[升级策略](operations.md#扩缩容与升级)逐个重建，滚动期间可能同时存在新旧值。避免把频繁变化的状态写入这些字段。

以 `default` 命名空间的 `zk` 为例，按集群标签列出所有成员，检查是否有 Pod 缺少平台字段。

```bash
kubectl -n default get pods -l app.kubernetes.io/instance=zk -o json |
  jq -r '.items[] | [.metadata.name, .metadata.labels["platform.example.com/tenant"], .metadata.annotations["platform.example.com/ticket"]] | @tsv'
```

## 服务端配置

常用 zoo.cfg 键有强类型字段：

- 时间和会话：`tickTime`、`initLimit`、`syncLimit`、`maxClientCnxns`、`globalOutstandingLimit`。
- 事务和快照：`snapCount`、`preAllocSize`、`autopurge.snapRetainCount`、`autopurge.purgeInterval`。
- 端点：`adminServer.enabled/port`、`metrics.enabled/port`、`fourLetterWordWhitelist`。

`config.extra` 接长尾键，最多 128 个。事务日志保留 ZooKeeper 默认的同步刷盘策略，禁止通过 `config.extra.forceSync` 或 `jvm.extraOptions` 的 `-Dzookeeper.forceSync` 覆盖。Operator 自己管理的键、`server.*`、`group.*`、`weight.*` 不能写在里面。

明文模式可关闭 AdminServer。关闭后，探针和状态观测改用四字命令（4lw），白名单必须保留 `ruok` 和 `srvr`。

日志级别支持 TRACE、DEBUG、INFO、WARN、ERROR，格式支持 plain 和 json。json 只是 logback pattern 的近似，不做字段转义。

init 容器把 ConfigMap 中的静态配置复制到 `/data/conf`。ZooKeeper 在数据卷上维护动态成员文件和 `dynamicConfigFile` 指针。使用持久卷时，Pod 重建后仍可读取原配置。

`autopurge.purgeInterval` 以整小时为单位，`0` 关闭。AdminServer 默认 8080，Prometheus 默认 7000，启用时避免与客户端、仲裁 2888、选举 3888 等端口冲突。内置 metrics 可供抓取，`serviceMonitor` 和 `prometheusRule` 暂未实现，设为 true 会被拒绝。

修改前对照[调优示例](../config/samples/zk_config_tuning.yaml)和[准入校验](../internal/webhook/v1alpha1/zookeepercluster_webhook.go)。监听、认证、TLS、动态成员和超级用户相关参数由 Operator 管理。每个 JVM 选项只能包含一个参数。

## 服务与发现

四个 Service 的用途：

- `headless`：给成员互相发现用，发布未 Ready 地址；包含 client/quorum/election，以及启用时的 admin/metrics 端口。
- `client`：客户端入口，默认 ClusterIP，可改 NodePort 或 LoadBalancer，支持注解。
- `admin`：AdminServer 入口，固定 ClusterIP，支持注解。
- `metrics`：Prometheus 抓取入口，固定 ClusterIP。

客户已规划节点端口时，可在 [NodePort 示例](../config/samples/zk_service_nodeport.yaml) 中指定端口，例如：

```yaml
spec:
  services:
    client:
      type: NodePort
      nodePort: 30281
```

客户端通过可达的节点地址和端口（如 `<NodeIP>:30281`）连接。集群内 Service 端口仍为明文 `2181` 或 TLS `2282`。请限制允许访问的来源，使用 TLS 时确保连接地址在证书 SAN 中。

- 仅 `type: NodePort` 可填写 `nodePort`。新建时省略该字段由 Kubernetes 分配。移除该字段不保证换号。如需改号，直接指定新值，并同步更新外部客户端和防火墙规则。切回 `ClusterIP` 时同时删除该字段。
- 端口必须在目标集群的 NodePort 范围内且未被占用。CR 通过校验后，API Server 在写入 Service 时才分配端口。失败时 Operator 会重试指定值，错误见 `status.operation.message`。新建失败不会自动换号，更新失败时原 Service 保留旧端口。
- 用 `kubectl get svc <集群名>-client` 核对实际映射。NodePort 不会自动发布外部地址，需自行选择客户端可达的节点地址。

discovery ConfigMap 的内容：

```yaml
ZOOKEEPER: "zk-client.default.svc.cluster.local:2181"
ZOOKEEPER_HOSTS: "zk-0.zk-headless.default.svc.cluster.local:2181,..."
ZOOKEEPER_PORT: "2181"
ZOOKEEPER_TLS: "false"
ZOOKEEPER_CHROOT: ""
ZOOKEEPER_DISCOVERY_HASH: "..."
```

`status.endpoints` 和 `status.discovery.hash` 也会写一份，消费者不一定要读 ConfigMap。

当 client Service 是 `LoadBalancer` 且已分配地址时，`status.endpoints.external` 和 discovery 的 `ZOOKEEPER_EXTERNAL` 才会发布外部连接串，例如 `192.0.2.10:2181,zk.example.com:2181`。地址读取自 Service 的 `status.loadBalancer.ingress`（IP 或 hostname），不会替换内部的 `ZOOKEEPER`。地址撤销后，外部连接串也会移除。

## 客户端安全

以下两项可以独立启用。它们与 API Server 调用 [Webhook 使用的证书](design/0004-webhook-certificates.md)分开管理。默认部署不创建 NetworkPolicy，请限制对管理端口和业务端口的访问。

### 为客户端启用 TLS

创建集群前，在同一命名空间准备证书和未加密的私钥。`tls.crt` 应为 PEM，叶证书在前，后接中间证书；`ca.crt` 是 PEM 信任链。证书 SAN 必须包含内部客户端 Service 的完整域名（示例为 `zk-tls-client.default.svc.cluster.local`）。如客户端使用 `ZOOKEEPER_HOSTS` 或外部连接串，也要为其访问的每个 hostname/IP 提供对应的 SAN。

```bash
kubectl -n default create secret generic zk-tls-server --type=kubernetes.io/tls \
  --from-file=tls.crt=server.crt --from-file=tls.key=server.key --from-file=ca.crt=ca.crt \
  --dry-run=client -o json | jq '.immutable = true' | kubectl create -f -
kubectl apply -f config/samples/zk_client_tls.yaml
```

示例创建独立集群 `zk-tls`，不会修改快速开始中的 `zk`。要生成测试证书、验证连接或演示续期，见[客户端 TLS 示例](../config/samples/README.md#客户端-tls-和证书续期)。客户端 Service 和 discovery 改用 `2282`，`ZOOKEEPER_TLS=true`；客户端仍需启用 ZooKeeper TLS 并信任 `ca.crt`。LoadBalancer 应保留 TCP 透传，让客户端与 ZooKeeper 建立 TLS。`2181` 仅绑定到 Pod 的 `127.0.0.1`，不发布到集群网络；该回环地址用于 ZooKeeper 3.8+ 动态成员配置。TLS 模式必须保留 AdminServer，供 Operator 观测成员状态。Quorum、选举和 AdminServer 流量不加密，不要求客户端证书（不是 mTLS）。

TLS 模式在创建时确定，不能给已有明文 ensemble 原地开启。证书到期前，以相同的 `ca.crt` 创建**新名字**的不可变 Secret，再修改 `spec.clientTLS.secretName`。Operator 验证证书后按现有 quorum 门禁滚动；完成前保留旧 Secret。不要删除后重建同名 Secret，也不要在此流程中更换 CA。若在线证书已过期，Operator 不能通过 TLS 验证成员并自动滚动，请在过期前续期。

### 为客户端启用 JAAS 用户名、密码认证

创建集群时设置 `spec.clientAuth.usersSecretName`，指向同 namespace、类型为 `zookeeper.operator.io/jaas-users` 的不可变 Secret。每个键是用户名，值是密码。Operator 通过私有 Secret 挂载服务端 JAAS 文件；业务客户端使用 SASL `DIGEST-MD5` 登录，匿名、错误密码及仅使用 `addauth digest` 的连接都不能执行 znode 操作。Java 客户端（包括 `zkCli`）必须设置 `-Dzookeeper.fips-mode=false` 才会使用 `DIGEST-MD5`，否则按匿名连接处理并被拒绝。未配置 `clientAuth` 时不强制认证，已有 znode ACL 仍生效。

认证模式创建后不可切换，避免滚动期间出现一部分成员允许匿名访问。账号变更有两种方式：使用新名称的不可变 Secret 并修改 `usersSecretName`，或删除后用同名重建；两种方式都会触发滚动更新。如需不断服务地轮换凭据，先让新旧两个账号并存，迁移客户端和必要的 ACL 后再移除旧账号。账号 Secret 缺失或不符合要求时，Operator 会在状态中报错，暂停工作负载变更，并继续按需收紧 PDB。已运行的 Pod 继续使用已有的 JAAS 文件。Operator 生成的历史 JAAS Secret 随 CR 删除；如需提前清理，先确认不再有 Pod 或 StatefulSet 模板引用。`DIGEST-MD5` 不加密业务流量，建议与 `clientTLS` 一起启用。为此服务端会关闭 ZooKeeper 的 FIPS 兼容模式，不能用于要求保留该模式的环境；关闭后默认 TLS 协议变为 TLSv1.3（仍接受 TLS 1.2 客户端），Java 客户端关闭该模式后还会按证书 SAN 校验连接的主机名。详见 [JAAS 示例](../config/samples/README.md#客户端-jaas-认证)。
