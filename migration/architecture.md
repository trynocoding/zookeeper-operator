# Operator 的运行边界与状态所有权

基线为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。下文是源码核对，现场验证范围记录于 [可行性报告](feasibility-report.md)。

一个 Pod 可以处于 Ready，同时尚无法证明它与 leader 处在同一 ZooKeeper epoch。需要缩容时，成员从 `/zookeeper/config` 消失也早于 StatefulSet 可以安全减一的时刻。Go 控制器把 Kubernetes Ready、成员配置版本和新的 quorum 写入分别处理。Rust 架构应保持这些观测和动作之间的先后关系。[observe.go](../internal/controller/observe.go#L136) · [membership.go](../internal/controller/membership.go#L74) · [cluster_controller.go](../internal/controller/cluster_controller.go#L288) · [client.go](../internal/ensemble/client.go#L346)

## 从 API 请求到实际生效

```mermaid
flowchart TD
    A["kubectl / Helm / Kubernetes 客户端"] --> K["Kubernetes API server"]
    K -->|"AdmissionReview v1 HTTPS"| V["manager Webhook validator"]
    V -->|"allow/deny + field causes"| K
    K -->|"watch / cache / queue"| R["manager Reconcile"]
    R -->|"live GET/LIST + apply/status/eviction"| K
    R --> P["观察快照 → planner → 资源渲染"]
    P --> R
    R -->|"ZooKeeper session / 版本 CAS"| Z["ZooKeeper ensemble"]
    R -->|"AdminServer / TCP 4lw"| Z
    K --> S["StatefulSet / PDB / GC controllers"]
    S -->|"Pod、PVC、驱逐约束"| N["scheduler / kubelet / volume provisioner"]
    N -->|"挂载、init、探针、启动 JVM"| Z
    C["certtool / Helm jobs"] -->|"Secret / caBundle"| K
    K -->|"Secret volume 经 kubelet 刷新"| V
```

1. **manager 启动**。注册内建 API 及 CR Scheme，解析参数，创建 controller-runtime Manager，注入缓存 Client、直接 APIReader、事件记录器、域名。注册 reconcile、验证 Webhook、健康检查，再用信号 context 启动。Readiness 绑定 Webhook StartedChecker，源码层面可与 ZooKeeper 可用性分别观测。[cmd/main.go](../cmd/main.go#L23)
2. **入队与观察**。根 CR 以及 owned StatefulSet、Service、ConfigMap、Secret、PDB 的事件可触发调谐，Pod 通过实例 label 映射，更新关注 phase、Ready 和 revision。JAAS 账户 Secret 通过 namespace、type、引用名映射。调谐读 CR 后优先处理删除，首次加 finalizer 后重入，pause 仅写状态。正常路径读管理员凭据、live StatefulSet/POD/TLS/LB、ZooKeeper config 与成员状态。[cluster_controller.go](../internal/controller/cluster_controller.go#L92) · [观察入口](../internal/controller/cluster_controller.go#L788) · [注册](../internal/controller/cluster_controller.go#L1011) · [client_auth.go](../internal/controller/client_auth.go#L79)
3. **规划和执行**。`plan` 用持久 checkpoint、StatefulSet 和 ensemble 快照返回单步动作。调谐器检查 PVC、owner Identity、PDB、手动批准及 rollout 冲突，生成和应用资源，必要时执行版本化 Add/Remove、确认或 Pod 操作，然后 patch status 或重新入队。PDB API 写入之后仍需观测 PDB controller 已处理 generation。StatefulSet 采用 Parallel / OnDelete，Pod 创建由 Kubernetes 驱动，目标 revision 的更替由 Operator 选择。[membership.go](../internal/controller/membership.go#L12) · [cluster_controller.go](../internal/controller/cluster_controller.go#L158) · [PDB gate](../internal/controller/cluster_controller.go#L545) · [statefulset.go](../internal/build/statefulset.go#L180)
4. **certtool 是独立入口**。运行 `bootstrap`、`inject-ca`、`renew`、`new-root`、`version`。前三个分支通过 client-go 管理 Secret 或 ValidatingWebhookConfiguration，文件输入由 `--ca-file` 指定。new-root 在新目录输出离线材料。Helm hooks/CronJob 调用该 CLI，manager 挂载 serving Secret 并读取到期指标。[cmd/certtool/main.go](../cmd/certtool/main.go#L20) · [reconcile.go](../internal/webhookcert/reconcile.go#L123) · [Helm Jobs](../charts/zookeeper-operator/templates/webhook-jobs.yaml) · [指标](../cmd/webhook_metrics.go#L14)

## 运行依赖和状态归属

| 边界 | 接口、数据与状态所有者 |
| --- | --- |
| Kubernetes API | HTTPS REST、list/watch、status/scale、JSON Merge Patch、JSON Patch、Server-Side Apply（SSA）、pod eviction、事件、Lease。API server 保存 CR、对象/UID/resourceVersion、Secret 及 Lease。StatefulSet、PDB 和 Service 控制器分别写运行状态，存储供给方绑定 PVC。 [资源应用](../internal/controller/cluster_controller.go#L582) · [RBAC](../config/rbac/role.yaml) · [CRD](../config/crd/bases/zookeeper.operator.io_zookeeperclusters.yaml) |
| ZooKeeper 客户端 | TCP 二进制会话，默认明文 2181，TLS 时外部 2282。协议含 digest AddAuth、可选 SASL DIGEST-MD5、Get、增量 Reconfig、Create/Set。`/zookeeper/config` 持有权威成员和十六进制版本，`/.zookeeper-operator-membership` 持有确认写。客户端 TLS 采用服务端认证，Go 校验配置最低 TLS 1.2，对 Pod IP 拨号并以 client Service FQDN 校验证书。Pod 的明文端口只绑定回环，quorum 链路保持原部署模式。 [ensemble/client.go](../internal/ensemble/client.go#L31) · [API 端口](../api/v1alpha1/zookeepercluster_types.go#L16) · [client_tls.go](../internal/controller/client_tls.go#L21) · [config.go](../internal/build/config.go#L71) |
| 节点观测与客户端发现 | AdminServer HTTP `/commands/zabstate`、`/commands/leader` 供 Operator 观测，Pod 的 `ruok/srvr` 探针视配置用 HTTP 或 TCP 4lw，禁用 AdminServer 时 Operator 对 Pod IP:2181 请求 `srvr`。ZooKeeper JVM 通过 2888/3888 交换 quorum/选举流量，通过 metrics Service 暴露 Prometheus 指标。Headless DNS、client Service、可选 LB 地址、discovery ConfigMap 提供业务发现。 [client.go](../internal/ensemble/client.go#L219) · [probes](../internal/build/statefulset.go#L331) · [resources.go](../internal/build/resources.go#L112) |
| 准入和运维 HTTP | HTTPS AdmissionReview v1 调用校验路径，Service 443 路由至 manager 9443。manager 默认 `/healthz`、`/readyz` 用 :8081，`/metrics` 用 :8080。证书来自投影 Secret 文件，指标在 scrape 时读证书，失败为 NaN。 [webhook 清单](../config/webhook/manifests.yaml) · [Service](../config/webhook/service.yaml) · [cmd/main.go](../cmd/main.go#L40) · [指标](../cmd/webhook_metrics.go#L14) |
| 文件系统与执行环境 | manager 读 Webhook cert/key/CA 以及 Kubernetes 客户端配置。certtool 写 PEM 或读取 public CA，分别使用目录 0700、文件 0600 的创建权限。ZooKeeper Pod 消费 ConfigMap、JAAS/TLS Secret、`/data`、可选 `/datalog`、日志和临时 emptyDir，init 在持久目录维护 myid、静态配置及动态配置指针。镜像依赖 JVM、`/bin/sh`、`curl` 或 `nc`、`grep` 及 TLS 分支的 openssl。节点还需要镜像仓库与 Kubernetes DNS。 [certtool](../cmd/certtool/main.go#L87) · [statefulset.go](../internal/build/statefulset.go#L30) · [client_tls.go](../internal/build/client_tls.go#L30) · [client_auth.go](../internal/build/client_auth.go#L65) |
| 其他存储系统 | Go 服务的导入及启动路径没有 SQL、独立 etcd 客户端、Redis 或消息队列。etcd 是 API server 的后端，也是 envtest 组件。ZooKeeper 业务 znode 数据由 ZooKeeper 服务及挂载卷管理，测试夹具用独立客户端创建和校验 znode。 [依赖图](dependency-graph.md) · [apiserver_test.go](../internal/controller/apiserver_test.go#L27) · [E2E client](../test/e2e/client/main.go#L26) |

## 配置、数据模型与序列化

| 层次 | 数据形态和默认值来源 |
| --- | --- |
| manager | Go flags 默认为 `--metrics-bind-address=:8080`、`--health-probe-bind-address=:8081`、`--leader-elect=true`、空 `--watch-namespace`、`--cluster-domain=cluster.local`、`--webhook-cert-dir=/tmp/k8s-webhook-server/serving-certs`、`--webhook-port=9443`，附 zap flags。清单限定工作负载 namespace，安装账号在 Operator namespace 获取 Lease。Kubernetes 客户端配置取 in-cluster 或 kubeconfig，manager 和 certtool 分别调用各自配置加载入口。 [manager](../cmd/main.go#L30) · [部署参数](../config/manager/manager.yaml#L29) · [Lease 权限](../config/rbac/service_account.yaml#L23) · [controller-runtime v0.22.4 config](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.22.4/pkg/client/config/config.go#L74-L144) · [certtool](../cmd/certtool/main.go#L87) |
| CR 与 K8s 对象 | `ZookeeperCluster` 内嵌 Kubernetes 元信息，spec 包含副本、镜像/拉取凭据、TLS/JAAS、ZooKeeper tuning、两类存储、资源/JVM、调度/元数据、观测、PDB、升级/操作与发现/Service。CRD 结构化默认包括 3 副本、`zookeeper:3.9.7` 和 20Gi 数据卷，API 指针保留显式 false/0，controller 在特定函数补内部缺省值。status 记录 generation、replicas/readyReplicas、leader/quorum/members、版本、endpoints/discovery、conditions、operation、scale selector 与恢复 checkpoint。K8s wire 使用 camelCase JSON，清单用 YAML。Secret data 是字节值，在 JSON 中编码为 base64。 [类型与默认](../api/v1alpha1/zookeepercluster_types.go#L404) · [status](../api/v1alpha1/zookeepercluster_types.go#L581) · [CRD 路径](../config/crd/bases/zookeeper.operator.io_zookeeperclusters.yaml#L1994) |
| 调谐与 ZooKeeper | `observed` 聚合 StatefulSet、Pods、配置版本、探针、运行证书 hash、外部地址、当前 session/错误。planner 消费快照产生动作、member ID 和目标 replicas。ensemble 以 `Member` 和 `Config` 保存动态文本、角色、端口及版本。`zoo.cfg` 是 Java properties，成员是 `server.N=...` 文本，日志用 Logback XML，JAAS 是 Java 配置，摘要按基线字节顺序计算。 [快照](../internal/controller/observe.go#L22) · [动作](../internal/controller/cluster_controller.go#L133) · [成员](../internal/ensemble/types.go#L22) · [配置渲染](../internal/build/config.go#L52) · [JAAS](../internal/build/client_auth.go#L27) |
| certtool/Helm | CLI 将 namespace、Service、Secret、Webhook target、release、CA 输入和证书策略组装为 Options。默认 CA/leaf/renew-before 为 36500/3650/90 天，Helm Job/CronJob 映射同一组值并按权限分工。PKI 以 PEM/X.509 与 Kubernetes TLS Secret 交付，`caBundle` patch 处理信任。 [CLI](../cmd/certtool/main.go#L29) · [policy](../internal/webhookcert/policy.go#L23) · [Helm values](../charts/zookeeper-operator/values.yaml#L14) · [CA 注入](../internal/webhookcert/reconcile.go#L216) |

## 并发与取消

- **控制器的队列和进程级互斥。** 项目没有设置 worker 数，本版本 controller-runtime 默认 1。队列 worker 在 context 结束时停止，错误进入速率限制器，`RequeueAfter` 定时重入。默认启用 Lease，默认 LeaseDuration/RenewDeadline/RetryPeriod 为 15/10/2 秒。Webhook 在每个 manager 副本都可服务，与控制器选主解耦。Lease 行为的真实交接与短暂重叠窗口待故障注入验证。[manager 配置](../cmd/main.go#L56) · [controller-runtime v0.22.4 controller defaults](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.22.4/pkg/controller/controller.go#L244-L260) · [worker](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.22.4/pkg/internal/controller/controller.go#L403-L512) · [Lease](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.22.4/pkg/manager/internal.go#L51-L55) · [Webhook](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.22.4/pkg/webhook/server.go#L163-L167)
- **状态共享。** 项目生产包没有业务级 mutex、WaitGroup 或常驻的成员状态 map。Reconciler 共享客户端、Scheme、事件记录器、域名与测试接口配置，单次 reconcile 持有观测、对象和会话。map/slice 复制用于隔离原始对象、排序及构造 patch。依赖中的 ZooKeeper 连接有发送/接收 goroutine 和连接、请求、凭据、watcher 保护，Webhook certwatcher 缓存证书并有同步保护及文件刷新。[快照](../internal/controller/observe.go#L22) · [Reconciler](../internal/controller/cluster_controller.go#L68) · [go-zookeeper v1.0.4](https://github.com/go-zookeeper/zk/blob/v1.0.4/conn.go#L69-L106) · [certwatcher](https://github.com/kubernetes-sigs/controller-runtime/blob/v0.22.4/pkg/certwatcher/certwatcher.go#L41-L59)
- **网络取消。** 建连 select 等 session 事件、10 秒 deadline 或 ctx，失败关闭连接。Get/Reconfig/Confirm 各使用 goroutine、容量 1 的结果 channel 和 10 秒 context timeout，超时允许调用方先返回，远端提交仍可能发生。Reconcile 对已建会话 defer Close。Admin HTTP 使用请求 context、3 秒客户端超时及 response close，逐 Pod 观测，失败记录该成员证据不足。4lw socket 的写发生在设置读 deadline 之前。下一阶段需测已提交但丢回应、客户端取消、连接半开与 shutdown 的任务收敛。[timeout](../internal/ensemble/client.go#L23) · [Dial](../internal/ensemble/client.go#L43) · [I/O](../internal/ensemble/client.go#L276) · [写入与关闭](../internal/ensemble/client.go#L346) · [重试分类](../internal/controller/cluster_controller.go#L1003)
