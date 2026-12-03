# 示例

每个文件对应一个独立场景，`metadata.name` 都不相同。不要对整个目录执行 `kubectl apply -f config/samples/`，那会一次创建所有集群；按文件单独应用，测试集群资源也更容易控制。

| 文件 | 场景 | 关键字段 |
|---|---|---|
| `zk_v1alpha1_zookeepercluster.yaml` | 3 节点最小集群，快速验证 | 默认镜像、`local-path`、hostname 软打散 |
| `zk_production.yaml` | 5 节点，生产倾向配置 | 独立事务日志卷、PDB、固定堆、Pod 标签 |
| `zk_production_small.yaml` | 资源受限环境的生产倾向配置 | 3 节点、2Gi + 1Gi、PDB、JVM、Pod 标签 |
| `zk_single_node_dev.yaml` | 单节点开发环境 | `ephemeral`、最小堆、单节点停机注意事项 |
| `zk_manual_upgrade.yaml` | 手动审批升级 | `upgrade.strategy: Manual`、`approve-upgrade` |
| `zk_paused.yaml` | 临时暂停调谐 | `operation.paused: true` |
| `zk_stopped.yaml` | 计划停机并保留数据 | `operation.stopped: true`、恢复记录 |
| `zk_admin_disabled.yaml` | 关闭 AdminServer | 4lw 白名单、4lw 探针回退 |
| `zk_observability.yaml` | 自定义端口、JSON 日志、抓取注解 | `adminServer.port`、`metrics.port`、`podMetadata` |
| `zk_discovery_metrics_disabled.yaml` | 关闭 discovery 和内置 metrics | `discovery.enabled: false`、`config.metrics.enabled: false` |
| `zk_service_loadbalancer.yaml` | 客户端端口暴露到集群外 | `services.client.type: LoadBalancer` |
| `zk_client_tls.yaml` | 客户端 TLS | 先建同命名空间的不可变 Secret；见 [证书配置](../../README.md#为客户端启用-tls) |
| `zk_zone_scheduling.yaml` | 多可用区调度 | zone 打散、反亲和、toleration |
| `zk_config_tuning.yaml` | 调 ZooKeeper 参数 | `config.extra`、会话超时、自动清理 |
| `zk_storage_delete.yaml` | 删除 CR 时清理 PVC | `reclaimPolicy: Delete` |

## 使用

```bash
kubectl apply -f config/samples/zk_production.yaml
kubectl get zk -w
kubectl describe zk zk-prod
```

默认部署的 Operator 只监听 `default` 命名空间。如果要换命名空间，需要同时修改 manager 的 `--watch-namespace` 参数和 `zookeeper-operator-manager` RoleBinding 的 namespace。

示例默认使用 `local-path` StorageClass。其他集群请先替换成实际存在的 StorageClass，否则 PVC 会一直是 Pending。

删除示例集群：

```bash
kubectl delete zk zk-prod
```

`reclaimPolicy` 默认是 `Retain`，删除 CR 后 PVC 还在。需要清理时先确认卷的内容不再需要，再手动删除 PVC。`zk_storage_delete.yaml` 演示了另一种策略，但它会删数据，不要直接用在生产集群。

## 几个容易踩的点

- `zk_paused.yaml` 和 `zk_stopped.yaml` 是对已有集群的操作状态。直接创建这两个 CR 不会生成 StatefulSet。
- 单节点升级默认会等待。需要 `kubectl annotate zk zk-dev zookeeper.operator.io/allow-downtime-restart=true --overwrite`。
- `zk_zone_scheduling.yaml` 里的 zone 约束要求节点带 `topology.kubernetes.io/zone` 标签；没有标签时删掉那条约束。
- `zk_service_loadbalancer.yaml` 的 `external-dns` 注解只有在集群安装了 external-dns 时才有用。
- 改存储大小、StorageClass、访问模式、卷模式或事务日志卷布局都会被 webhook 拒绝，这些字段创建后不可变。

PVC 保留后的恢复流程见主 [README](../../README.md#数据保留与恢复)。