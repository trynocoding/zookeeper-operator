# `ZookeeperCluster` 数据模型迁移记录

验收规则见[行为兼容契约](../../../migration/PARITY-CONTRACT.md)。Go 类型及 CRD 均来自 `72c79f06072c5118c3dc8f4135f995c7ebede824`。Rust 入口为 `zk_api::ZookeeperCluster` 和 `zk_api::ZookeeperClusterList`，使用 Kubernetes 1.34 的 `k8s-openapi` 类型承载共享字段。CRD 结构校验和默认值继续由 API server 执行。

| Go 合同 | Rust 实现 | 代表样本 |
| --- | --- | --- |
| CR/list 的 GVK、元信息、状态和有序列表 | [`lib.rs`](src/lib.rs)、[`status.rs`](src/status.rs) | `list-null-items`、`list-empty-items`、`metadata-pointer-zero-and-signed-time`、`status-subresource` |
| `spec` 下的值字段、指针和集合 | [`spec.rs`](src/spec.rs)、[`serde_compat.rs`](src/serde_compat.rs) | `omitted`、`null-optionals`、`explicit-false-and-zero`、`embedded-kubernetes-empties` |
| 存储容量、JVM 堆大小和资源请求/限制 | [`quantity.rs`](src/quantity.rs)、[`kubernetes.rs`](src/kubernetes.rs) | `quantity-forms`、`quantities-token-precision`、`quantity-cached-spellings`、`quantity-invalid-suffix` |

## 证据与行为边界

- **源码核对。** 值类型的默认构造遵循 Go JSON 零值。`Option` 对应 Go 指针，可保留显式 `false`、`0` 和 `""`。Go 的零长度 `omitempty` 集合会省略，CR list 的 `items` 则保留 `null` 与 `[]` 的区别。[固定 Go 类型](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/api/v1alpha1/zookeepercluster_types.go#L126-L262) · [固定 CR/list 类型](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/api/v1alpha1/zookeepercluster_types.go#L641-L658)
- **源码核对。** `Quantity` 从原始 JSON 数字令牌读取，按 apimachinery v0.34.1 保留相同的输出拼写、进位和 BinarySI 饱和规则。存储字段的非指针零值输出 `"0"`。JVM 指针可省略。跨单位格式的数量仍按 Go 的实际序列化文本进行 wire 对照。[固定 Quantity 实现](https://github.com/kubernetes/apimachinery/blob/v0.34.1/pkg/api/resource/quantity.go#L276-L390)
- **实验验证。** 同一个空 `spec` 直接送入 API server 后存储大小为 `20Gi`。Go 和 Rust 类型序列化都发送 `storage.data.size: "0"`，API server 保留该显式值。原始 `null` 字段也验证了结构剪枝后再应用默认值的行为。envtest 另外验证 `false`、连接上限 `0`、空 StorageClass 和规范化 Quantity 的实际持久化，验证非法副本数与终止宽限期返回 `422 Invalid`，并读取 `/status` 写入保留的 `int64` 上限和成员 `false`。[固定 CRD](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/config/crd/bases/zookeeper.operator.io_zookeeperclusters.yaml) · [Kubernetes 1.34 CRD 默认化](https://v1-34.docs.kubernetes.io/docs/tasks/extend-kubernetes/custom-resources/custom-resource-definitions/#defaulting)

[迁移计划](../../../migration/migration-plan.md#pvc-存储大小的省略与零值)记录了存储大小问题的延期决定及 Go/Rust 同步修复的验收条件。

## 本地验证

使用 Go 1.27.4、Rust 1.96.0 和 envtest Kubernetes 1.34.1。31 条 CRD JSONL 用例由 Go 和 Rust 独立执行，0 跳过、0 差异。另有 1,234 条临时生成的 Quantity 样本，0 差异。envtest 的 7 个场景覆盖真实结构校验、默认化、Create/Get 和 status 子资源更新。envtest 启用仓库 CRD，Webhook 和控制器的运行验证属于后续批次。

```sh
bash migration/scripts/differential-test.sh compare-crd
KUBEBUILDER_ASSETS=/path/to/envtest/1.34.1-linux-amd64 \
  bash migration/scripts/differential-test.sh envtest-crd
```

CI `unit` job 包含 CRD 与 ensemble-config 的进程差分。envtest 场景通过上面的独立入口复跑。
