# 配置与 Kubernetes 资源渲染迁移记录

使用[行为兼容契约](../../../migration/PARITY-CONTRACT.md)和 Go 提交 `72c79f06072c5118c3dc8f4135f995c7ebede824`。配置渲染单元交付配置文件、配置哈希以及动态和静态配置 ConfigMap。

| Go 入口 | Rust 实现 | 代表用例 |
| --- | --- | --- |
| `RenderZooCfg` | [`render_zoo_cfg`](src/config.rs) | `testcluster-standard-render`、`tls-auth-transactionlog-json`、`explicit-false-and-zero`、`purge-*`、`whitelist-*`、`forbidden-*` |
| `RenderDynamicSeed`、`SeedMembers` | [`render_dynamic_seed` 和 `seed_members`](src/config.rs) | `seed-unsorted`、`seed-empty`、`seed-raw-bytes-ipv6`、`nondefault-domain` |
| `RenderLogback`、`ConfigHash` | [`render_logback` 和 `config_hash`](src/config.rs) | `json-default-info`、`unsupported-log-format-falls-back`、`hash-*` |
| `Build` 的配置 ConfigMap 子集、`StaticConfigMap` | [`render_config_maps` 和 `static_config_map`](src/config_maps.rs) | `maps-default`、`maps-recovery`、`maps-raw-byte-json`、`maps-auth-tls-json`、`maps-jvm-*` |

静态哈希取 `zoo.cfg`、一个 NUL 字节和 `logback.xml` 拼接后的 SHA-256 前 16 个十六进制字符。动态成员 seed 单独放在可修改的 ConfigMap。恢复标记的变化也只进入动态 ConfigMap。静态 ConfigMap 带 `immutable: true`，名称包含静态哈希。现有控制器把两个对象各自提交给 API server，并在保留运行修订时复核静态配置哈希。[Go 配置渲染](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/config.go#L224-L298) · [Go ConfigMap 组装](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/resources.go#L65-L109) · [运行配置哈希核对](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/controller/cluster_controller.go#L515-L529)

动态 seed 使用 `ensemble-config` 的成员格式化，源成员来自 CR 初始副本数或已经解析的唯一成员 ID。字节级输出保留非法 UTF-8。放进 Kubernetes `ConfigMap.data` 时，按 Go JSON 规则逐个替换非法字节。`purgeInterval` 保留 Go 对复合单位、小时边界、纳秒精度及错误转义的处理。[Go 1.27.4 时间语法](https://pkg.go.dev/time@go1.27.4#ParseDuration)

## 配置渲染验证记录

- Go 1.27.4 与 Rust 1.96.0 分别执行 64 条正式用例，0 跳过、0 差异。另外 875 条临时生成的时长输入全部匹配。改动一条已录制哈希后，比较器报告对应 ID 并以非零退出。
- Kubernetes 1.34.1 envtest 使用独立命名空间提交并读取三组 Go/Rust ConfigMap。名称、标签、内容和不可变标志一致。动态 seed 的更新成功，修改静态配置被 API server 拒绝。三组 seed 与恢复标记不同，静态哈希一致。
- Rust 构建、测试、格式和 Clippy 检查通过。Go 测试启用了 envtest 与 Helm 渲染，`make vet` 通过。配置差分接入 CI `unit` job，远端结果待工作流触发。

```sh
bash migration/scripts/differential-test.sh compare-config
```

## Kubernetes 资源渲染

[`build_resources`](src/resources.rs) 接收 CR、种子成员、计划副本数、观察到的 PDB 下限和外部地址或认证输入，调用已有配置渲染后组装完整资源。StatefulSet、Service、PDB 和 ConfigMap 使用 Kubernetes 类型。资源组序列化保留 Go 的嵌入式 PVC 模板和空字段语义。选择器与 PVC 模板标签在镜像版本改变时保持稳定，版本标签会进入 Pod 模板。[固定 Go 组装入口](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/resources.go#L24-L95) · [固定标签逻辑](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/labels.go#L9-L44)

| Go 入口 | Rust 实现 | 关键样本 |
| --- | --- | --- |
| `BuildStatefulSet`、`storageVolumes`、`probes` | [StatefulSet、探针及存储](src/stateful_set.rs)、[初始化脚本](src/bootstrap.sh) | `admitted-defaults`、`dual-pvc`、`dual-ephemeral-no-discovery`、`stopped-recovery`、`scheduling-and-metadata` |
| `configureClientAuth`、`configureClientTLS` | [Secret 挂载、探针及轮转注解](src/stateful_set.rs) | `tls-only`、`sasl-only`、`tls-sasl-load-balancer`、`missing-managed-jaas` |
| `revisionHash`、`jvmFlags` | [Go 字段序与字符串转义](src/revision.rs)、[Quantity.Value](../zk-api/src/quantity.rs) | `revision-*`、`heap-*`、`explicit-empty-options` |
| Service、`PodDisruptionBudget` | [Service 端口与 PDB](src/resources.rs) | `dual-ephemeral-no-discovery`、`tls-sasl-load-balancer`、`pdb-*` |
| `discoveryConfigMap`、`LoadBalancerClientEndpoints` | [发现数据、哈希与地址格式化](src/resources.rs) | `discovery-raw-seed`、`discovery-empty-seed`、`lb-*` |

**源码核对与进程差分。** Pod 模板结构匹配时，字段顺序或 HTML 字符转义仍足以改变修订哈希。Go 从去掉修订注解的模板计算 SHA-256。成员 seed、恢复标记和计划副本数在模板之外变化，因此 `revision-membership-only` 与 `revision-base` 的修订一致。静态配置、镜像、JAAS 管理员摘要或 TLS CA 摘要变化时，相应样本的修订随之变化。初始化脚本在恢复模式遇到缺失或不含自身 ID 的动态配置时退出，待原有数据和活动配置恢复后才能继续。脚本的字节已对照，脚本在挂载数据卷上的行为属于运行验证。[固定 StatefulSet](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/statefulset.go#L50-L116) · [固定修订哈希](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/build/statefulset.go#L379-L387)

**API 实验。** Kubernetes 1.34.1 envtest 在成对命名空间中对默认配置、双 PVC、双临时卷、TLS/SASL LoadBalancer 和零容量执行严格 CREATE 和 GET。每边 47 个对象创建和读回一致，含 4 个显式正容量的独立 PVC。关闭发现的样本验证了空资源位。零容量的独立 PVC 与 StatefulSet 各返回 422 `Invalid`，两边的结构化 causes 一致，随后 GET 均返回不存在。StatefulSet 创建时会将每个 PVC 模板的 spec 交给 PVC 校验，因此模板与独立 PVC 都能触发容量限制。省略与零值的修复已登记在整体验收之后。[envtest](../../../migration/oracle/resources_apiserver_test.go) · [PVC 容量校验](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/apis/core/validation/validation.go#L2243-L2249) · [StatefulSet 模板校验](https://github.com/kubernetes/kubernetes/blob/v1.34.1/pkg/apis/apps/validation/validation.go#L108-L113) · [修复计划](../../../migration/migration-plan.md#pvc-存储大小的省略与零值)

### 本地放行结果

Go Oracle 用 Go 1.27.4 从固定提交 `72c79f06072c5118c3dc8f4135f995c7ebede824` 构建，独立 Rust Oracle 用 Rust 1.96.0 和锁定依赖构建。比较器同时检查已录制 Go 结果、实时 Go 输出和独立 Rust 输出。资源样本包括 34 条成功结果、7 条渲染错误和 7 条 LoadBalancer 地址输入。

| 差分 | Go 执行 | Rust 执行 | 跳过 | 差异 |
| --- | ---: | ---: | ---: | ---: |
| 成员编解码 | 61 | 61 | 0 | 0 |
| CRD | 31 | 31 | 0 | 0 |
| 配置渲染 | 64 | 64 | 0 | 0 |
| 资源渲染与 LoadBalancer 地址 | 48 | 48 | 0 | 0 |
| 合计 | 204 | 204 | 0 | 0 |

```sh
bash migration/scripts/differential-test.sh compare-resources
KUBEBUILDER_ASSETS=/path/to/envtest/1.34.1-linux-amd64 \
  bash migration/scripts/differential-test.sh envtest-resources
```

两次从固定 Go 提交重建 Oracle，资源样本各通过 48 条。篡改 `revision-base` 的预期修订注解时，比较器报告该 ID 并以非零退出。JVM 堆计算用到的 `Quantity.Value()` 另经 2,014 条临时输入对照，全部匹配。Go 测试及 vet、Helm lint 和渲染、Rust 构建、测试、格式检查和 Clippy 均通过。资源差分已接入 CI `unit` job，远端运行待验证。真实环境待验证 Pod 启动和 PVC 绑定、ZooKeeper TLS/SASL 握手、成员调整、滚动升级与回滚、停止恢复和数据留存。planner/status 与 Manager 集成属于后续迁移阶段。
