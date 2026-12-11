# Planner、检查点与状态

以 [兼容契约](../../../migration/PARITY-CONTRACT.md) 和固定 Go 提交 `72c79f06072c5118c3dc8f4135f995c7ebede824` 为准。

| Go 路径 | Rust 实现 | 对照场景 |
| --- | --- | --- |
| `plan`、`expectedMembership`、`joinSeed`、`recoverySatisfied` | [成员规划](src/membership.rs)、[观测值](src/observation.rs) | 初始建群、扩容记录与取消、同一 epoch 和 leader 下加入、移除后的缩容、已停集群按记录恢复 |
| `disruptionFloor`、`membershipDisruptionsBlocked`、`chooseRolloutVictim`、`planHash` | [成员规划](src/membership.rs)、[PDB 判定](src/finalization.rs)、[滚动决策](src/rollout.rs) | PDB generation 滞后和在途驱逐、follower 优先、坏修订回滚、显式停机许可、手动审批 |
| `computeStatus`、`updateStatusOnly`、`startOperation`、`settleOperation` | [状态计算](src/status.rs)、[operation 转换](src/operation.rs) | 条件转换时间、quorum 丢失和失败后恢复、版本与端点、discovery、暂停 |
| `checkpoint`、`updateStatus` | [检查点](src/membership.rs)、[status 补丁](src/status_patch.rs) | 真正的 Go Reconcile 写入捕获、恢复版本十六进制、保存和清除、过期 resourceVersion |
| `checkBootstrapPVCs`、`checkScaleUpPVCs`、`finalize` | [卷检查](src/storage.rs)、[删除决策](src/finalization.rs) | 同名未标记卷、来源不明卷、正在删除、临时卷、已记录 PVC 缺失、UID 前置条件、留存 Event 和 finalizer 顺序 |

已执行 118 条独立进程差分，Go 与 Rust 各执行 118 条，0 跳过，0 差异。样本由固定 Go 源码生成。Go Oracle 在归档源码中直接调用规划和状态函数，检查点、暂停及删除通过实际 `Reconcile` 进入，由 fake client 捕获写入顺序与参数。Rust Oracle 直接调用生产决策函数。样本将本轮生成的时间映射到输入时钟，保留历史时间、条件顺序、空值和操作文案。Go 的镜像版本计数在票数相同情况下依赖 map 迭代顺序，Rust 使用字典序取并列值。现有样本使用有明确获选者的镜像版本组合。并列情况下同一组输入的可观察值和取值范围仍待独立验收。

扩容时，看到新 Pod Ready 仍需核对 ZooKeeper epoch 和 leader ID。样本 `scale-up-wrong-epoch` 保持 Pod Ready，改变 epoch 后计划等待。缩容时，已观测少一个成员只产生 `Shrink` 计划。实际执行前的 ZooKeeper quorum 写与版本复核属于会话适配器与调谐集成。删除时，如果 owned StatefulSet 正在删除，控制器等待它消失，随后才处理 PVC。测试保留了这些阶段的独立决策和删除顺序。[Go 成员规划](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/controller/membership.go#L12-L96) · [缩容屏障](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/controller/cluster_controller.go#L288-L298) · [删除](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/controller/finalizer.go#L22-L86)

Kubernetes 1.34.1 envtest 对保存和清除两类检查点各执行一组 Go 与 Rust 请求。并发写入先推进 resourceVersion。原补丁均返回 HTTP 409，检查点数据及并发写入者版本保留。重新读取后，两种实现都使用原样版本令牌成功写入或清除，并保留并发写入的 annotation。[API 测试](../../../migration/oracle/controller_apiserver_test.go)

```sh
bash migration/scripts/differential-test.sh compare-controller
KUBEBUILDER_ASSETS=/path/to/envtest/1.34.1-linux-amd64 \
  bash migration/scripts/differential-test.sh envtest-controller
```

仍需用完整 Rust Manager 验证实际 watch、重试、membership CAS、滚动可用性和全程状态与 Event 轨迹。
