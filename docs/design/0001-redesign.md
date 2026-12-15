# 修改副本数后，谁决定下一个 Pod 能否启动？

把三成员集群扩到五个，可能先看到四个 Pod、三个投票者，Service 仍能接受读写。如果第四个 Pod 无法调度，直接把投票表扩到五名会让原来的三票刚好够用，再失去一票就无法写入。Operator 因此将创建进程和授予投票权分开。

以下按 Go 实现 `a7497a5f6a7559212b4f021e9666ab04dd0ab88c` 核对。文中的步骤描述代码路径，实验给出复核方法。旧版的设计备选和里程碑见[历史提案](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/docs/design/0001-redesign.md)。

## 一次扩容有三个副本数

1. 用户通过 CR 或 scale 子资源写入 `spec.replicas=5`。API Server 接受请求后，目标已经改变。
2. 控制器[读取成员表和进程状态](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/cluster_controller.go#L809-L867)。ZooKeeper 的 `/zookeeper/config` 决定谁有投票权。StatefulSet 的副本数决定 Kubernetes 要维持多少个进程。
3. [计划器](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/membership.go#L12-L95)确认现有投票者都已同步且有 leader，先[记录下一名成员的 ID](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/cluster_controller.go#L197-L212)。此时 `status.pendingJoin=4`，对应 Pod `zk-3`，成员 ID 比 Pod 序号大一。
4. 下一轮允许 StatefulSet 增至四个副本。加入者使用专用引导配置，等它与 leader 同步后，控制器才按观察到的版本提交一次成员变更。确认新集合全部提供服务后清除记录，再处理第五名。

因此 `pendingJoin=4` 持续存在时，先看 `zk-3` 的调度、卷、日志和同步状态。若成员表与预期身份不符，控制器等待重新观测，避免覆盖陌生成员。

## 为什么缩容的顺序相反

StatefulSet 减少副本会直接删除最高序号 Pod。控制器先[按版本移除该投票者](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/cluster_controller.go#L388-L410)，再[确认新配置](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/cluster_controller.go#L286-L296)。确认动作是[写入并回读配置](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/ensemble/client.go#L347-L374)，向 `/.zookeeper-operator-membership` 写入十六进制版本，随后检查配置版本是否仍一致。请保留这个管理节点。

若写入后控制器重启，下一轮看到的投票者数量可能恰好比 StatefulSet 少一。计划器会再次走缩副本前的确认分支。仅看 `status.operation` 或上一次调用的返回值推断是否需要再次移除成员，都可能误删下一票。

## 如何验证这个中间状态

在独立环境执行 `E2E_LABEL_FILTER=shrink-recovery make test-e2e`。[故障注入用例](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/test/e2e/shrink_recovery_test.go#L47-L109) 暂时拒绝 StatefulSet 副本更新。预期 ZooKeeper 已提交成员 1、2，StatefulSet 仍为三副本，操作状态记录拒绝原因。若此时外部驱逐仍可移走一名在线投票者，就推翻了过渡期保护的预期。

同样的判断适用于停机恢复。即使用户把目标从三改成一，也必须先用记录中的三名成员恢复原配置，才能在线缩容。详见[持久状态与恢复](0002-implementation-notes.md)、[多数派和滚动保护](0003-quorum-safety.md)及[准入证书](0004-webhook-certificates.md)。
