# 重新创建 Pod 后，成员身份从哪里来？

`zk-2` 重新出现时，Pod 名与原来相同，UID 已经改变。它可能是重启的第三名投票者，也可能是缩容后准备重新加入的进程。只根据名字重新生成成员文件，会丢掉 ZooKeeper 已提交的配置。

下文核对提交 `a7497a5f6a7559212b4f021e9666ab04dd0ab88c`。首次设计的[实现笔记与旧版复核记录](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/docs/design/0002-implementation-notes.md)保留在该提交中。

## 先验证身份，再选择引导文件

StatefulSet 使用 Parallel 让初始成员并行启动，避免第一个进程等待多数派、其余进程又等待第一个 Ready。Pod 使用稳定的 headless 域名。每次启动，[init 容器](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/build/statefulset.go#L54-L119)从序号算出 myid，若与数据卷中已有值不同就退出。遇到此错误应核对 PVC 绑定，不能靠覆盖 myid 解决。

ZooKeeper 会写出带版本号的动态文件，并修改静态文件里的 `dynamicConfigFile` 指针。Operator 把静态配置放进按哈希命名的不可变 ConfigMap，再通过 init 复制到可写的 `/data/conf`。重建时有三条路径。

- 普通重启保留有效指针，更新其余静态配置。
- 重新加入时核对 `join-id` 和本地版本。只有指定加入者且本地版本未超过加入基线时，才用专用加入配置重置。更新的本地版本可能已经包含刚完成的提交。
- 显式恢复要求卷内已有可用配置。若需要重置，init 拒绝从种子新建集群，避免把空集群误报为恢复成功。

## 为什么只扩大 PVC，模板仍是旧值

例如数据卷从 5Gi 扩至 10Gi，检查 StatefulSet 仍可能看到 5Gi。[控制器](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/storage.go#L16-L94)保留原卷模板，按名称和 CR UID 找到活动 PVC，带资源版本更新请求。若再扩到第四名，旧模板会创建偏小的卷，因此控制器会先为新序号预建目标容量的 PVC。

检查每个 PVC 的请求、Bound、实际容量和文件系统扩容条件。若请求已达 10Gi、容量仍为 5Gi，排查驱动和节点侧扩容。用[扩容手册](../operations.md#在线扩容-pvc)核对本代 StorageReady，不能靠模板或一次成功的 patch 验收。

## 恢复时为什么同名卷还会被拒绝

删除后同名 CR 获得新 UID。控制器[检查保留卷](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/ownership.go#L62-L111)时要求显式恢复记录、对应 UID 和完整的原始卷集合。原 CR 仍在时，计划停机会自动记录成员数和版本。删除后重建需要人工核实并授权，详见[保留卷恢复](../recovery.md)。

[恢复完成条件](https://github.com/trynocoding/zookeeper-operator/blob/a7497a5f6a7559212b4f021e9666ab04dd0ab88c/internal/controller/membership.go#L184-L194)同时要求成员数、配置版本、全部同步投票者和 leader。即使三名成员已有两票能写，缺少第三名的同步证据时仍不会清除恢复记录。检查 `status.recoveryReplicas`、`status.members` 和 `Available` 即可区分还在恢复和已经开始按新目标变更成员。
