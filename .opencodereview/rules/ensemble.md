#### 项目通用约束（适用于本仓库所有 Go 代码）

本仓库是 ZooKeeper Kubernetes Operator（Go 1.24，controller-runtime 0.22）。`docs/design/0003-quorum-safety.md` 是仲裁、成员变更、滚动和资源归属的规范性契约；改动与契约冲突时必须报告，并指出冲突的章节。

- 控制器不得把默认值写回 `spec`；状态只通过 `Status().Patch` 更新。
- 纯决策函数不得发起 API 调用或 I/O，不得修改入参。
- 日志和事件中不得出现 Secret、密码、superuser digest、token 等凭据。

#### ZooKeeper 客户端与成员变更专项规则

- 所有网络、AdminServer、reconfig 调用必须接收 `ctx`，设置连接与请求超时，并支持取消。客户端必须可 `Close`，错误要带上下文。
- 读取已提交配置时使用 `/zookeeper/config` 的十六进制 `version`。reconfig 必须携带旧 version；连接丢失后要重新读取配置并验证 version 和后续写入，不能盲目重试。
- 不能把普通读、`sync` 或固定 sleep 当作 quorum 写已提交的证据。缩容/移除后必须用一次多数派写确认交接。
- AdminServer 3.9 返回 JSON；解析必须处理 `server_stats.server_state`。关闭 AdminServer 时回退 4lw，并确认白名单包含 `srvr`。不要只解析旧版 `Mode:` 文本。
- 解析 `/zookeeper/config` 必须严格校验成员 ID、host、端口和 role；格式错误要报错，不能静默丢弃成员或猜测。
- superuser 认证使用 digest；日志/错误不得输出密码或 digest。
- 重试必须有上限并尊重 `ctx`；不得无限重试或在持有锁时做网络 I/O。
- `1→2` 扩容受 ZooKeeper 服务端多数派校验约束：加入者未同步时配置版本不得前进，上层必须保守等待。