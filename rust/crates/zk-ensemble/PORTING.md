# ZooKeeper 会话与运行观测

以 [兼容契约](../../../migration/PARITY-CONTRACT.md) 和固定 Go 提交 `72c79f06072c5118c3dc8f4135f995c7ebede824` 为准。

| Go 路径 | Rust 实现 |
| --- | --- |
| `Dial`、`DialSASL`、`SuperUserDigest`、`Config` | [会话、认证与配置读取](src/session.rs) |
| `Status`、`memberStatus`、`fourLetterMode` | [AdminServer 与 4lw 观测](src/probe.rs) |
| `AddMember`、`RemoveMember`、`ConfirmConfig` | [版本 CAS 与 quorum 确认](src/session.rs) |

TLS 连接使用 Pod IP 建立 TCP，证书和 SNI 使用 Client Service DNS 名。本地依赖补丁把这两个输入分开，保留链和身份校验。验证使用只包含测试 DNS SAN 的证书，在通过 IP 拨号的场景比较正确身份和错误身份。AdminServer 依次读 `zabstate` 与 `leader`，只接受处于 broadcast 且两次结果的成员和 leader 身份一致的观测。4lw 保留未知 Voting 与 LeaderID。[Go 会话入口](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/ensemble/client.go#L31-L110) · [Go 成员探针](https://github.com/zookeeper-operator/zookeeper-operator/blob/72c79f06072c5118c3dc8f4135f995c7ebede824/internal/ensemble/client.go#L219-L331) · [依赖改动](../../third_party/zookeeper-client/LOCAL-CHANGES.md)

`ensemble-parity.sh` 为 Go 与 Rust 分别用同一个 ZooKeeper 3.9.7 镜像启动三节点 ensemble。对照包含 digest、SASL DIGEST-MD5 + TLS、AdminServer、明文 4lw 和成员移除。先用错误版本证明服务端返回版本冲突且原版本保留，再发出一次有效 CAS。探针关闭该会话并从新会话确认实际成员列表和版本，最后向确认 znode 执行写入并重新读取配置。SHA-256 镜像、故障注入时刻与请求日志由脚本记录。

```sh
bash migration/scripts/ensemble-parity.sh
```

本地 Go 1.27.4 与 Rust 1.96.0 各执行 3 个场景，0 跳过，3 组最终观测一致。常规 digest 场景记录到 Rust 会话在重配后连接关闭，新会话读到了已提交成员。确定性故障用例在已确认 leader 的明文入口转发请求，保留陈旧 CAS 的 `-103`，丢弃服务端的成功重配响应。如上游关闭，代理只维持旧连接的 ping 应答，直到客户端自身的请求计时器触发。两边均返回 `context deadline exceeded`，随后从新会话读到已提交的成员和新版本，再通过 quorum 确认。每次运行的代理观察到 2 次重配请求，分别为预期失败的陈旧 CAS 和实际提交的 CAS。[原始输出](../../../migration/evidence/2026-12-11/ensemble-parity.log)

完整调谐器仍需验证新增成员的真实加入、ZooKeeper 请求结果与 Kubernetes 缩容动作的联动、Secret 中叶证书的准入与热轮转，以及完整客户端可用性和数据留存。
