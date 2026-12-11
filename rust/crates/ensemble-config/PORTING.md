# ZooKeeper 动态配置迁移记录

验收规则见 [行为兼容契约](../../../migration/PARITY-CONTRACT.md)。本次迁移以 `72c79f06072c5118c3dc8f4135f995c7ebede824` 为 Go 基线。

| Go 行为 | Rust 入口 | 对照用例 |
| --- | --- | --- |
| `ParseConfig` | [`parse_config`](src/parser.rs) | `existing-parse-sorted-members`、`existing-no-dynamic-config`，以及版本、排序和缺失字段边界。 |
| `parseMember` | [`parse_member`](src/parser.rs)，由 `parse_config` 调用 | 四种 `existing-*` 畸形成员及重复成员用例，另有角色、端口、IPv6、控制字符和无效 UTF-8 用例。 |
| `Member.ServerLine` | [`Member::server_line`](src/member.rs) | `existing-server-line-defaults`、`existing-client-loopback-round-trip`，以及直接格式化零值和越界字段的用例。 |

输入、原文、主机和成员行均保留字节。源解析器接受任意非空服务器 host，但对 quorum 地址结构、显式端口和角色单独校验。成员格式化只对零值应用默认，保留负端口和任意非空角色的输出行为。IPv4 映射 IPv6 通配地址沿用 Go 的空 client host 语义。错误诊断保留 Go `%q` 转义和 Unicode 17.0 的可打印字符范围，Rust 错误类型还保留发生错误的具体端口字段。本次未批准任何行为差异。

## 验证

在 Linux amd64 上用 Go 1.27.4 和 Rust 1.96.0 运行，原有 55 条基线用例保留，新增 6 条边界用例。Go 与 Rust 分别执行全部 61 条，0 跳过、0 差异。另对 6,240 条临时生成的确定性输入做进程级对照，全部匹配。临时语料覆盖单字节、随机字节、抽样 Unicode 字符在六种配置位置中的处理。

从仓库根目录可复跑以下命令。

```sh
bash migration/scripts/differential-test.sh compare
```

从 `rust/` 运行 `cargo build --locked --all-targets --all-features`、`cargo test --workspace --locked`、`cargo clippy --workspace --locked --all-targets --all-features -- -D warnings` 和 `cargo fmt --all --check`。从仓库根目录运行 Go 测试，启用 Kubernetes envtest 1.34.1 和 Helm 渲染，并运行 `make vet`。以上检查在本地通过，GitHub Actions 远端结果待工作流触发。

后续将该库接入 CR wire model 和配置渲染。真实 ZooKeeper 会话、认证和成员变更由适配器阶段独立验收。
