# Webhook PKI 与 certtool 迁移

固定 Go 基线为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。Rust 入口实现 `version`、`bootstrap`、`inject-ca`、`renew` 和 `new-root`，可用 Rust 1.96.0 执行 `cargo build --locked -p zk-pki --bin certtool`。

- [命令与参数](src/main.rs)保持退出码、错误诊断、配置回退和离线目录写入。[Go 参数与分派](../../../cmd/certtool/main.go)
- [证书生成与校验](src/certificate.rs)使用 P-256、PKCS#8、随机序列号，校验 CA 与叶证书关系、服务 DNS、有效期和已有私钥。续签保持原签发 CA，从重叠信任包中匹配 DER。[Go 证书处理](../../../internal/webhookcert/cert.go)
- [Kubernetes 写入](src/cluster.rs)在写入前校验 Helm 所有权与 Webhook Service 引用。签发和 serving Secret 相互独立。更新保留其他字段并附带读取的版本。CA 注入以 JSON Patch 的 `test` 校验 Webhook 对象版本。[Go PKI 生命周期](../../../internal/webhookcert/reconcile.go)

## 进程与真实 API 对照

使用 Kubernetes 1.34.1 和 Go 1.27.4 复跑 `KUBEBUILDER_ASSETS=<envtest目录> bash migration/scripts/certtool-parity.sh`。固定 Go 和 Rust 二进制运行在各自的 API server 环境。每边执行 CLI 28 项、离线证书 1 项、Kubernetes API 19 项，合计 48 项，0 跳过，0 差异。证书按信任链、SAN、密钥匹配、期限、用途和文件权限比较，随机材料由各进程独立生成。测试在收到原始写请求后修改同一 API 对象，观察到陈旧 CA 注入返回 422，以及真实 Secret PUT 返回 409 后两边成功重新读取、续签并保留并发修改。[原始输出](../../../migration/evidence/2026-12-11/certtool-parity.log)
