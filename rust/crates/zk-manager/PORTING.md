# Manager 运行入口迁移

参考 Go 提交为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。运行入口由 `cargo build --locked -p zk-manager --bin manager` 构建。[Dockerfile.rust](../../../Dockerfile.rust)使用 Rust 1.96.0 编译两个入口，并以 UID/GID 65532 运行。

| 边界 | 实现 |
| --- | --- |
| Kubernetes watch 与选主 | [队列](src/runtime.rs)先取得指定 Lease 再启动调谐。每个运行副本启动 HTTPS 与探针。Pod 按 phase、Ready 和 revision 变化触发调谐，用户账户 Secret 通过引用定位相关 CR。失去 Lease 时退出，SIGTERM 停止接受新的调谐并取消在途请求。 |
| 调谐 | [调谐执行器](src/reconcile.rs)执行 finalizer、暂停、检查点、发布、重配置、滚动和写状态。检查点按读取版本持久化并结束本轮。缩容先确认 ZooKeeper 配置版本，随后发布副本数。滚动前应用预算并检查实际 Eviction 结果。 |
| 观测与客户端 TLS | [观测](src/observe.rs)使用现有 Pod IP 建立 digest 或 SASL 会话。[TLS](src/client_tls.rs)检查 immutable Secret、私钥、证书链、Service DNS 和运行模板的 CA hash，连接使用 Service SNI。 |
| Admission 与运行接口 | [AdmissionReview](src/admission.rs)返回同版本封装、请求 UID、结构化原因和 HTTP 结果。[监听器](src/server.rs)提供健康与就绪状态、证书过期时间和 HTTPS。证书投影目录切换后读取同一代证书与私钥，校验成功后才替换正在服务的证书。 |

## Kubernetes 1.34.1 进程验收

复跑 `KUBEBUILDER_ASSETS=<envtest目录> bash migration/scripts/manager-parity.sh`。固定 Go 与 Rust 分别运行在独立 envtest API server。每边 64 项，含 12 项 CLI 和 52 项运行观测，0 跳过，0 差异。运行观测包括 30 个 HTTPS AdmissionReview、6 个探针端点、2 个证书 Gauge、8 项进程/请求指标和 6 个状态、命名空间、前台删除与关停结果。envtest 缺少 GC，测试看到真实 StatefulSet 前台删除状态后由测试端确认删除，使 manager 能继续到 CR finalizer。[原始输出](../../../migration/evidence/2026-12-11/manager-parity.log)

Rust 导出证书 Gauge、Linux 进程、Lease、API 请求、Webhook 与调谐统计。用户已批准 Go 运行时指标、kube-runtime 5.3.0 未导出的框架指标和进程指标的缺失豁免，并批准 Rust 新增的 `process_threads`。原生直方图编码和日志选项继续核对。 [豁免前差分](../../../migration/evidence/2026-12-11/metric-family-parity.log) · [放行后门禁](../../../migration/evidence/2026-12-11/metric-family-parity-approved.log)
