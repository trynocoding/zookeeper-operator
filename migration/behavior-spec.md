# 行为规格与差分测试设计

基线为 `72c79f06072c5118c3dc8f4135f995c7ebede824`。本文件描述源码可见行为和待执行的验证场景。比较规则和首个单元的复跑入口见 [PARITY-CONTRACT.md](PARITY-CONTRACT.md)。历史 Go 测试结果见 [feasibility-report.md](feasibility-report.md)。

## 行为合同

| 状态或触发 | 必须维护的动作顺序与可观察结果 |
| --- | --- |
| 创建、暂停、删除 | API server 按 CRD 应用结构校验和默认值，Webhook CREATE 检查命名及跨字段约束。UPDATE 语义等价 spec 可直接通过，spec 变更追加不可变校验。Reconcile 先走删除分支，再确保 finalizer，之后才采纳 pause。暂停时通过 Progressing 条件报告 `ReconciliationPaused`。 [webhook](../internal/webhook/v1alpha1/zookeepercluster_webhook.go#L38) · [入口](../internal/controller/cluster_controller.go#L92) · [暂停状态](../internal/controller/cluster_controller.go#L918) |
| 首次 bootstrap | 未有 StatefulSet 或恢复记录时，用目标副本数生成稳定 FQDN、member ID 和初始 seed。创建前校验已有 PVC，拒绝靠同名重用来源不明的数据。init 校验磁盘已有 myid 与 ordinal，负责将配置落盘。认证 Secret 遗失时，只有当前未建 StatefulSet 且没有恢复记录才允许随机生成。 [plan](../internal/controller/membership.go#L22) · [seed](../internal/controller/cluster_controller.go#L761) · [PVC](../internal/controller/ownership.go#L66) · [init](../internal/build/statefulset.go#L50) · [凭据](../internal/controller/cluster_controller.go#L665) |
| 扩容 | 写 `pendingJoin` 并返回 → 按状态发布单一 join seed 和当前 config version → 校验 PVC 与 PDB 后扩大 StatefulSet 一步 → 等待新成员可服务且 epoch 与 leader 一致，同时校验已知的 leader ID → 按配置版本 CAS 加一个成员 → 当前配置、StatefulSet、所有 voter 收敛后清理 checkpoint。配置身份偏离预期时等待。 [plan](../internal/controller/membership.go#L39) · [同步判定](../internal/controller/observe.go#L150) · [join seed](../internal/controller/membership.go#L152) · [checkpoint + apply](../internal/controller/cluster_controller.go#L197) · [成员 RPC](../internal/controller/cluster_controller.go#L343) |
| 缩容 | 等待 committed voter 可服务条件和 PDB 生效，只移除最高 ID 的一个成员。观测到配置少一个且剩余成员可服务后，向确认 znode 做 quorum 写，再读取并核对 config version，才允许更新 StatefulSet replicas。等待过剩 Pod 退出后进入下一次调整，PVC 保留待重用。 [plan](../internal/controller/membership.go#L74) · [缩容事务](../internal/controller/cluster_controller.go#L288) · [ConfirmConfig](../internal/ensemble/client.go#L346) |
| 计划外中断与升级 | 常态 PDB 用已同步 voter 的余量限制可驱逐 Ready 数，过渡态提高 floor，待 PDB status 当前 generation、允许驱逐 0 且无在途 disruptedPods 后执行成员动作。OnDelete 逐 Pod 推进，优先 follower，再处理 leader。普通走带 UID 的 eviction，429 等待。已验证恢复路径或显式 downtime opt-in 方可按分支带 UID 直接删除。Manual 要求批准值等于当前 plan hash。计划中的滚动/扩缩互斥及扩容增加余量例外需要保留。 [disruptionFloor](../internal/controller/observe.go#L189) · [victim](../internal/controller/observe.go#L355) · [执行与审批](../internal/controller/cluster_controller.go#L269) |
| 停止与恢复 | 先记录 committed replicas 与版本，后置 StatefulSet 至零。恢复按 checkpoint 启动原成员数，验证必须存在且归属正确的 PVC，init 拒绝在要求恢复时从 seed 重建。校对恢复版本、成员数、已同步 voter 和 leader 后清 checkpoint，继续正常调谐。 [membership.go](../internal/controller/membership.go#L22) · [recoverySatisfied](../internal/controller/membership.go#L184) · [ownership.go](../internal/controller/ownership.go#L66) · [init](../internal/build/statefulset.go#L70) |
| 删除与数据留存 | 外部对象的 UID 匹配是执行前提。先 foreground 删除 owned StatefulSet，等待消失。按 volume 类型及 `Retain/Delete` 逐 PVC 处理，只删经 CR UID label 识别的清理目标，缺乏证明的卷保留并报告。处理 owned discovery，再移除 finalizer。实际 PV 是否回收还取决于 StorageClass/PV。 [finalizer.go](../internal/controller/finalizer.go#L22) · [PVC labels](../internal/build/statefulset.go#L248) |
| 认证、客户端 TLS、发现 | digest 管理员凭据与模板核对，JAAS 按账户 Secret UID 和管理凭据 hash 定版。账户 Secret 不合法时工作负载动作等待，运行中的 PDB 可以继续加严。客户端 TLS 要求不可变 Secret、同一 CA bundle、服务域名和有效链，续证换 Secret 名。LB 仅公布已观测且通过端口/地址筛选的 ingress，discovery 关闭后删除 owned ConfigMap。 [ensureSuperUser](../internal/controller/cluster_controller.go#L665) · [JAAS](../internal/controller/client_auth.go#L27) · [PDB](../internal/controller/cluster_controller.go#L565) · [TLS](../internal/controller/client_tls.go#L21) · [discovery](../internal/build/resources.go#L223) |
| Webhook PKI | `bootstrap`/`renew` 创建或验证签名/serving Secret，续签保持可用 CA，校验期限及已有信任，按冲突重试。 `inject-ca` 校验目标 Webhook 与 Service，使用带前置条件的 JSON Patch 注入。Helm jobs 以命名空间和账户权限分离职责。 [PKI](../internal/webhookcert/reconcile.go#L123) · [inject](../internal/webhookcert/reconcile.go#L216) · [jobs](../charts/zookeeper-operator/templates/webhook-jobs.yaml) |

**失败和恢复。** HTTP 探针失败时，观测结果可能缺少某成员的 Zab/leader 证据。成员写遭遇 `ErrConflict` 或 `DeadlineExceeded` 时快速重看配置，其他错误走失败状态与事件。Status 写有 optimistic resourceVersion，多少个子对象已经成功 apply 由下一轮重新读出。正常 action 等待间隔为 2、5 或 10 秒，实际调谐频率还受 watch 与 workqueue 影响。[Admin 观测](../internal/ensemble/client.go#L219) · [重试与事件](../internal/controller/cluster_controller.go#L343) · [status](../internal/controller/status.go#L27) · [apply](../internal/controller/cluster_controller.go#L582)

**现行回退与状态细节。** 禁用 AdminServer 时 4lw 以 mode 和 zxid 高位推导角色、epoch，Voting 保持 nil，LeaderID 保持 0。判定允许这些字段取未知值，仍检查成员身份、角色、Ready、epoch 及唯一 leader。Planner 在已记录恢复版本时用 `actionResize` 将 StatefulSet 置零，执行器对该动作报告 `ScaleUp/Scaling`。应捕获当前 Go 的瞬时状态再比较，状态文案和枚举的任何修订由人工决定。 [4lw](../internal/ensemble/client.go#L233) · [servingVoter](../internal/controller/observe.go#L142) · [停止规划](../internal/controller/membership.go#L74) · [resize 状态](../internal/controller/cluster_controller.go#L334)

### 首个单元的可执行规格

- 每行先按 Go `TrimSpace` 去除首尾空白，忽略空行、整行 `#` 注释及无等号的行，以第一个等号区分 key/value。识别 `version` 和 `server.` 前缀，忽略其余 key。缺少版本或成员返回 `ErrNoDynamicConfig`。重复版本、重复 member ID 或无法解析的已识别项返回错误。有效版本是十六进制无符号 63 bit。成功结果保留完整原文并按成员 ID 升序输出。 [ParseConfig](../internal/ensemble/client.go#L127)
- member ID 按正的 int32 解析。地址部分为三到四段冒号分隔，host 非空，显式 quorum/election/client 端口为 1 到 65535。角色空值映射 participant，只接受 participant、observer。client 部分可省略、用单一端口或 host:port。通配 IP 归一为空 host，具体 client host 的接受和输出行为由 Go 网络工具决定。成员地址主要语法与 client host 语法分别录制。 [parseMember](../internal/ensemble/client.go#L167)
- `ServerLine` 输出 `server.N=host:quorum:election:role;client`，默认补 participant、2888、3888、2181，显式 client host 调用 JoinHostPort。录制源函数结果，另比较含换行的 `RenderDynamicSeed` 和发送给 versioned Reconfig 的 joining 文本。 [ServerLine](../internal/ensemble/types.go#L73) · [seed](../internal/build/config.go#L251) · [加入成员](../internal/ensemble/client.go#L335)

### 版本标识的输入

配置、模板、审批与发现 hash 共用 SHA-256 的小写十六进制前 16 字符，输入有各自的边界。配置 hash 用 `zoo.cfg + NUL + logback.xml`，成员 seed 变化只更新动态配置。模板 revision 对去掉 revision 注解后的 Go PodTemplateSpec JSON 取摘要。审批 hash 用冒号连接 CR UID、generation、revision、config hash。发现 hash 按 key 排序后以 NUL 分隔 key/value。差分需验证字符和缺省字段的实际编码，避免出现对象仍等价却触发滚动或批准失效。[config hash](../internal/build/config.go#L262) · [revisionHash](../internal/build/statefulset.go#L379) · [planHash](../internal/controller/observe.go#L443) · [discoveryHash](../internal/build/resources.go#L255)

## 差分观测与判定

Go oracle 用固定提交干净构建。两个控制器分别驱动隔离、同版本的 API server/ensemble，脚本输入、样例、故障点和镜像版本一致。读取 Kubernetes API、客户端探针与 ZooKeeper 配置，不通过进程日志单独判断结果。使用独立权限、CA 和合成 Secret，fixture 将生成的 UID、资源版本和凭据当作关联变量。

| 对比单元 | 同一输入及观测 | 严格判定 |
| --- | --- | --- |
| Parser/renderer | 原始字节、结构化 CR/成员 fixture → 返回值、错误类别、配置文件、revision/hash | 原始内容、顺序、哈希、成员字段及错误位置/类别逐项一致。用固定输入测试非 UTF-8 原始字节、CRLF、分隔符、空值、重复、ID/port/i64 边界。 |
| Admission/CLI | 原始 JSON HTTP、操作与旧新对象、argv/环境、PEM 文件和 API 错误 | review UID、allowed、Status reason/code/field causes、CLI 退出码、stdout/stderr 契约、文件名/权限、证书 SAN/有效期/KeyUsage/链与公私钥配对一致。随机密钥和序列号验证约束，原始 DER 不作逐字比较。 |
| Planner/apply | 一次快照及故障脚本 → 动作、API 请求、checkpoint 与 requeue | 比较动作类型/目标/前置条件、状态条件、patch 类型、资源字段、版本依赖与必要写入顺序。比较 SSA 字段所有权及列表删除结果，从 API server 读回。 |
| Kubernetes + ZooKeeper | 创建、调整、停止、恢复、rollout、删除和恢复序列 | 检查客户端可读写、member ID 与版本顺序、PDB、Pod revision、更替 UID、PVC UID 和数据、事件 reason、Webhook 握手及权限。每一步在指定状态点取样，另设总体超时。 |

归一化允许 JSON 映射键顺序、生成值的符号映射、绝对时间和 TLS 序列号。对每套环境分别检查 UID 前置条件、`resourceVersion` 的保持或变化、读后写的原样透传，以及各写入路径拒绝过期版本和恢复的行为。独立运行的版本令牌只比较引用关系。保留数组顺序、显式 false/0、缺失与空的差异、hash 输入字节、返回码、资源名和字段名。允许的日志差异见[兼容契约](PARITY-CONTRACT.md#比较规则)。

## 已有测试之外的优先用例

下列场景待验证。每行给出可以推翻预期的反例，差分开始前须先用 Go 采集实际结果。如实保留 Go 行为与预期的偏差。

| 场景 | 故障注入和观测 | 可推翻预期的结果 |
| --- | --- | --- |
| 提交后丢响应 | 适配器测试在提交后截断应答。真实控制器测试用 ValidatingAdmissionPolicy 拒绝 StatefulSet 副本变更，观察到 ZooKeeper 移除成员已提交后强制移除 leader。继任者尝试调谐后撤销拦截，检查版本、持久化数据与 PVC UID。 | 继任者重复成员修改，未确认配置就缩容，或者缩容改变现有 PVC UID。 [RPC](../internal/ensemble/client.go#L335) · [故障用例](../test/e2e/shrink_recovery_test.go) |
| PDB 异步状态 | 保持旧 generation，注入已经接受的 eviction，再让 PDB controller 追上。模拟 Ready Pod 中只有部分 voter 已同步 | 在 generation 未观测、仍可驱逐或有 in-flight eviction 时触发成员变更。envtest 已测 429，真实控制器收敛的时序待测。 [envtest](../internal/controller/apiserver_test.go#L471) · [gate](../internal/controller/cluster_controller.go#L545) |
| stale cache / SSA | list/watch 断开后 relist，同名替换目标，注入 409/429，创建后撤去 managed list 的一个条目 | 误接管新 UID、丢失第三方字段、取消用户明确 false/0，或自管列表残留旧项。 [ownership.go](../internal/controller/ownership.go#L28) · [apply](../internal/controller/cluster_controller.go#L625) |
| Lease failover / shutdown | 双副本同时服务 Webhook，Active reconcile 卡在网络写时打断领导者，记录租约、在途请求和后继观测 | 后继使用旧快照继续破坏性写，或健康副本的 Webhook 服务随 leader 退出停止。 [manager 选主](../cmd/main.go#L56) · [关闭边界](../internal/ensemble/client.go#L422) |
| TLS/SASL 网络等价 | Pod IP 连接携带 Service FQDN 的证书，再测试错误 SAN/CA。同一会话断线重建，对比 digest、明文 SASL、TLS SASL、timeout、错误认证和 session 释放 | 成功条件不同，连接可在认证结束前对上层可用，或 Pod IP 连接以错误 hostname 成功。 [TLS 配置](../internal/controller/client_tls.go#L21) · [SASL](../internal/ensemble/sasl.go#L37) |
| 同名存储 / 恢复 | 将已停止成员的 PVC 改为缺失、删除中、其他 UID，或篡改动态指针，再恢复及重调谐 | init 静默重建 ensemble 或删除未验证的 PVC。 [PVC guard](../internal/controller/ownership.go#L66) · [init](../internal/build/statefulset.go#L70) |
| 观测与传输边界 | 模拟 Admin HTTP 非 200、慢响应、超 1 MiB、缺失 voting、错误 epoch/leader、4lw 只返回 mode、TCP 半关闭 | 错将弱证据当可驱逐的已同步 voter，或超时导致累计会话/任务滞留。 [成员观测](../internal/ensemble/client.go#L219) |
| 外部 LB 和存储提供方 | 现有 LB 场景通过写 Service Status 模拟云侧观测。真实 LoadBalancer 数据面和部署目标的存储提供方需单独跑客户端读写、volume attach/恢复和回收。 | discovery 虽已更新，但客户端无法通过外部地址访问，或目标存储的实际数据和 Kubernetes 对象状态不一致。 [LB E2E](../test/e2e/client_access_test.go#L157) · [本轮 StorageClass](../hack/test-e2e.sh#L60) |
| 发布合同 | Helm/Kustomize 真实安装，轮转 serving leaf 后读取所有 manager 副本并发请求的 serial，观察错误 Secret 是否保留最后有效证书。比较业务指标和框架指标清单 | Webhook 热更、Health/Ready、CA 固定及命名权限不同。 [Helm E2E](../hack/test-e2e-helm.sh#L147) · [manager](../cmd/main.go#L96) |
| 数据类型边界 | 缺失、显式零、false、空数组、null、Kubernetes Quantity 等价写法和极值，验证 JSON、静态配置、哈希及 rollout | CRD 与 Rust 本地默认冲突，错误接受或拒绝，或语义相同输入导致意外 revision 变化。 [API](../api/v1alpha1/zookeepercluster_types.go#L126) · [准入](../internal/webhook/v1alpha1/zookeepercluster_webhook.go#L192) · [hash](../internal/build/statefulset.go#L379) |

CI 报告应包含基线 commit、环境、计划/执行/跳过数、每类差异及复现 fixture。核心边界的未执行用例不得计入通过。编译、fake 测试、envtest、真实集群与 Rust/Go 差分分别报告。
