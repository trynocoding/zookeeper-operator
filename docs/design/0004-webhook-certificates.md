# 0004：由 Helm 安装并自动续签 Webhook 证书

## 摘要

Operator Chart 不依赖 cert-manager。两个 Helm Hook Job 安排首次签发和 CA 注入；一个 CronJob 定期检查并在原 CA 下续签。根和叶分别使用 ECDSA P-256。默认 CA 有效期 **36,500 天**、叶证书有效期 **3,650 天**；每日检查，在叶证书剩余不超过 **90 天**时续签。有效期、续签窗口和检查频率均可通过 Helm 配置。自动化不换 CA、不重启 Operator、不改写非空信任包。

## 证书管理不放进 Operator

原安装脚本先创建证书，再部署 Webhook，最后填充信任包。这个次序必须保留：Operator 容器在挂载证书后才能启动，而注入需要 Webhook 配置对象已经存在。把签发放进 Operator 启动过程会打破第一个依赖，还会把 CA 私钥或证书写权限交给长期运行的进程。只做安装 Job 则无法从叶证书到期中恢复。因此在同一镜像中提供 `/manager` 和 `/certtool`，后者也供开发用的 `make deploy` 调用。

| 阶段 | 控制流 | 凭据与权限 |
| --- | --- | --- |
| `pre-install`、`pre-upgrade` | 权重 `-10` 的临时 SA/RBAC 就绪，再运行权重 `0` 的 `bootstrap` Job | 获取两个指定 Secret、更新指定服务端 Secret、读取指定 Webhook 配置；只有该阶段可在 release 命名空间创建 Secret |
| Helm 普通资源 | 创建 Deployment、Service、Webhook、注入和续签所需 SA/RBAC | Manager 只在独立的 workload 命名空间拥有 Secret API 权限；在 release 命名空间只挂载服务端 Secret |
| `post-install`、`post-upgrade`、`post-rollback` | Helm 等待 Deployment 后运行 `inject-ca` Job | kubelet 只投影公开 `ca.crt`；Job 不访问 Secret API，只能 `get/patch` 指定 Webhook 配置 |
| 按配置的 UTC 调度（默认每日） | `renew` CronJob，`concurrencyPolicy: Forbid` | 读取两个指定 Secret 和指定 Webhook 配置，只能更新服务端 Secret |

遇到并发更新，`renew` 重新读取状态后重试；CA 注入以资源版本为前提，只修改找到的 Webhook 条目。临时 Hook RBAC 在成功时清理；Helm 遭中断时可能残留，Job 有 TTL，重试会清掉同名临时资源。若 release 已废弃、命名空间不会重建，按 release 标签检查并手动清理以 `-bootstrap` 结尾的 SA、Role、RoleBinding、ClusterRole、ClusterRoleBinding。不要把同名 Helm release 的所有 RBAC 一并删除。

## 修改证书策略不会重写已签发的证书

| Helm 值 | 默认 | 应用时机 |
| --- | ---: | --- |
| `webhook.certificates.caValidityDays` | `36500` | 首次安装生成 CA；手工换根显式使用同一策略。修改值不替换现有 CA。 |
| `webhook.certificates.servingValidityDays` | `3650` | 下次签发叶证书时用新有效期。升级不因这个设置替换一张仍有效的证书。 |
| `webhook.renewal.renewBeforeDays` | `90` | 新的续签 Job 比较现有叶证书的实际剩余时间；剩余天数不超过阈值才续签。增大窗口可能使下次检查立即续签。 |
| `webhook.renewal.schedule` | `17 3 * * *` | 设置新续签任务的 UTC 检查频率，而非证书有效期。 |

例如，某环境可以通过 `helm upgrade --install … -f webhook-policy.yaml` 使用以下策略：

```yaml
webhook:
  certificates:
    caValidityDays: 3650
    servingValidityDays: 365
  renewal:
    renewBeforeDays: 30
    schedule: "17 3 * * *"
```

Chart 的 schema 校验字段为整数，渲染时再校验跨字段关系；`/certtool` 在访问集群或生成材料前执行同样的校验：`0 < renewBeforeDays < servingValidityDays < caValidityDays <= 100000`。上限为有效期计算和 CA 告警余量预留 `time.Duration` 空间。新证书的到期时间不得超过**当前真实 CA** 的 `NotAfter`；即使新填写的 `caValidityDays` 合法，也不会延长一张旧 CA。无法签发所要求的完整叶证书时，任务报错且不替换现有证书；缩短叶证书策略或走手工换根，不自动降级。

`bootstrap` 和 `renew` 使用相同的策略输入，但分工不同：安装和升级只补签缺失或已过期的叶证书；有效期尚未结束的证书即使进入提前续签窗口，也由 `renew` 处理。策略更新和回滚只改变后续签发与检查，不撤回已发证书。已经启动的 Job 保留启动时的参数；要求明确切换生效点时，先暂停续签并等当前任务结束。

续签窗口应覆盖多次计划检查和预期停机时间。Chart 不从任意 Cron 表达式推断可靠的最长检查间隔；调整调度频率后，应相应调整续签窗口和失联告警阈值。没有用于 Helm 升级时强制换根的开关。

**代码审查入口：** [Helm 值](../../charts/zookeeper-operator/values.yaml)、[schema](../../charts/zookeeper-operator/values.schema.json)、[Job 模板参数](../../charts/zookeeper-operator/templates/_helpers.tpl)、[CLI 参数](../../cmd/certtool/main.go)、[策略校验](../../internal/webhookcert/policy.go)、[签发时间边界](../../internal/webhookcert/cert.go)、[续签判断](../../internal/webhookcert/reconcile.go)。

## 空信任包可以补齐，非空信任包只能验证

Webhook Service 的 `<service>.<namespace>.svc` 是证书身份，安装后不可原地变更。固定名称的集群级 Webhook 配置与 Helm ownership 阻止第二个 release，也阻止覆盖旧的 Kustomize 安装。

| 观测到的状态 | 动作 |
| --- | --- |
| 从未安装，两个 Secret 与 Webhook 配置均不存在 | `bootstrap` 生成 CA 和叶证书 |
| 原签发 Secret 存在，服务端 Secret 缺失；当前信任为空或包含该 CA | `bootstrap` 在原 CA 下补签；`renew` 报错，避免绕过 Secret 创建边界 |
| 叶证书仍有效，身份、签发和信任均匹配 | `bootstrap` 复用；`renew` 在达到配置的续签窗口前也复用 |
| 叶证书已过期，或 `renew` 发现已进入续签窗口；签发与身份匹配 | 用原 CA 签新私钥和叶证书；`renew` 要求信任包已注入 |
| 两份 Secret 的公开 CA 不是同一张证书，信任包遗漏签发 CA，或证书/SAN/密钥不匹配 | 拒绝修改，保留原数据 |
| 原签发 Secret 丢失，但 Webhook 或服务端 Secret 仍在 | 拒绝生成新根，从备份恢复或手工换根 |

对非空 `caBundle`，按证书 DER 内容比较 PEM 集合成员，不要求只放一个根，也不依赖 PEM 顺序。滚动续签只替换 `tls.crt` 和 `tls.key`，Kubelet 更新 Secret 投影后，controller-runtime 热加载；这不是即时操作。部署就绪与 `/metrics` 都不能替代实际准入请求。

## 交付与验证边界

首版的基线是 Helm CLI 3.19、Kubernetes 1.34+、单 release、单独的已有 workload 命名空间。安装和升级使用 `--atomic`，手工回滚使用 `--wait`。不支持 `--force`、`--take-ownership`、`--no-hooks`、只渲染后应用 YAML，或尚未验证的 GitOps Hook 编排。Chart 不创建 Namespace，也不部署业务实例。卸载删除 `ValidatingWebhookConfiguration`，保留 `crds/` 安装的 CRD 和工具创建的证书 Secret；Helm 不自动升级 `crds/` 里的已有 CRD。

安装中仍可能有短暂的 fail-closed 窗口。`--atomic` 在首装失败时尝试卸载。若卸载也失败，先用 `helm list --all` 和 `kubectl get validatingwebhookconfiguration ... -o yaml` 查明归属，再重试卸载；仅在确认该 release 不再运行且不能通过 Helm 恢复时，手工删除它遗留的 Webhook 配置。不要通过设置 `failurePolicy: Ignore` 消除故障信号。验收时应同时验证合法 CR 通过和非法端口冲突被业务校验拒绝。

`make test-helm` 校验 Chart 默认值与 Go 默认值一致、自定义值传入两个签发任务、非法值在渲染时被拒绝，以及生成文件一致性。Go 单测验证策略变更不影响已发证书、调整窗口后按预期续签、现有 CA 剩余寿命不足时拒签，以及手工生成新根时应用自定义值。`make test-e2e-helm` 在独立 kind 集群使用实际 Helm 和 API Server，验证非默认有效期、升级与回滚保留证书、CronJob 按配置续签，以及失败清理、双 CA、私钥恢复和卸载重装。没有为未发布的开发版 Kustomize 安装提供原地迁移。

## 运维手册

### 观察续签是否真的在运行

Operator metrics Service 暴露以下两个 Unix 秒时间戳；挂载文件读不到或解析失败时返回 `NaN`，不把它当作健康。

| 信号 | 触发条件 |
| --- | --- |
| `zookeeper_operator_webhook_serving_cert_not_after_timestamp_seconds` | 剩余时间不超过配置的 `renewBeforeDays`（默认 90 天）；若已经开始续签但迟迟不恢复，检查 Job 及 Secret 投影 |
| `zookeeper_operator_webhook_ca_not_after_timestamp_seconds` | 剩余时间不超过 `servingValidityDays + 365` 天时签发任务记录告警；默认 4,015 天。外部监控按相同策略比较时间戳 |
| `CronJob.status.lastSuccessfulTime` | 默认每日调度下，上次成功超过 48 小时，或创建超过 48 小时仍没有成功记录；自定义调度或主动暂停时相应调整 |
| 续签 Job `Failed` 条件 | 查看 `kubectl logs job/<job>`，诊断后重新执行任务 |

CA 告警比实际拒签条件多留 365 天。专门配置短有效期 CA 时，若初始寿命已低于告警阈值，可能从首次安装就告警；这不代表 CA 已经无法签发。只做预检也不能证明写路径可用，所以发布 E2E 会注入短效测试叶证书、从 CronJob 模板执行续签，再检查 Pod UID、对外提供的证书和实际准入。线上无需安装 Prometheus 才能续签；告警由客户的监控系统收集这些信号。

### 查找对象并备份

以下命令在可信管理机上执行，需要 `kubectl`、`jq`、`openssl`，以及与镜像同版本的 `certtool`（可通过 `make build` 构建）。备份含签发和服务端私钥：限制访问、加密保存，不写到工单或日志。生产集群应开启 Kubernetes Secret 静态加密（托管集群可向服务商确认）。Secret 的 base64 不是加密。

```bash
export NS=zookeeper-operator-system RELEASE=zookeeper-operator WORKLOAD_NS=default
export CFG=zookeeper-operator-validating-webhook-configuration
SVC=$(kubectl get validatingwebhookconfiguration "$CFG" -o jsonpath='{.webhooks[0].clientConfig.service.name}')
SERVING=$(kubectl -n "$NS" get secret -l "app.kubernetes.io/instance=$RELEASE" \
  --field-selector type=kubernetes.io/tls -o jsonpath='{.items[0].metadata.name}')
SIGNING="$SERVING-ca"
CRON=$(kubectl -n "$NS" get cronjob -l "app.kubernetes.io/instance=$RELEASE" -o jsonpath='{.items[0].metadata.name}')

umask 077
WORK=$(mktemp -d)
read_policy() {
  local values ca serving before
  values=$(helm -n "$NS" get values "$RELEASE" --all -o json) || return
  ca=$(jq -er '.webhook.certificates.caValidityDays' <<< "$values") || return
  serving=$(jq -er '.webhook.certificates.servingValidityDays' <<< "$values") || return
  before=$(jq -er '.webhook.renewal.renewBeforeDays' <<< "$values") || return
  POLICY_ARGS=("--ca-validity-days=$ca" "--serving-validity-days=$serving" "--renew-before-days=$before")
}
probe() {
  kubectl create --dry-run=client -f config/samples/zk_v1alpha1_zookeepercluster.yaml -o json |
    jq --arg ns "$WORKLOAD_NS" --arg name "webhook-probe-$(date +%s)" \
      '.metadata.namespace = $ns | .metadata.name = $name' |
    kubectl create --dry-run=server -f -
}
for name in "$SIGNING" "$SERVING"; do
  kubectl -n "$NS" get secret "$name" -o json |
    jq 'del(.metadata.resourceVersion,.metadata.uid,.metadata.creationTimestamp,.metadata.managedFields)' \
    > "$WORK/$name.json"
done
```

误删签发 Secret 时，用仍与 `caBundle` 对应的备份执行 `kubectl create -f "$WORK/$SIGNING.json"`。误删服务端 Secret 时，优先恢复其备份；也可恢复签发 Secret 后运行同 release 的 Helm 升级触发 `bootstrap` 补签。若补签成功但证书还未投影，等待后验证准入。恢复后可用 `kubectl -n "$NS" create job --from="cronjob/$CRON" webhook-cert-check` 验证，不要在计划换根的中间阶段触发该任务。

### 立即应用新的叶证书有效期

若不想等下次常规续签，先完成 Helm 策略更新，再用同版本的 `certtool` 按当前 release 的生效值显式续签。没有配置变更时也可用此命令演练同 CA 续签。不要在计划换根期间执行。

```bash
read_policy && bin/certtool renew --force --namespace "$NS" --release "$RELEASE" --service "$SVC" \
  --configuration "$CFG" --serving-secret "$SERVING" --signing-secret "$SIGNING" "${POLICY_ARGS[@]}"
probe
```

### 计划换根：先信任新根，再使用新证书

以下示例适用于**当前只有旧签发根**的正常状态。已有重叠信任时，先查明上一次切换进行到哪一步。不要把信任包覆盖回单根，也不要与 Helm 变更或手工续签并行。

1. 暂停 CronJob，查看 `status.active`，等定时和手工签发任务结束。安全备份后准备新证书，并验证当前信任包含且仅包含备份里的原根（示例保守地要求原始 PEM 字节相同）。

   ```bash
   kubectl -n "$NS" patch cronjob "$CRON" --type=merge -p '{"spec":{"suspend":true}}'
   kubectl -n "$NS" get cronjob "$CRON" -o jsonpath='{.status.active}'
   read_policy && bin/certtool new-root --namespace "$NS" --service "$SVC" --out-dir "$WORK/new" "${POLICY_ARGS[@]}"
   jq -r '.data["ca.crt"]' "$WORK/$SIGNING.json" | base64 -d > "$WORK/old-ca.crt"
   kubectl get validatingwebhookconfiguration "$CFG" -o jsonpath='{.webhooks[0].clientConfig.caBundle}' |
     base64 -d > "$WORK/trusted-ca.crt"
   cmp "$WORK/old-ca.crt" "$WORK/trusted-ca.crt"  # 不同则停止并调查
   (cat "$WORK/old-ca.crt"; printf '\n'; cat "$WORK/new/ca.crt") > "$WORK/dual-ca.crt"
   ```

2. 将双 CA 写入 `caBundle`。保持原服务端证书，先确认原准入仍通过并留出控制面的配置传播时间。HA 控制面的一次 dry-run 只验证了处理该请求的 API Server，不足以证明所有 API Server 都已经更新。写入使用资源版本，若冲突须先调查，不盲目重试。当前 Chart 只有一个生成的 Webhook 条目，命令对名称也做了检查。

   ```bash
   b64() { base64 < "$1" | tr -d '\n'; }
   update_bundle() {
     local rv
     rv=$(kubectl get validatingwebhookconfiguration "$CFG" -o jsonpath='{.metadata.resourceVersion}') || return
     jq -n --arg rv "$rv" --arg ca "$(b64 "$1")" '[
       {op:"test",path:"/metadata/resourceVersion",value:$rv},
       {op:"test",path:"/webhooks/0/name",value:"zookeepercluster-validate.zookeeper.operator.io"},
       {op:"add",path:"/webhooks/0/clientConfig/caBundle",value:$ca}]' > "$WORK/trust-patch.json" || return
     kubectl patch validatingwebhookconfiguration "$CFG" --type=json --patch-file "$WORK/trust-patch.json"
   }
   update_bundle "$WORK/dual-ca.crt"
   probe
   ```

3. 更新两个 Secret。以下函数把补丁写到保护目录而不把私钥放进命令行参数，并用资源版本保护每一次写入。

   ```bash
   update_secret() {
     local name=$1 rv patch="$WORK/secret-patch.json"
     shift
     rv=$(kubectl -n "$NS" get secret "$name" -o jsonpath='{.metadata.resourceVersion}') || return
     python3 - "$rv" "$@" > "$patch" <<'PY'
   import base64, json, pathlib, sys
   data = {}
   for source in sys.argv[2:]:
       file = pathlib.Path(source)
       data[file.name] = base64.b64encode(file.read_bytes()).decode()
   print(json.dumps({'metadata': {'resourceVersion': sys.argv[1]}, 'data': data}))
   PY
     kubectl -n "$NS" patch secret "$name" --type=merge --patch-file "$patch"
   }
   update_secret "$SIGNING" "$WORK/new/ca.crt" "$WORK/new/ca.key"
   update_secret "$SERVING" "$WORK/new/ca.crt" "$WORK/new/tls.crt" "$WORK/new/tls.key"
   ```

4. 查看每个 `app.kubernetes.io/instance=$RELEASE,app.kubernetes.io/component=manager` 的 Pod。逐一运行 `kubectl -n "$NS" port-forward pod/<pod> 9443:9443`，另开终端查看对外证书，核对指纹等于新叶证书。Secret 投影有延迟；`Updated current TLS certificate` 日志只作辅助。随后再做服务端 dry-run；两项均成功才执行 `update_bundle "$WORK/new/ca.crt"`。切换验证失败时保留双 CA，优先恢复两份 Secret 到同一根，不继续删根。

   ```bash
   openssl x509 -in "$WORK/new/tls.crt" -noout -fingerprint -sha256
   openssl s_client -connect 127.0.0.1:9443 -servername "$SVC.$NS.svc" \
     -CAfile "$WORK/new/ca.crt" -verify_hostname "$SVC.$NS.svc" -verify_return_error </dev/null |
     openssl x509 -noout -fingerprint -sha256
   probe
   ```

5. 移除旧根后再次验证合法及非法 CR，再恢复之前的 CronJob 暂停状态和 Helm 操作。如果原先未暂停，执行 `kubectl -n "$NS" patch cronjob "$CRON" --type=merge -p '{"spec":{"suspend":false}}'`。更新加密备份并清理含明文私钥的工作目录。

如果怀疑私钥已经泄露，不应把上述无中断计划当作安全保证：旧根留在信任包里期间，仍可验证其签发的旧证书；紧急撤掉旧根有时比维持准入可用更重要。等 100 年才更换 CA 也不是承诺；当算法或信任条件变化时，应主动换根。
