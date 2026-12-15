# 删除实例后如何处理保留卷

仍有原 CR 时优先使用[计划停机和原地恢复](../config/samples/README.md#计划停机和原地恢复)。以下流程只适用于原 CR 已删除、原始持久卷仍完整的场景。它涉及修改状态和卷归属，操作前请备份卷和资源清单。

## 先确认数据是否还在

缩容始终保留 PVC。删除 CR 时，Operator 等待 StatefulSet 和 Pod 清理后，按每种卷的 `reclaimPolicy` 处理。默认 Retain，Delete 只删除可确认属于该 CR 的 PVC。底层数据如何处置取决于 PV 的回收策略。临时卷或已经丢失的持久卷无法通过本流程找回。

以 `default/zk`、三个原始投票者、仅数据卷为例。先确认再无写入者，记录每个 PVC 的 UID、原集群 UID、PV、容量和对应成员。若缩容过，旧卷总数可能多于最后的投票者数量。

```bash
kubectl -n default get zk,sts,pods
kubectl -n default get pvc -l app.kubernetes.io/instance=zk \
  -o custom-columns='NAME:.metadata.name,UID:.metadata.uid,OWNER:.metadata.labels.zookeeper\.operator\.io/cluster-uid,PV:.spec.volumeName,SIZE:.status.capacity.storage'
```

原集群仍可访问时，先保存 `/zookeeper/config` 的内容。明文且未启用认证的示例可用 `kubectl -n default exec zk-0 -c zookeeper -- zkCli.sh -server zk-client:2181 get /zookeeper/config` 读取 `server.*` 和 `version=`。删除后用这份记录核对各卷。若需要只读检查数据卷，可逐卷使用下面的临时 Pod。示例检查 `data-zk-0`，对应 `myid=1`。

```bash
kubectl -n default create -f - <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: pvc-inspect
spec:
  terminationGracePeriodSeconds: 2
  restartPolicy: Never
  automountServiceAccountToken: false
  containers:
    - name: inspect
      image: zookeeper:3.9.7
      command: ["sleep", "600"]
      volumeMounts:
        - name: data
          mountPath: /data
          readOnly: true
  volumes:
    - name: data
      persistentVolumeClaim:
        claimName: data-zk-0
        readOnly: true
YAML
kubectl -n default wait pod/pvc-inspect --for=condition=Ready --timeout=120s
kubectl -n default exec pvc-inspect -- sh -ec '
  cat /data/myid
  active=$(sed -n "s/^dynamicConfigFile=//p" /data/conf/zoo.cfg | tail -1)
  printf "active=%s\n" "$active"
  cat "$active"'
kubectl -n default delete pod pvc-inspect
```

核对每个成员的 `server.*`、地址和版本。活跃文件名如 `zoo.cfg.dynamic.100000000`，最后一段是十六进制版本，可与原记录交叉核对。恢复时使用无前导零的十六进制字符串。只看目录里最大的文件名无法确定最后提交的配置。**不能确认原成员集合或版本、卷身份不一致、卷正在删除或缺卷时，保持停机。** 不要补空 PVC 或篡改 myid。

## 确认后再授权接管

使用保存的原始清单，保持 namespace、名称、原副本数、存储布局、集群域和认证模式一致。提前准备客户端账号及证书 Secret。尤其不能切换 TLS 模式，动态成员文件里的客户端地址必须与静态监听设置匹配。

1. 用原始清单重新创建 CR。确认状态报告 `existing PVC ... requires explicit recovery`，且未启动新 StatefulSet。
2. 将已核实的原成员数和十六进制配置版本写入 status。以下 Bash 命令只适用于确认原成员为 1、2、3 的情况，需要 status 更新权限和 jq。
3. 先读回记录，再逐个授权已核实的 PVC。最后一只卷完成授权后可能立即启动。若有独立日志卷或额外保留卷，也需逐一确认，控制器会检查匹配选择器的所有卷。

```bash
kubectl -n default get zk zk -o yaml
read -r -p '已确认的原配置版本（十六进制，不带 0x 和前导零） ' version
if [[ $version =~ ^(0|[1-9a-fA-F][0-9a-fA-F]*)$ ]]; then
  kubectl -n default patch zk zk --subresource=status --type=merge \
    -p "$(jq -nc --arg v "$version" '{status:{recoveryReplicas:3,recoveryVersion:$v}}')"
else
  echo "版本格式不正确，停止恢复" >&2
fi
kubectl -n default get zk zk -o json | jq '.status | {recoveryReplicas,recoveryVersion}'
```

仅在读回记录正确且这三只卷全部核实后运行下段。不要按标签批量改写未确认的 PVC。

```bash
cruid=$(kubectl -n default get zk zk -o jsonpath='{.metadata.uid}')
if [[ -n $cruid ]]; then
  kubectl -n default label pvc data-zk-0 data-zk-1 data-zk-2 \
    "zookeeper.operator.io/cluster-uid=$cruid" --overwrite
fi
kubectl -n default get zk zk -w
```

恢复时先启动记录中的原成员。成员数量、配置版本、全部同步票和 leader 符合记录后，控制器清除恢复记录，再处理新的副本目标。若卡住，检查 [PVC 归属](../internal/controller/ownership.go)、init 容器日志和 `status.operation.message`。完成后核对业务 znode 数据和 ACL，确认客户端能重新连接。
