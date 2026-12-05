# 架构与核心工作流

`datadock` 通过 **ClusterDatasetPool（池投影）** 与 **Pod Mutating Webhook（按 Annotation 注入）** 将共享只读存储上的公共数据集安全挂载到多租户 Kubernetes 集群。

## 存储目录布局

```text
<存储根>/
├── staging/                      # 写入区：同步与校验，不在任何 PV 可见范围内
│   └── fineweb-edu/v2/
└── published/                    # ClusterDatasetPool 只指向这里
    └── fineweb-edu/
        ├── v1/
        └── current -> v1         # 相对路径软链，由 datadock-publish 维护
```

## 核心组件与工作流

1. **资源投影（Pool Reconciler）**：对匹配 `spec.namespaceSelector`、处于 Active 状态且不在 `--excluded-namespaces` 中的 Namespace，控制器创建 Shadow PV（`pv-datadock-{pool}-{namespace}`，回收策略 `Retain`、`ReadOnlyMany`）与 Shadow PVC（`datadock-pool-{pool}`）。
   - PV 处于 `Released` 状态且 `claimRef.uid` 不匹配时自动清空 `claimRef.uid`/`resourceVersion` 自愈重绑；
   - Namespace 不再匹配或被删除时回收 PVC 与 `Released`/`Available` PV；
   - Pool 删除受 `datadock.scclabs.dev/pool-protection` Finalizer 保护，仍有 `ClusterDataset` 引用时报告 `DeletionBlocked`。
2. **挂载注入（Pod Mutating Webhook）**：通过 `matchConditions` 仅拦截携带 `datadock.scclabs.dev/mounts` 的 `Pod CREATE`（`failurePolicy: Fail`）。
   - 同一 Pool 仅注入 1 个 Volume（`datadock-pool-<pool>`）；
   - 不在准入阶段创建 PVC，Shadow PVC 尚未就绪时直接放行（Pod 停在 `Pending` 等待控制器投影后调度）；
   - 写入 `datadock.scclabs.dev/injected: "true"` 与 `datadock.scclabs.dev/resolved` 以便幂等和审计。
3. **CRD 校验（Validating Webhook + CEL）**：
   - `ClusterDatasetPool`：名称为 ≤49 字符的 DNS label；`purpose`（首期仅支持 `Public`）、`capacity`、`storageClassName`、`source` 不可变；`volumeHandleTemplate` 必须包含 `{namespace}`；
   - `ClusterDataset`：名称为 ≤63 字符的 DNS label；`poolRef` 不可变；`version` 不可为保留字 `current`；不允许删除处于 `Ready` 状态的版本。
