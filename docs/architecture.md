# 架构与核心工作流

`datadock` 通过 **ClusterDatasetPool（池投影）**、**ClusterDataset / Dataset（版本化目录）** 与 **Pod / Workload Webhook（按 Annotation 注入与预检）** 将共享只读存储上的公共与租户数据集安全挂载到多租户 Kubernetes 集群。

## 存储目录布局

```text
<公共池根 (purpose: Public)>/
├── staging/                      # 写入区：同步与校验，不在任何 PV 可见范围内
│   └── fineweb-edu/v2/
└── published/                    # ClusterDatasetPool 只指向这里
    └── fineweb-edu/
        ├── v1/
        └── current -> v1         # 相对路径软链，由 datadock-publish 维护

<租户池根 (purpose: TenantManaged)>/
├── staging/<namespace>/<dataset>/<version>/
└── published/<namespace>/<dataset>/<version>/   # 每个 Namespace 的 Shadow PV 仅指向本 Namespace 子目录
```

## 核心组件与工作流

1. **资源投影（`ClusterDatasetPoolReconciler`）**：对匹配 `spec.namespaceSelector`、处于 Active 状态且不在 `--excluded-namespaces` 中的 Namespace，控制器创建 Shadow PV（`pv-datadock-{pool}-{namespace}`，回收策略 `Retain`、`ReadOnlyMany`）与 Shadow PVC（`datadock-pool-{pool}`）。
   - 支持 `spec.paused` 暂停对账、`spec.nodeAffinity` 节点拓扑亲和性与 `spec.volumeMetadata` 标签/注解透传；
   - 自动修复 PV/PVC 上的漂移（`ReadOnlyMany`、`Retain`、`mountOptions`、标签/注解与 `claimRef`），并在 PV 处于 `Released` 且 `claimRef.uid` 不匹配时自愈重绑，同时发出结构化 Events；
   - Namespace 变更通过 `SelectorCache` 精准路由仅将受影响的 Pool 入队，对账时下推 `MatchingLabelsSelector` 并使用受限并发 Worker 池投影，支撑万级 Namespace 规模；
   - Pool 删除受 `datadock.scclabs.dev/pool-protection` Finalizer 保护，仍有 `ClusterDataset` 或 `Dataset` 引用时报告 `DeletionBlocked`；
   - Informer 缓存仅保留托管 PV/PVC 与精简字段的 `Namespace` / `ClusterDataset` / `Dataset`（剔除 `managedFields`、`last-applied-configuration` 以及 `description`/`tags`/`size`/`digest` 等纯展示字段），并通过 `FieldIndexer`（`spec.poolRef`、`metadata.labels.pool`）实现 O(1) 索引查询。
2. **目录状态聚合（`ClusterDatasetReconciler` & `DatasetReconciler`）**：校验引用 Pool 的存在性与用途匹配（`Public` vs `TenantManaged`），汇总 `ReadyVersions` 与 Conditions，并以 O(1) 增量 Delta 维护业务 Prometheus 指标。
3. **挂载注入与预校验（Pod & Workload Webhook）**：
   - `pod-mutator` 通过 `matchConditions` 拦截携带 `mounts`、`injected` 或 `resolved` 任一 Annotation 的 `Pod CREATE`（`failurePolicy: Fail`），防止客户端伪造托管 Annotation；
   - 同一 Pool 仅注入 1 个只读 Volume（`datadock-pool-<pool>`），支持 `ClusterDataset` 与 `Dataset`、数据集内 `subPath`、自定义 `envName`、`disableEnv`、池级 `allowWholePoolMount` 与数据集级 `spec.namespaceSelector` 交集校验；
   - 不在准入阶段创建 PVC，Shadow PVC 尚未就绪时直接放行（Pod 停在 `Pending` 等待控制器投影后调度）；
   - 可选 `vworkload` Validating Webhook 在 `Deployment`/`StatefulSet`/`DaemonSet`/`Job`/`CronJob` 创建/更新时前置校验模板（支持 `warn`/`enforce` 模式）。
4. **CRD 校验（Validating Webhook + CEL）**：
   - `ClusterDatasetPool`：名称为 ≤49 字符 DNS label；`purpose`（`Public`/`TenantManaged`）、`capacity`、`storageClassName`、`nodeAffinity`、`source` 不可变；`TenantManaged` 池的 CSI `volumeAttributes` 必须包含 `{namespace}` 占位符；禁止 `volumeMetadata` 使用 `datadock.scclabs.dev/` 保留前缀；禁止在存在受限数据集时开启 `allowWholePoolMount`；
   - `ClusterDataset` / `Dataset`：名称为 ≤63 字符 DNS label；`poolRef` 不可变；`version` 不可为 `current`；不允许删除 `Ready` 版本或将 `Ready`/`Deprecated` 回退为 `Preparing`；`ClusterDataset` 设置 `namespaceSelector` 时所属池必须 `allowWholePoolMount: false`。
