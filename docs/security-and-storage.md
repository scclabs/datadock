# 安全模型与存储兼容性

## 零信任多层只读防护

| 层次 | 措施 | 说明 |
|---|---|---|
| 后端存储 | NFS `ro` export 或只读凭证 | **必需**：只读防线的最终依据 |
| 目录布局 | Public 池仅指向 `published/`；TenantManaged 池按 `published/<namespace>` 物理隔离 | **必需**：隔离 `staging/` 未发布数据与跨租户私有数据 |
| Pod 安全 | 租户 Namespace 启用 PSA `baseline`/`restricted` | **必需**：防止特权容器重新挂载为读写 |
| PV / Pod | `Retain`、`ReadOnlyMany`、`ro`、`readOnly: true` | 默认开启，控制器自动修复 PV/PVC 只读、回收与元数据漂移 |
| Webhook 防伪造 | `pod-mutator` `matchConditions` 同时拦截 `mounts`、`injected`、`resolved` | 彻底阻止客户端不写 `mounts` 而伪造 `injected`/`resolved` 污染审计或绕过 VAP |
| 准入保护（VAP） | `protect-volumes` + `protect-pod-mounts` | 默认开启：禁止非控制器/管理员篡改/删除托管 PV/PVC 或抢占 `datadock-pool-*`；强制 `containers`/`initContainers`/`ephemeralContainers` 保持 `readOnly: true`；开启 `requireWebhookInjection` 后强制所有非豁免 Pod 必须经由 Webhook 鉴权注入，防止手写 PVC 绕过 `allowWholePoolMount: false` 与数据集级 `namespaceSelector` |

## 存储驱动支持

| 后端 | 接入方式 | 说明 |
|---|---|---|
| 标准 NFS / VAST NFS / GPFS CES NFS | `source.nfs` | 节点需安装 NFS 客户端；`TenantManaged` 池自动按 `<path>/<namespace>` 隔离 |
| `csi-driver-nfs` | `source.csi` | 支持 `volumeHandleTemplate` 与 `TenantManaged` 池 `volumeAttributes` 中的 `{namespace}` 占位符 |
| CephFS CSI（静态卷） | `source.csi` | 需在 `volumeAttributes` 配置 `staticVolume: "true"` 与 `rootPath`（租户池使用 `/tenants/{namespace}`） |
| JuiceFS CSI（静态卷） | `source.csi` | 按 Namespace 区分 `volumeHandle` 时每个 Namespace 在每节点产生独立 mount pod |
| GPFS CSI / AWS FSx for Lustre CSI | 改用 NFS export | `volumeHandle` 语义固定无法嵌入 `{namespace}`，暂不直接支持 |
