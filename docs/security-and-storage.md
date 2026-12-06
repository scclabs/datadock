# 安全模型与存储兼容性

## 多层只读防护

| 层次 | 措施 | 说明 |
|---|---|---|
| 后端存储 | NFS `ro` export 或只读凭证 | **必需**：只读防线的最终依据 |
| 目录布局 | PV 根目录仅指向 `published/` | **必需**：隔离 `staging/` 未发布数据 |
| Pod 安全 | 租户 Namespace 启用 PSA `baseline`/`restricted` | **必需**：防止特权容器重新挂载为读写 |
| PV / Pod | `Retain`、`ReadOnlyMany`、`ro`、`readOnly: true` | 默认开启，控制器自动修复 PV 只读/回收漂移 |
| 准入保护 | ValidatingAdmissionPolicy | 默认开启：禁止非控制器/管理员篡改/删除托管 PV/PVC、伪造 `managed=true` 或抢占 `datadock-pool-*` / `pv-datadock-*` 绑定，并强制直接挂载 `datadock-pool-*` 的 Pod 保持 `readOnly: true` |

## 存储驱动支持

| 后端 | 接入方式 | 说明 |
|---|---|---|
| 标准 NFS / VAST NFS / GPFS CES NFS | `source.nfs` | 节点需安装 NFS 客户端；内核复用同一 export 挂载 |
| `csi-driver-nfs` | `source.csi` | 支持 `volumeHandleTemplate` |
| CephFS CSI（静态卷） | `source.csi` | 需在 `volumeAttributes` 配置 `staticVolume: "true"` 与 `rootPath` |
| JuiceFS CSI（静态卷） | `source.csi` | 按 Namespace 区分 `volumeHandle` 时每个 Namespace 在每节点产生独立 mount pod |
| GPFS CSI / AWS FSx for Lustre CSI | 改用 NFS export | `volumeHandle` 语义固定无法嵌入 `{namespace}`，暂不直接支持 |
