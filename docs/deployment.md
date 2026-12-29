# 安装与部署

要求 Kubernetes ≥ 1.30（Webhook `matchConditions`、ValidatingAdmissionPolicy、CRD CEL 均为 GA）。

## Helm 安装

```sh
helm install datadock oci://ghcr.io/scclabs/charts/datadock \
  --namespace datadock-system --create-namespace
```

## 核心 Values 参数

完整默认值与注释见 [charts/datadock/values.yaml](../charts/datadock/values.yaml)。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `replicaCount` | `2` | 控制器副本数（开启 leader election 与 PDB） |
| `systemExcludedNamespaces` | `[kube-system, kube-public, kube-node-lease]` | 不投影、不注入的 Namespace；Release 所在 Namespace 自动追加 |
| `webhook.certManager.enabled` | `false` | 默认由内置 `cert-controller` 自签并轮换证书；设为 `true` 时改用 cert-manager |
| `webhook.workloadValidation.enabled` | `false` | 启用 Deployment/StatefulSet/DaemonSet/Job/CronJob 模板级预校验 Webhook |
| `webhook.workloadValidation.mode` | `warn` | `warn` 返回 Warning 并放行；`enforce` 拒绝非法模板 |
| `admissionPolicy.enabled` | `true` | 下发 ValidatingAdmissionPolicy 保护托管 PV/PVC、保留名称与只读挂载 |
| `admissionPolicy.requireWebhookInjection` | `true` | 强制非豁免 Pod 必须通过 `datadock` Webhook 注入挂载 Shadow PVC，防止直挂绕过受限池 |
| `admissionPolicy.exemptGroups` | `[system:masters]` | 允许修复托管 PV/PVC 的管理员组 |
| `metrics.enabled` | `false` | 在 `:8443` 以 HTTPS + authn/authz 暴露 controller-runtime 与 datadock 业务指标 |
| `metrics.serviceMonitor.enabled` | `false` | 创建 Prometheus Operator `ServiceMonitor`（支持 `caFile`/`serverName`） |
| `metrics.prometheusRule.enabled` | `false` | 创建内置告警规则 `PrometheusRule` |
| `crds.keep` | `true` | 卸载 Chart 时保留 CRD（及所有 Pool/Dataset） |

## RBAC 边界

Chart 仅下发算子运行、平台运维与发布 CLI 所需的 RBAC 资源（`<fullname>-manager`、`<fullname>-webhook-config`、`<fullname>-admin`、`<fullname>-publisher`），不包含面向终端用户或租户的聚合角色。

终端用户查看公共数据集目录（`clusterdatasetpools`、`clusterdatasets` 的只读权限）以及租户管理各自 Namespace 内 `Dataset` CR 的权限，由外部集群 RBAC 策略或上层平台统一配置（例如通过 `workspace` 的 `rbac.extraAggregatedRoles` 注入）。

## 大规模集群调优参数（Manager Flags）

控制器容器默认启用面向万级 Namespace/Dataset 规模的客户端、并发与缓存裁剪配置，也可按需通过额外参数覆盖：

- `--kube-api-qps`（默认 `50`）与 `--kube-api-burst`（默认 `100`）
- `--max-concurrent-reconciles`（默认 `4`，`ClusterDataset`/`Dataset` 控制器按 `max(2x, 8)` 并发，单池内部使用受限并发投影 Worker 池）
- `--workload-validation-mode`（默认 `warn`）
