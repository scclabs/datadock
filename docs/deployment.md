# 安装与部署

要求 Kubernetes ≥ 1.30（Webhook `matchConditions`、ValidatingAdmissionPolicy、CRD CEL 均为 GA）。

## Helm 安装

```sh
helm install datadock oci://ghcr.io/scclabs/charts/datadock \
  --version 0.1.1 --namespace datadock-system --create-namespace
```

## 核心 Values 参数

完整默认值与注释见 [charts/datadock/values.yaml](../charts/datadock/values.yaml)。

| 参数 | 默认值 | 说明 |
|---|---|---|
| `replicaCount` | `2` | 控制器副本数（开启 leader election 与 PDB） |
| `systemExcludedNamespaces` | `[kube-system, kube-public, kube-node-lease]` | 不投影、不注入的 Namespace；Release 所在 Namespace 自动追加 |
| `webhook.certManager.enabled` | `false` | 默认由内置 `cert-controller` 自签并轮换证书；设为 `true` 时改用 cert-manager |
| `admissionPolicy.enabled` | `true` | 下发 ValidatingAdmissionPolicy 保护托管 PV/PVC 并保留 `datadock-pool-*` PVC 名称 |
| `admissionPolicy.exemptGroups` | `[system:masters]` | 允许修复托管 PV/PVC 的管理员组 |
| `rbac.datasetViewer.bindAuthenticated` | `false` | 将 `datadock-dataset-viewer` ClusterRole 绑定到 `system:authenticated` |
| `metrics.enabled` | `false` | 在 `:8443` 以 HTTPS + authn/authz 暴露 controller-runtime 指标 |
| `crds.keep` | `true` | 卸载 Chart 时保留 CRD（及所有 Pool/Dataset） |

## 大规模集群调优参数（Manager Flags）

控制器容器默认启用面向千级以上 Namespace/Dataset 规模的客户端与并发配置，也可按需通过额外参数覆盖：

- `--kube-api-qps`（默认 `50`）与 `--kube-api-burst`（默认 `100`）
- `--max-concurrent-reconciles`（默认 `4`，`ClusterDataset` 控制器按 `max(2x, 8)` 并发）
