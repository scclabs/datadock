# datadock

`datadock`（`v0.1.1`）将共享只读存储上的**公共数据集**无侵入地挂载进多租户 Kubernetes 集群中的任意 Pod（要求 Kubernetes ≥ 1.30）。

## 核心能力与 CRD

- **按池投影（`ClusterDatasetPool`）**：指向存储上的 `published/` 目录，控制器为每个匹配的 Namespace 投影一套只读 Shadow PV/PVC（`datadock-pool-<pool>`），新增数据集不新增 PV/PVC，通过 `subPath` 隔离。
- **按 Annotation 注入（Pod Webhook）**：仅需在 Pod 上标注 `datadock.scclabs.dev/mounts`，Mutating Webhook 自动注入只读 Volume、VolumeMount（按数据集使用 `subPath: <dataset>/<version>`，整池不带 `subPath`）与环境变量。
- **版本化发布（`ClusterDataset`）**：数据写入 `staging/`，由 `datadock-publish` 原子 rename 到 `published/<dataset>/<version>`，维护 `current` 软链并置版本状态为 `Ready`。
- **多层只读防护**：`ReadOnlyMany`、`readOnly: true`、`ro` 挂载选项、`Retain` 回收策略与 ValidatingAdmissionPolicy 共同保护托管 PV/PVC（后端只读 export/凭证仍是必需项）。

## 快速开始

### 1. 安装 Chart

```sh
helm install datadock oci://ghcr.io/scclabs/charts/datadock \
  --version 0.1.1 --namespace datadock-system --create-namespace
```

### 2. 创建 Pool / Dataset 并挂载到 Pod

```yaml
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDatasetPool
metadata:
  name: public-main
spec:
  capacity: 200Ti
  namespaceSelector:
    matchLabels:
      workspace.scclabs.dev/enabled: "true"
  source:
    nfs:
      server: 10.0.0.10
      path: /public/published
```

在匹配的 Namespace 中提交 Pod（完整 YAML 与 `datadock-publish` 发布步骤见 [docs/usage.md](docs/usage.md)）：

```yaml
metadata:
  annotations:
    datadock.scclabs.dev/mounts: |
      [{"name": "fineweb-edu", "version": "v1", "mountPath": "/data/fineweb"}]
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 存储布局、Pool Reconciler、Pod Webhook 与 CRD 校验工作流 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、核心 Values 参数、cert-manager 与 VAP 配置 |
| [docs/usage.md](docs/usage.md) | Pool/Dataset 创建、`datadock-publish` CLI 与 Pod 挂载规范 |
| [docs/security-and-storage.md](docs/security-and-storage.md) | 多层只读防护模型与 NFS / CSI 存储后端兼容性 |
| [docs/development.md](docs/development.md) | 本地构建测试、E2E 测试脚本与 CI/Release 发布流程 |
| [config/samples/](config/samples/) | Pool、Dataset 与 Pod 挂载示例清单 |
| [AGENTS.md](AGENTS.md) | 项目结构与研发红线 |

## License

Apache License 2.0
