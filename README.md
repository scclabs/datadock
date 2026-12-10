# datadock

`datadock`（`v0.2.0`）将共享只读存储上的**公共与租户数据集**无侵入地挂载进多租户 Kubernetes 集群中的任意 Pod（要求 Kubernetes ≥ 1.30）。

## 核心能力与 CRD

- **按池投影（`ClusterDatasetPool`）**：支持 `Public`（公共池）与 `TenantManaged`（租户按 Namespace 物理路径隔离池），控制器为每个匹配的 Namespace 投影一套只读 Shadow PV/PVC（`datadock-pool-<pool>`），支持 `nodeAffinity`、`volumeMetadata`、`paused` 维护开关与 `allowWholePoolMount` 控制。
- **按 Annotation 注入（Pod & Workload Webhook）**：仅需在 Pod 上标注 `datadock.scclabs.dev/mounts`，Mutating Webhook 自动注入只读 Volume、VolumeMount（支持 `subPath` 子目录挂载、自定义 `envName`、`disableEnv`）与环境变量；支持可选的 Workload Template 预校验 Webhook（`Deployment`/`StatefulSet`/`DaemonSet`/`Job`/`CronJob`）。
- **版本化发布（`ClusterDataset` / `Dataset`）**：数据写入 `staging/`，由 `datadock-publish` 通过文件锁原子 rename 到 `published/`，自动统计 `size`/`fileCount`、生成完整性 manifest 与 `digest`，支持 `verify`、`sync`、`unpublish`；支持数据集级 `spec.namespaceSelector` 细粒度访问控制。
- **零信任只读防护**：`ReadOnlyMany`、`readOnly: true`、`ro` 挂载选项、`Retain` 回收策略与 ValidatingAdmissionPolicy（含 `ephemeralContainers` 只读检查与防手写 Shadow PVC 绕过）共同保护托管卷。
- **运维可观测性**：内置业务 Prometheus 指标、`ServiceMonitor`/`PrometheusRule` 模板及 `kubectl-datadock` CLI（`list`/`usage`/`doctor`/`validate`/`migrate-check`）。

## 快速开始

### 1. 安装 Chart

```sh
helm install datadock oci://ghcr.io/scclabs/charts/datadock \
  --version 0.2.0 --namespace datadock-system --create-namespace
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
      datadock.scclabs.dev/enabled: "true"
  source:
    nfs:
      server: 10.0.0.10
      path: /public/published
```

在匹配的 Namespace 中提交 Pod（完整 YAML、`datadock-publish` 与 `kubectl-datadock` 使用说明见 [docs/usage.md](docs/usage.md)）：

```yaml
metadata:
  annotations:
    datadock.scclabs.dev/mounts: |
      [{"name": "fineweb-edu", "version": "v1", "mountPath": "/data/fineweb"}]
```

## 文档索引

| 文档 | 内容 |
|---|---|
| [docs/architecture.md](docs/architecture.md) | 存储布局、控制器投影、Pod/Workload Webhook 与缓存/性能设计 |
| [docs/deployment.md](docs/deployment.md) | Helm 安装、核心 Values 参数、可观测性与 VAP 配置 |
| [docs/usage.md](docs/usage.md) | Pool/Dataset 创建、`datadock-publish`、`kubectl-datadock` 与 Pod 挂载规范 |
| [docs/security-and-storage.md](docs/security-and-storage.md) | 零信任只读防护模型、受限数据集与 NFS / CSI 存储兼容性 |
| [docs/development.md](docs/development.md) | 本地构建测试、E2E 测试脚本与 CI/Release 发布流程 |
| [docs/roadmap-and-proposals.md](docs/roadmap-and-proposals.md) | F1–F8 功能演进方案（已全部落地） |
| [docs/optimization-and-hardening-plan.md](docs/optimization-and-hardening-plan.md) | 安全加固、极限性能与架构简化方案 |
| [config/samples/](config/samples/) | Public/Tenant Pool、Restricted Dataset 与 Pod 挂载示例清单 |
| [AGENTS.md](AGENTS.md) | 项目结构与研发红线 |

## License

Apache License 2.0
