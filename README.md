# datadock

datadock 把共享只读存储上的**公共数据集**无侵入地挂载进多租户 Kubernetes 集群中的任意 Pod。

- **按池投影**：`ClusterDatasetPool` 指向存储上的 `published/` 目录，控制器为每个匹配的 Namespace 创建一套只读 Shadow PV/PVC（`datadock-pool-<pool>`）。新增数据集不会新增 PV/PVC。
- **按 Annotation 注入**：Workload 只需在 Pod 上写 `datadock.scclabs.dev/mounts`，Mutating Webhook 注入只读 Volume、VolumeMount（`subPath: <dataset>/<version>`）和环境变量，不需要引入任何 Go 依赖。
- **版本化发布**：数据写入 `staging/`，由 `datadock-publish` 原子 rename 到 `published/<dataset>/<version>`，维护 `current` 软链，并把 `ClusterDataset` 中的版本状态置为 `Ready`。
- **多层只读防护**：`ReadOnlyMany`、`readOnly`、`ro` 挂载选项、`Retain`，加上 ValidatingAdmissionPolicy 保护托管的 PV/PVC。后端只读（`ro` export 或只读凭证）仍是必需项。

完整设计见 [docs/design.md](docs/design.md)。

## 安装

要求 Kubernetes ≥ 1.30（Webhook `matchConditions`、ValidatingAdmissionPolicy、CRD CEL 均为 GA）。

```sh
helm install datadock oci://ghcr.io/scclabs/charts/datadock \
  --version <version> --namespace datadock-system --create-namespace
```

常用参数见 [charts/datadock/values.yaml](charts/datadock/values.yaml)：

| 参数 | 默认值 | 说明 |
|---|---|---|
| `systemExcludedNamespaces` | `kube-system, kube-public, kube-node-lease` | 不投影、不注入的 Namespace；Release 所在 Namespace 自动追加 |
| `webhook.certManager.enabled` | `false` | 默认由内置 cert-controller 自签并轮换证书 |
| `admissionPolicy.enabled` | `true` | 保护托管 PV/PVC、保留 `datadock-pool-*` PVC 名称 |
| `admissionPolicy.exemptGroups` | `[system:masters]` | 允许修复托管 PV/PVC 的管理员组 |
| `rbac.datasetViewer.bindAuthenticated` | `false` | 让所有登录用户都能列出公共数据集 |
| `crds.keep` | `true` | 卸载 Chart 时保留 CRD（以及所有 Pool/Dataset） |

## 使用

### 1. 准备存储目录

```text
<存储根>/
├── staging/                 # 写入区，不在任何 PV 的可见范围内
└── published/               # Pool 只指向这里
    └── fineweb-edu/
        ├── v1/
        └── current -> v1
```

### 2. 创建 Pool 与 Dataset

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
---
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDataset
metadata:
  name: fineweb-edu
spec:
  displayName: FineWeb-Edu
  poolRef: public-main
  versions:
    - version: v1          # 初始为 Preparing，发布后变为 Ready
```

更多示例（csi-driver-nfs、JuiceFS）见 [config/samples](config/samples)。

### 3. 发布数据

在持有读写挂载的节点或 Job 中（镜像内自带 `/datadock-publish`）：

```sh
# 把 staging/fineweb-edu/v1 发布到 published/fineweb-edu/v1，置为 Ready 并设为默认版本
datadock-publish publish --root /mnt/public --dataset fineweb-edu --version v1 --set-default
datadock-publish set-default --root /mnt/public --dataset fineweb-edu --version v2
datadock-publish deprecate --dataset fineweb-edu --version v1
```

`--register` 会在版本不存在时自动加入 `ClusterDataset`；`--skip-api` 只操作文件系统。

### 4. 挂载

```yaml
metadata:
  annotations:
    # 按数据集版本挂载（训练任务推荐，固定版本保证可复现）
    datadock.scclabs.dev/mounts: |
      [{"name": "fineweb-edu", "version": "v1", "mountPath": "/data/fineweb"}]
```

```yaml
metadata:
  annotations:
    # 整池挂载（devbox 推荐）："*" 挂载当前 Namespace 可用的全部公共池，每个池位于 /datasets/<pool>
    datadock.scclabs.dev/mounts: '[{"pool": "*", "mountPath": "/datasets"}]'
```

| 字段 | 说明 |
|---|---|
| `name` / `pool` | 二选一：数据集名，或池名（`"*"` 表示全部可用公共池） |
| `version` | 省略时使用 `spec.defaultVersion`；版本必须是 `Ready` 或 `Deprecated` |
| `mountPath` | 绝对路径，不能是系统目录，且不能与其他挂载重叠 |
| `containerNames` | 限定注入的容器；默认注入所有 `containers`，`initContainers` 需显式列出 |

注入的环境变量：`DATASET_<NAME>_DIR`（按数据集挂载）、`DATADOCK_POOL_<POOL>_DIR`（按池挂载）、`DATADOCK_DATASETS_DIR`（`"*"` 挂载）。已有的同名环境变量不会被覆盖。

Webhook 在解析失败、数据集或版本不存在、版本仍为 `Preparing`、Namespace 不在 Pool 的选择器内时直接拒绝 Pod，并在错误信息中写明原因。

## 开发

```sh
make manifests generate   # 生成 CRD/RBAC/DeepCopy 并同步到 Chart
make test                 # 单元测试 + envtest
make lint helm-lint
make docker-build IMG=<registry>/datadock:dev
make helm-deploy HELM_ARGS="--set image.repository=<registry>/datadock --set image.tag=dev"
make test-e2e             # 在当前 kube context 上运行 e2e，见 hack/e2e/README.md
```

`api/` 是独立 Go module（`github.com/scclabs/datadock/api`），只依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，供需要强类型的控制面引用。

## 发布

PR 与 main 上的 CI 只运行测试、lint 与 `helm lint`。在 GitHub 上发布 Release（tag `vX.Y.Z`，或预发布 `vX.Y.Z-rc.N`）后，`release.yml` 构建多架构镜像 `ghcr.io/scclabs/datadock:<version>`，并把同版本 Chart 推送到 `oci://ghcr.io/scclabs/charts/datadock`。

## License

Apache License 2.0
