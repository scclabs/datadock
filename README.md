# datadock

`datadock`（v0.1.0）将共享只读存储上的**公共数据集**无侵入地挂载进多租户 Kubernetes 集群中的任意 Pod。

- **按池投影**：`ClusterDatasetPool` 指向存储上的 `published/` 目录，控制器为每个匹配的 Namespace 创建一套只读 Shadow PV/PVC（`datadock-pool-<pool>`）。新增数据集不会新增 PV/PVC，各数据集通过 `subPath` 区分。
- **按 Annotation 注入**：Workload 只需在 Pod 上写 `datadock.scclabs.dev/mounts`，Mutating Webhook 注入只读 Volume、VolumeMount（按数据集使用 `subPath: <dataset>/<version>`，整池不带 `subPath`）和环境变量，无需引入任何 Go 依赖。
- **版本化发布**：数据写入 `staging/`，由 `datadock-publish` 原子 rename 到 `published/<dataset>/<version>`，维护相对路径软链 `current`，并把 `ClusterDataset` 中的版本状态置为 `Ready`。
- **多层只读防护**：`ReadOnlyMany`、`readOnly: true`、`ro` 挂载选项、`Retain` 回收策略，加上 ValidatingAdmissionPolicy 保护托管的 PV/PVC。后端只读（`ro` export 或只读凭证）仍是必需项。

## 架构与核心工作流

```text
<存储根>/
├── staging/                      # 写入区：同步与校验，不在任何 PV 可见范围内
│   └── fineweb-edu/v2/
└── published/                    # ClusterDatasetPool 只指向这里
    └── fineweb-edu/
        ├── v1/
        └── current -> v1         # 相对路径软链，由 datadock-publish 维护
```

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

## 安装部署

要求 Kubernetes ≥ 1.30（Webhook `matchConditions`、ValidatingAdmissionPolicy、CRD CEL 均为 GA）。

```sh
helm install datadock oci://ghcr.io/scclabs/charts/datadock \
  --version 0.1.0 --namespace datadock-system --create-namespace
```

核心 Values 参数（完整列表见 [charts/datadock/values.yaml](charts/datadock/values.yaml)）：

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

## 使用指南

### 1. 创建 Pool 与 Dataset

```yaml
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDatasetPool
metadata:
  name: public-main
spec:
  displayName: "平台公共数据集池"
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
    - version: v1          # 默认状态为 Preparing，发布后由 datadock-publish 置为 Ready
```

更多示例（`csi-driver-nfs`、JuiceFS）见 [config/samples](config/samples)。

### 2. 发布数据

在持有读写挂载的节点或 Job 中运行镜像内自带的 `/datadock-publish`：

```sh
# 将 staging/fineweb-edu/v1 原子重命名到 published/fineweb-edu/v1，置为 Ready 并设为默认版本
datadock-publish publish --root /mnt/public --dataset fineweb-edu --version v1 --set-default
datadock-publish set-default --root /mnt/public --dataset fineweb-edu --version v2
datadock-publish deprecate --dataset fineweb-edu --version v1
```

`--register` 会在版本不存在时自动加入 `ClusterDataset`；`--skip-api` 仅执行文件系统操作。

### 3. 在 Pod 中挂载

**按数据集版本挂载**（推荐用于训练/推理任务，固定版本保证可复现）：

```yaml
metadata:
  annotations:
    datadock.scclabs.dev/mounts: |
      [{"name": "fineweb-edu", "version": "v1", "mountPath": "/data/fineweb"}]
```

**整池挂载**（推荐用于交互式开发环境）：

```yaml
metadata:
  annotations:
    datadock.scclabs.dev/mounts: '[{"pool": "*", "mountPath": "/datasets"}]'
```

`datadock.scclabs.dev/mounts` 字段说明：

| 字段 | 说明 |
|---|---|
| `name` / `pool` | 二选一：数据集名，或池名（`"*"` 表示当前 Namespace 可用的全部公共池，各池位于 `<mountPath>/<pool>`） |
| `version` | 省略时使用 `spec.defaultVersion`；版本状态必须是 `Ready` 或 `Deprecated`（`Deprecated` 返回 Warning） |
| `mountPath` | 绝对路径，不能为系统目录（`/`、`/bin`、`/usr`、`/etc` 等），且不能与同 Pod 已有或其它请求路径重叠/嵌套 |
| `containerNames` | 限定注入的容器；默认注入所有 `containers`，`initContainers` 需显式列出 |

注入的环境变量（不覆盖容器已有同名变量）：
- 按数据集：`DATASET_<NAME>_DIR`（`-` 替换为 `_` 并转大写）= `mountPath`
- 按池：`DATADOCK_POOL_<POOL>_DIR` = `mountPath`（`"*"` 时为 `<mountPath>/<pool>`）
- 使用 `"*"`：额外注入 `DATADOCK_DATASETS_DIR` = `mountPath`

## 安全模型与存储兼容性

### 多层防护

| 层次 | 措施 | 说明 |
|---|---|---|
| 后端存储 | NFS `ro` export 或只读凭证 | **必需**：只读防线的最终依据 |
| 目录布局 | PV 根目录仅指向 `published/` | **必需**：隔离 `staging/` 未发布数据 |
| Pod 安全 | 租户 Namespace 启用 PSA `baseline`/`restricted` | **必需**：防止特权容器重新挂载为读写 |
| PV / Pod | `Retain`、`ReadOnlyMany`、`ro`、`readOnly: true` | 默认开启 |
| 准入保护 | ValidatingAdmissionPolicy | 默认开启：禁止非控制器/管理员篡改或删除托管 PV/PVC，并保留 `datadock-pool-*` PVC 命名 |

### 存储驱动支持

| 后端 | 接入方式 | 说明 |
|---|---|---|
| 标准 NFS / VAST NFS / GPFS CES NFS | `source.nfs` | 节点需安装 NFS 客户端；内核复用同一 export 挂载 |
| `csi-driver-nfs` | `source.csi` | 支持 `volumeHandleTemplate` |
| CephFS CSI（静态卷） | `source.csi` | 需在 `volumeAttributes` 配置 `staticVolume: "true"` 与 `rootPath` |
| JuiceFS CSI（静态卷） | `source.csi` | 按 Namespace 区分 `volumeHandle` 时每个 Namespace 在每节点产生独立 mount pod |
| GPFS CSI / AWS FSx for Lustre CSI | 改用 NFS export | `volumeHandle` 语义固定无法嵌入 `{namespace}`，暂不直接支持 |

## 开发与测试

```sh
make manifests generate   # 生成 CRD/RBAC/DeepCopy 并经 hack/sync-chart.sh 同步到 Chart
make test                 # 运行单元测试与 envtest 集成测试
make lint helm-lint       # 运行 golangci-lint 与 Helm Chart 校验
make docker-build IMG=<registry>/datadock:dev
make helm-deploy HELM_ARGS="--set image.repository=<registry>/datadock --set image.tag=dev"
```

`api/` 是独立 Go module（`github.com/scclabs/datadock/api`），仅依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，供中心控制面按需引入。

### E2E 测试

`make test-e2e` 运行 [hack/e2e/run.sh](hack/e2e/run.sh)，针对当前 kubeconfig 指向的已安装 `datadock` 集群执行真实 PV 绑定、挂载、只读拒绝、VAP 拦截、`Released` 自愈、标签移除及删除回收测试。仅操作带 `$E2E_PREFIX`（默认 `dde2e`）前缀的对象并在退出时清理（`E2E_KEEP=1` 可保留现场）：

```sh
make test-e2e
E2E_PREFIX=mytest E2E_BUSYBOX_IMAGE=registry.local/busybox:1.36 hack/e2e/run.sh
```

常用环境变量：`DATADOCK_NAMESPACE`（默认 `datadock-system`）、`DATADOCK_IMAGE`、`E2E_STORAGE_CLASS`（默认 `shared-nfs`）、`E2E_BUSYBOX_IMAGE`（默认 `busybox:1.36`）、`E2E_TIMEOUT`（默认 `180`）、`E2E_KEEP`（默认 `0`）。

## 发布

PR 与 `main` 上的 CI 仅运行测试、lint 与 `helm lint`。在 GitHub 上发布 Release（tag `vX.Y.Z` 或 `vX.Y.Z-rc.N`）后，`.github/workflows/release.yml` 构建多架构镜像 `ghcr.io/scclabs/datadock:<version>` 并推送同版本 Chart 至 `oci://ghcr.io/scclabs/charts/datadock`。

## License

Apache License 2.0
