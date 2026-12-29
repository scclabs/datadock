# datadock 常见功能演进与实施方案

本文档基于 `datadock` 的架构与代码基线，系统梳理在多租户 AI/数据平台生产环境中最常见、高价值的扩展功能，并给出分阶段、可落地的技术实施方案。

---

## 1. 设计边界与原则

在规划新功能前，所有提案必须遵守 `datadock` 的核心架构边界（与 [AGENTS.md](../AGENTS.md) 和 [docs/security-and-storage.md](./security-and-storage.md) 保持一致）：

1. **控制面零存储接触**：Controller 与 Webhook 始终只操作 Kubernetes API 对象，不挂载、不读写共享存储；所有文件系统操作严格限定在独立运行的 `datadock-publish` 或外部数据发布 Job 中。
2. **只读与 Retain 不变式**：托管 Shadow PV/PVC 必须保持 `ReadOnlyMany`、`Retain`、`datadock.scclabs.dev/managed=true` 标签，以及 ValidatingAdmissionPolicy 保护。
3. **准入零副作用**：Pod Mutating Webhook 不在准入阶段创建 PV/PVC，不依赖阻塞式外部 I/O，保障 API Server 准入链路低延迟。
4. **`api/` 模块极简依赖**：`github.com/scclabs/datadock/api` 仅依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，所有新增字段优先使用 CRD CEL 校验（注意避免在 Go 注释中使用 `''`，统一使用 `size(x) == 0`）。
5. **明确 Non-Goals（不纳入本仓库范围）**：
   - 不做数据拉取、格式转换或 ETL 任务编排（交由 Argo Workflows / Tekton / CronJob + `datadock-publish`）；
   - 不做数据缓存加速层（如 Fluid/Alluxio/JuiceFS 缓存管理属于存储驱动层职责）；
   - 不做可写共享数据集挂载（多租户共享写属于独立安全模型）。

---

## 2. 功能建议全景与优先级矩阵

| 优先级 | 编号 | 功能模块 | 核心价值 | 改动范围 | API 兼容性 | 阶段 |
|---|---|---|---|---|---|---|
| **P0** | F1 | 业务可观测性与告警体系 | 补齐生产监控盲区，量化投影健康度与 Webhook 注入/拒绝分布 | `internal/metrics`、`internal/controller`、`internal/webhook`、`charts/` | 完全兼容 | 阶段一 |
| **P0** | F2 | `datadock-publish` 发布闭环增强 | 自动回填 `size`/`fileCount`、数据完整性校验、目录与 CR 对账（`verify`/`sync`/`unpublish`） | `cmd/datadock-publish`、`internal/publish`、`api/v1alpha1` | 向后兼容 | 阶段一 |
| **P0** | F3 | Pod 挂载体验增强 | 支持数据集内子目录挂载（`subPath`）、自定义环境变量名、池级禁用整池挂载开关 | `api/v1alpha1`、`internal/mounts`、`internal/webhook/v1` | 向后兼容 | 阶段一 |
| **P1** | F4 | Shadow PV 拓扑亲和性与维护控制 | 解决存储仅在部分节点/可用区可达的调度问题；支持 `paused` 维护开关与元数据透传 | `api/v1alpha1`、`internal/projector`、`internal/controller` | 向后兼容 | 阶段二 |
| **P1** | F5 | `kubectl-datadock` 运维与审计 CLI | 解答“谁在用某版本”“为何未投影/Pending”，提供提交前离线校验 | 新增 `cmd/kubectl-datadock` | 无 API 变更 | 阶段二 |
| **P1** | F6 | 数据集级细粒度访问控制 | 支持受限/授权数据集按 Namespace 隔离，而不必为每个数据集单独建 Pool | `api/v1alpha1`、`internal/webhook/v1`、`internal/controller` | 向后兼容 | 阶段二 |
| **P2** | F7 | 租户级数据集与私有池（Phase 2） | 兑现已预留的 `Dataset` CRD 与 `PoolPurposeTenantManaged`，支持团队自助发布 | `api/v1alpha1`、`internal/controller`、`internal/webhook`、`charts/` | 新增 CRD | 阶段三 |
| **P2** | F8 | Workload 模板预校验与跨池迁移引导 | 在 Deployment/Job 创建阶段前置暴露挂载错误；提供多池平滑迁移能力 | `internal/webhook`、`cmd/kubectl-datadock`、`docs/` | 向后兼容 | 阶段三 |

---

## 3. 分项详细实施方案

### F1. 业务可观测性与告警体系（P0）

#### 背景与痛点
当前仅在 `metrics.enabled=true` 时暴露 `controller-runtime` 默认框架指标，缺乏 `datadock` 业务维度指标与标准监控资源。在千级 Namespace 场景下，运维团队难以及时发现：
- 某个 Pool 在部分 Namespace 长期处于未绑定/失败状态；
- 某次变更后 Webhook 拒绝率飙升或响应耗时变长；
- 仍有多少 Pod 在挂载已标记 `Deprecated` 的旧版本数据集。

#### 方案设计
1. **新增 `internal/metrics` 包**，通过 `sigs.k8s.io/controller-runtime/pkg/metrics.Registry` 注册业务指标：
   - `datadock_pool_projected_namespaces{pool}`（Gauge）：已成功 Bound 的 Shadow PVC 数量；
   - `datadock_pool_failed_namespaces{pool}`（Gauge）：当前投影失败的 Namespace 数量；
   - `datadock_pool_ready{pool}`（Gauge）：Pool Ready 状态（`1`/`0`）；
   - `datadock_dataset_versions{pool,state}`（Gauge）：各状态下数据集版本总数（按 `pool` 和 `state` 聚合，避免按 `dataset` 展开导致高基数）；
   - `datadock_webhook_pod_mutations_total{result,reason}`（Counter）：`result` 为 `allowed`/`mutated`/`denied`/`errored`，`reason` 归类为 `invalid_annotation`/`dataset_not_found`/`version_not_ready`/`pool_not_selected`/`path_conflict`/`forged_annotation` 等固定枚举；
   - `datadock_webhook_deprecated_mounts_total{dataset,version}`（Counter）：监控 `Deprecated` 版本的挂载频次，辅助下线决策；
   - `datadock_webhook_duration_seconds{webhook}`（Histogram）：Pod/CRD Webhook 处理延迟。
2. **Helm Chart 扩展（`charts/datadock/`）**：
   - 新增 `metrics.serviceMonitor.enabled`（默认 `false`）、`additionalLabels`、`interval`、`tlsConfig`，生成 Prometheus Operator `ServiceMonitor`；
   - 新增 `metrics.prometheusRule.enabled`（默认 `false`），内置基础告警规则（`DatadockPoolDegraded`、`DatadockWebhookHighErrorRate`、`DatadockControllerDown`）。
3. **Kubernetes Event 规范化**：
   - 在 `ClusterDatasetPoolReconciler` 中为 PV 漂移修复（`PVDriftRepaired`）、`Released` 自愈（`PVRebound`）、投影失败（`ProjectionFailed`）、删除阻塞（`DeletionBlocked`）发出结构化 Event。

#### 验收与测试
- 单元测试校验指标注册、Counter 递增与 Pool 删除时的指标清理（`DeleteLabelValues` 防止残留）；
- `make helm-lint` 与 `helm template --set metrics.enabled=true --set metrics.serviceMonitor.enabled=true` 验证渲染正确。

---

### F2. `datadock-publish` 发布闭环增强（P0）

#### 背景与痛点
- `ClusterDatasetSpec.Versions` 已定义 `size` 与 `fileCount` 字段，但当前 `datadock-publish publish` 不会自动统计并回填，导致控制台展示缺失或需人工维护；
- 缺少发布前内容校验（空目录、损坏文件、符号链接越界）与发布后一致性校验；
- 缺少安全的版本下线与清理能力（`Deprecated` 版本在确认无 Pod 使用后如何从磁盘与 CR 清理）。

#### 方案设计
1. **自动统计与元信息回填**：
   - `datadock-publish publish` 增加 `--compute-stats`（默认 `true`，可通过 `--compute-stats=false` 关闭以适配超大规模文件目录），在原子 `rename` 前于 `staging/<dataset>/<version>` 统计总字节数（格式化为 IEC 单位写入 `size`）与文件数（写入 `fileCount`）；
   - 同时扫描目录内是否存在指向版本目录之外的符号链接，默认拒绝（可通过 `--allow-external-symlinks` 放行），防止越界读取。
2. **可选完整性清单（Manifest）**：
   - 新增 `--write-manifest` 选项：在发布前生成 `.datadock-manifest.json`（记录版本、发布时间、文件数、总字节数、可选 SHA-256 抽样或全量校验和）；
   - `DatasetVersion` 可选新增 `publishedAt *metav1.Time` 与 `digest string`（最大 128 字符）字段，由 `datadock-publish` 自动回填。
3. **新增运维子命令**：
   - `datadock-publish verify --root DIR [--dataset NAME] [--version V]`：核对 `published/` 目录、软链 `current` 与集群中 `ClusterDataset` CR 的一致性（发现“磁盘存在但 CR 未 Ready”“CR 标记 Ready 但目录缺失”“`current` 与 `defaultVersion` 不一致”等问题）；
   - `datadock-publish sync --root DIR --pool POOL [--dry-run]`：扫描指定池的 `published/` 目录并输出或同步差异，便于存量存储接入与 GitOps 对账；
   - `datadock-publish unpublish --root DIR --dataset NAME --version V [--force]`：仅允许操作 `Deprecated` 且非 `defaultVersion` 的版本；执行前默认查询集群内所有 Running/Pending Pod 的 `datadock.scclabs.dev/resolved` 确认无活跃引用，再将目录移回隔离区或删除并从 CR 移除（需要配套放宽 CRD Validating Webhook 对 `Deprecated` 版本删除的校验，仍严格禁止删除 `Ready` 版本）。
4. **CLI 工程化体验**：
   - 全局支持 `--dry-run` 与 `--output json|text`，便于集成到 CI/Argo Workflows 流水线。

#### 安全与兼容性
- `publish` 流程顺序保持：先校验与统计 `staging/` → 原子 `rename` 至 `published/` → 维护 `current` 软链 → 更新 `ClusterDataset` CR，确保失败时可幂等重试（若目录已存在但 CR 仍为 `Preparing`，支持 `--resume` 完成 CR 状态更新）。

---

### F3. Pod 挂载体验增强（P0）

#### 背景与痛点
在实际训练与推理场景中，用户常遇到以下高频需求：
1. 只需挂载超大数据集下的某个子目录（如 `fineweb-edu/v1/sample-10BT` 或 `parquet/train`），而不是整个版本目录；
2. 已有业务脚本硬编码了环境变量名（如 `DATA_DIR`、`MODEL_PATH`），或希望关闭环境变量注入避免污染容器环境；
3. 某些安全要求较高的池只希望允许“按数据集显式版本挂载”，禁止用户通过 `{"pool": "*"}` 或 `{"pool": "<name>"}` 浏览整个池目录。

#### 方案设计
1. **扩展 `MountRequest`（`api/v1alpha1/annotations.go`）**：
   ```go
   type MountRequest struct {
       Kind           MountKind `json:"kind,omitempty"`
       Name           string    `json:"name,omitempty"`
       Version        string    `json:"version,omitempty"`
       Pool           string    `json:"pool,omitempty"`
       SubPath        string    `json:"subPath,omitempty"`        // 新增：数据集版本内相对子路径
       MountPath      string    `json:"mountPath"`
       EnvName        string    `json:"envName,omitempty"`        // 新增：自定义环境变量名
       DisableEnv     bool      `json:"disableEnv,omitempty"`     // 新增：禁用环境变量注入
       ContainerNames []string  `json:"containerNames,omitempty"`
   }
   ```
2. **校验与解析规则（`internal/mounts` + `internal/webhook/v1`）**：
   - `subPath`：仅允许与数据集挂载配合使用（整池挂载时禁止或明确限制）；必须为相对路径，经过 `path.Clean` 后不能以 `/` 开头、不能为 `.` 或包含 `..` 路径穿越段，禁止包含空字节与控制字符；最终拼装为 `<dataset>/<version>/<cleanSubPath>`；
   - `envName`：需满足 POSIX 环境变量命名正则 `^[A-Za-z_][A-Za-z0-9_]*$`，且不得与 `disableEnv: true` 同时设置，不得在同一 Pod 内与其他条目冲突；
   - `ResolvedMount` 保持记录最终 `subPath`，确保审计信息完整。
3. **池级整池挂载开关（`ClusterDatasetPoolSpec`）**：
   - 新增可选字段 `allowWholePoolMount *bool`（默认 `true`，保持完全向后兼容）；
   - 当为 `false` 时：
     - 显式请求 `{"pool": "<poolName>"}` 被 Webhook 拒绝；
     - 请求 `{"pool": "*"}` 时自动跳过该池（若所有可用池均禁止整池挂载则拒绝并给出明确提示）。

#### 验收与测试
- 覆盖 `subPath` 路径穿越攻击用例（`../other-dataset`、`/etc`、`a/../../b`、URL 编码字符）；
- 覆盖 `envName` 冲突与容器已有同名环境变量不覆盖的现有语义。

---

### F4. Shadow PV 拓扑亲和性与维护控制（P1）

#### 背景与痛点
1. **存储拓扑限制**：生产集群中经常存在异构节点池（如仅 GPU 节点挂载了高性能并行文件系统/特定 NFS 网段，或存储仅在单个可用区可读）。当前 Shadow PV 未设置 `nodeAffinity`，调度器可能将挂载该数据集的 Pod 调度到无法访问存储的节点，导致 `MountVolume.SetUp failed`；
2. **运维维护窗口**：在大规模集群中修改存储配置、排查投影异常或进行存储迁移时，缺少暂停单个 Pool 对账的机制；
3. **企业元数据集成**：部分集群的配额系统、成本分摊或 CSI 监控依赖 PVC/PV 上的特定 Annotation/Label（如跳过某些备份工具或配额校验）。

#### 方案设计
1. **扩展 `ClusterDatasetPoolSpec`（`api/v1alpha1/clusterdatasetpool_types.go`）**：
   - `nodeAffinity *corev1.VolumeNodeAffinity`（可选）：投影到 Shadow PV 的 `spec.nodeAffinity`；
   - `paused bool`（可选，默认 `false`）：为 `true` 时，Pool Reconciler 跳过创建/修改/回收操作，并在 `status.conditions` 中上报 `Ready=False, Reason=Paused`（或独立 `Paused=True` Condition）；
   - `volumeMetadata *VolumeMetadata`（可选）：允许配置额外的 `labels` 与 `annotations` 透传到 Shadow PV/PVC，通过 Validating Webhook 禁止覆盖 `datadock.scclabs.dev/*` 保留键。
2. **投影器与控制器改动（`internal/projector`、`internal/controller`）**：
   - `projector.Projection` 新增 `NodeAffinity` 与扩展 `Annotations`/`Labels` 字段；
   - `ClusterDatasetPoolReconciler` 在 `nodeAffinity` 字段的不可变性上需注意：Kubernetes 中 PV 的 `spec.nodeAffinity` 创建后不可变，因此 `ClusterDatasetPoolSpec.nodeAffinity` 应通过 CEL 规则设为不可变（或仅对新建 Shadow PV 生效并在文档中明确说明，推荐与 `source` 一致设为不可变以保证一致性）。

#### 验收与测试
- Envtest 验证 `nodeAffinity` 正确写入 Shadow PV，且带 `nodeAffinity` 的 Pool 在变更时被 CEL 校验拦截；
- 验证 `paused: true` 时新增匹配 Namespace 不会生成 Shadow PV/PVC，恢复 `paused: false` 后自动补齐。

---

### F5. `kubectl-datadock` 运维与审计 CLI（P1）

#### 背景与痛点
当前用户和管理员排查问题需要手工串联多个 `kubectl` 命令（查 `ClusterDataset` → 查 `ClusterDatasetPool` → 查 Namespace 标签 → 查 Shadow PVC/PV → 解析 Pod 上的 JSON Annotation），缺乏统一视角。尤其在下线旧版本数据集前，很难快速回答“集群里有哪些 Pod 正在使用 `fineweb-edu:v1`”。

#### 方案设计
在 `cmd/kubectl-datadock/` 下新增独立的轻量 kubectl 插件（可复用 `internal/mounts`、`internal/selection`、`internal/naming`，零额外控制器负担）：

1. **`kubectl datadock list [--pool POOL] [--category CAT] [--tag TAG]`**
   - 以清晰表格展示当前用户有权限看到的 `ClusterDataset`、默认版本、Ready 版本列表、总大小与所属 Pool。
2. **`kubectl datadock usage <dataset> [version] [--all-namespaces|-n NS]`**
   - 扫描匹配 Namespace 中携带 `datadock.scclabs.dev/injected=true` 的 Pod，解析 `datadock.scclabs.dev/resolved`，输出正在挂载该数据集/版本的 Pod 列表、命名空间、节点与阶段（Running/Pending）。
3. **`kubectl datadock doctor [--namespace NS] [--pod POD] [--pool POOL]`**
   - 自动诊断常见故障链路：
     - Namespace 是否被 `--excluded-namespaces` 排除或未匹配 Pool 的 `namespaceSelector`；
     - Shadow PVC/PV 是否存在、是否 `Bound`、是否存在 `Released` 冲突；
     - Pod 的 `mounts` Annotation 是否合法、对应 `ClusterDataset` 与版本是否 `Ready`；
     - 集群中 `datadock` Webhook 与 ValidatingAdmissionPolicy 是否正常运行。
4. **`kubectl datadock validate -f pod.yaml [-n NS]`**
   - 复用 `internal/mounts` 解析逻辑与集群当前 CRD 状态，在提交工作负载前执行离线/只读预检，提前暴露拼写错误、路径冲突、权限不匹配或 `Deprecated` 警告。

#### 验收与测试
- 提供单元测试（基于 fake client）覆盖所有子命令输出与退出码；
- 在 `.github/workflows/release.yml` 中同步发布多平台二进制（可选接入 Krew 清单模板）。

---

### F6. 数据集级细粒度访问控制（P1）

#### 背景与痛点
当前访问控制位于 Pool 粒度（`ClusterDatasetPool.spec.namespaceSelector`）。如果平台有 1 个大容量共享存储，同时存放了“全员公开数据集”和“仅限 A 业务线可见的商业授权数据集”，在当前设计下必须为每个授权组单独建 Pool、单独维护挂载目录与 Shadow PV/PVC，运维成本随业务线数量线性增长。

#### 方案设计
1. **API 扩展（`ClusterDatasetSpec`）**：
   - 新增可选字段 `namespaceSelector *metav1.LabelSelector`：
     - 省略（`nil`）时：继承所属 Pool 的访问范围（完全向后兼容）；
     - 设置时：Pod 所在 Namespace 必须**同时满足** `Pool.spec.namespaceSelector` 与 `Dataset.spec.namespaceSelector`（取交集）。
2. **Webhook 校验逻辑（`internal/webhook/v1`）**：
   - 在 `resolve` 按数据集名称解析时，额外使用 `selection.SelectorCache` 校验 Pod 所在 Namespace 是否匹配 `ds.Spec.NamespaceSelector`；不匹配时返回明确拒绝信息（注意不泄露敏感信息，可统一返回 `dataset %q is not accessible in namespace %q`）。
3. **关键安全边界（与整池挂载的互斥约束）**：
   - **重要**：由于整池挂载（`{"pool": "<name>"}` 或 `{"pool": "*"}`）直接挂载整个 `published/` 根目录，容器内可直接 `ls` 看到同池下的其他数据集目录，因此：
     - 若某 `ClusterDataset` 配置了 `spec.namespaceSelector`，Validating Webhook 必须校验其所属 `ClusterDatasetPool` 已设置 `allowWholePoolMount: false`（依赖 F3）；
     - 反之，若某 Pool 下已存在配置了 `namespaceSelector` 的受限数据集，禁止将该 Pool 的 `allowWholePoolMount` 改为 `true`。
   - 文档中明确说明：数据集级 `namespaceSelector` 属于**准入层控制**，若存在高合规隔离要求（防同一挂载点下同池路径遍历），仍建议配合独立 Pool + 后端存储目录级权限隔离。

#### 验收与测试
- 覆盖交集匹配、未授权 Namespace 拒绝、受限数据集与 `allowWholePoolMount: true` 池的互斥校验测试。

---

### F7. 租户级数据集与私有池（Phase 2，`Dataset` + `PoolPurposeTenantManaged`）（P2）

#### 背景与痛点
代码库已在 `api/v1alpha1` 中显式预留了第二阶段能力：
- `PoolPurposeTenantManaged`（`api/v1alpha1/clusterdatasetpool_types.go`）
- `MountKindDataset = "Dataset"`（`api/v1alpha1/annotations.go`）

在多租户 AI 平台中，除了平台维护的公共数据集（`ClusterDataset`），各个业务团队/租户也需要管理自己的私有数据集（仅本 Namespace 内可见、由团队自行发布和版本化，无需集群级 ClusterAdmin 权限）。

#### 方案设计
1. **新增 Namespace 级 CRD：`Dataset`（`api/v1alpha1/dataset_types.go`）**：
   - `scope=Namespaced`，`shortName=ds`（注意避免与 `DaemonSet` 短名冲突，建议使用 `dds`）；
   - `spec` 结构与 `ClusterDatasetSpec` 高度对称：`displayName`、`poolRef`、`defaultVersion`、`versions`；
   - 目录布局约定：在 `TenantManaged` 类型的 Pool 根目录下按 `<namespace>/<dataset>/<version>` 隔离，确保不同租户的私有数据集在物理路径上天然隔离；
   - Shadow PV 投影：针对 `PoolPurposeTenantManaged` 的 Pool，为每个匹配 Namespace 投影的 Shadow PV 其后端子路径精确指向 `<root>/<namespace>`（对于 NFS 为 `path + "/" + namespace`；对于 CSI 可在 `volumeAttributes` 模板中支持 `{namespace}` 占位符，如 CephFS `rootPath: /tenants/{namespace}`），从存储层彻底隔离跨租户访问。
2. **Webhook 与 RBAC 联动**：
   - Pod Mutating Webhook 解析 `{"kind": "Dataset", "name": "my-data", "version": "v1", "mountPath": "/data/my"}` 时，在 `req.Namespace` 下查询 `Dataset` 对象，遵循既定原则“不跨 `kind` 回退”；
   - 遵循轻量算子职责边界，Chart 仅保留算子、管理员与发布 CLI 角色（`manager` / `webhook-config` / `admin` / `publisher`）；租户对 Namespace 级 `Dataset` CR 的读写权限及公共目录（`ClusterDataset` / `ClusterDatasetPool`）的只读权限由外部 RBAC 或上层平台统一配置（例如通过 `workspace` 的 `rbac.extraAggregatedRoles`）。
3. **`datadock-publish` 扩展**：
   - 支持 `--namespace NS` 参数，以操作 `Dataset` CR 及 `<root>/staging/<ns>/<dataset>/<version>` → `<root>/published/<ns>/<dataset>/<version>`。

#### 安全与兼容性
- 严格校验 `TenantManaged` 池必须开启按 Namespace 隔离的路径模板，禁止多个租户共享同一物理根目录；
- `ClusterDataset` 只能引用 `Public` 池，`Dataset` 只能引用 `TenantManaged` 池，通过 Validating Webhook 强制隔离。

---

### F8. Workload 模板预校验与跨池迁移引导（P2）

#### 背景与痛点
1. **错误发现滞后**：当前仅在 `Pod CREATE` 时触发 Mutating Webhook。用户提交 `Deployment`、`StatefulSet`、`Job` 或 `CronJob` 时，即使 `datadock.scclabs.dev/mounts` 语法错误或数据集不存在，Workload 对象也会创建成功，用户必须深入查看 ReplicaSet/Job Events 才能发现 Pod 创建失败；
2. **不可变 Pool 迁移成本**：由于 Kubernetes PV 的存储源不可变，`ClusterDatasetPool.spec.source` 不可修改。当底层存储需要从旧 NFS 迁移到新存储集群时，缺乏标准化的平滑切换路径。

#### 方案设计
1. **可选 Workload Template 预校验 Webhook（默认关闭或通过 Helm Values 按需启用）**：
   - 新增 Validating Webhook，针对 `Deployment`、`StatefulSet`、`DaemonSet`、`Job`、`CronJob` 的 `CREATE`/`UPDATE`，使用 `matchConditions` 仅拦截 `spec.template.metadata.annotations` 中包含 `datadock.scclabs.dev/mounts` 的请求；
   - 仅执行语法校验（`mounts.Parse`）、路径合法性校验与引用存在性检查，默认以 `failurePolicy: Ignore` 或返回 Admission `Warnings`（可选配置 `enforce` 模式拒绝），避免因数据集尚未发布而阻断 GitOps 声明式同步。
2. **跨池平滑迁移方案（文档 + CLI 辅助）**：
   - 提供标准双池迁移 Runbook 与 `kubectl datadock migrate-check <old-pool> <new-pool>`：
     1. 创建目标新池 `<new-pool>` 并使用相同 `namespaceSelector` 完成投影；
     2. 同步数据至新池存储并校验一致性；
     3. 评估并支持受控的 `ClusterDataset` 切换流程（或通过新版本/别名完成滚动替换），并通过 `kubectl datadock usage` 确认旧池 Pod 全部排空后再清理旧池。

---

## 4. 迭代路线图建议

建议按以下三个阶段逐步交付，保持每个阶段的变更面可控、可回归：

| 阶段 | 包含功能 | 核心目标 |
|---|---|---|
| **阶段一** | F1（可观测性）、F2（`datadock-publish` 闭环）、F3（Pod 挂载增强） | **生产就绪度提升**：补齐监控告警、自动化数据发布与高频挂载需求，零破坏性变更 |
| **阶段二** | F4（PV 拓扑与维护开关）、F5（`kubectl-datadock`）、F6（数据集级访问控制） | **企业治理与排障提效**：适配异构节点池与多团队授权隔离，大幅降低运维成本 |
| **阶段三** | F7（租户级 `Dataset` Phase 2）、F8（Workload 预校验与迁移辅助） | **多租户自助化**：补全 `v1alpha1` 预留的租户数据集蓝图，完善全生命周期体验 |

---

## 5. 实施过程中的工程规范检查清单

每项功能落地时，需严格核对以下工程要求：

- [ ] **API 与生成物同步**：修改 `api/v1alpha1/` 或 `+kubebuilder` 标记后，执行 `make manifests generate`（自动触发 `hack/sync-chart.sh`），禁止手工编辑生成文件；
- [ ] **CEL 规则规范**：所有 `+kubebuilder:validation:XValidation` 注释中禁止出现 `''`，统一使用 `size(x) == 0` 等等价表达；
- [ ] **性能与内存基线**：新增控制器 Watch 或 Webhook 查询时，必须复用 `FieldIndexer` 或内存缓存，禁止在 `PodMutator.Handle` 中触发全集群未过滤 `List`；补充对应 `*_bench_test.go` 基准测试；
- [ ] **日志规范**：遵循 Kubernetes 日志规范——首字母大写、结尾不加句号、明确资源类型、键值对成对平衡；
- [ ] **端到端验证**：核心链路改动需同步补充单元测试、envtest 集成测试，并在非生产集群通过 `make test-e2e` 与 `make lint helm-lint` 校验。
