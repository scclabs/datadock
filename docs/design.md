# DataDock 设计与首期实施方案

> 状态：v0.3（首期已实现，见 v0.1.0；本文档与代码保持一致）

## 0. 修订要点（相对初版）

| # | 修订 | 原因 |
|---|---|---|
| 1 | Pod Webhook 改用 `matchConditions` 按 Annotation 过滤，`failurePolicy: Fail` | `objectSelector` 只能匹配 label，无法按 Annotation 过滤 |
| 2 | 明确"PV 根目录 = 可见性边界"，引入 `staging/` 与 `published/` 目录分离 | Shadow PVC 位于租户空间，租户可绕过 Webhook 直接挂载 PVC 根目录 |
| 3 | CSI `volumeHandle` 改为模板，并附驱动兼容性矩阵 | 部分驱动的 volumeHandle 有固定语义；FUSE 类驱动会按 Namespace 增加挂载进程 |
| 4 | 自愈逻辑补充 `Released` PV 的 `claimRef.uid` 清理 | PVC 重建后无法重新绑定旧 PV |
| 5 | 名称长度、字符集约束改由 CEL 在 CRD 层强制 | Pod Volume 名必须是 DNS label（≤63 字符）；label 值也不超过 63 字符 |
| 6 | `namespaceSelector` 改为必填，系统空间排除列表外置到配置 | 原设计无法区分"未填写"与 `{}`，空选择器会投影到全集群 |
| 7 | Pool 后端与 Dataset 版本路径设为不可变 | PV 数据源字段不可修改；"不可变目录指针"需要由 API 层面保证 |
| 8 | Webhook 不在准入阶段创建资源 | 避免副作用、dryRun 处理和超时问题 |
| 9 | 引入 ValidatingAdmissionPolicy 保护托管的 PV/PVC | 防止租户删除或篡改 Shadow PVC，或抢先创建同名 PVC |
| 10 | 新增整池挂载：`{"pool": ...}` | 避免逐个数据集声明挂载 |
| 11 | 测试拆分为 envtest 与真实集群 e2e 两层 | envtest 不运行 kube-controller-manager，无法完成 PV 绑定、GC 和 Namespace 删除 |
| 12 | 规划二期用户自管数据集，首期预留扩展点 | 保证后续扩展不破坏现有 API |

---

## 1. 项目定位与边界

- **项目名称**：`datadock`
- **代码仓库**：`https://github.com/scclabs/datadock`
- **Go Module**：`github.com/scclabs/datadock`（API 子模块：`github.com/scclabs/datadock/api`）
- **CRD API Group**：`datadock.scclabs.dev`，版本 `v1alpha1`
- **最低 Kubernetes 版本**：**1.30**（依赖 Webhook `matchConditions`、ValidatingAdmissionPolicy、CRD CEL 转换规则，这些在 1.30 均为 GA）

**首期目标**：面向多租户 AI 训推平台提供**公共数据集**的以下能力：

1. 统一声明公共数据集；
2. 自动把只读 PVC 投影到各租户 Namespace（Shadow PV/PVC）；
3. 对任意 Workload（`devbox`、`trainjob`、`infersvc`、原生 Pod）无侵入地注入挂载。

挂载支持两种粒度：**按数据集版本挂载**、**整池挂载**。

### 1.1 核心设计原则

1. **以 Pod Annotation 作为多仓库之间的松耦合契约**：各 Workload 仓库只需写入 Annotation，不需要引入 datadock 的 Go 依赖。`api/` 作为独立轻量子模块，供需要强类型的中心控制面按需引用。
2. **按存储池投影**：每个租户 Namespace 针对每个公共池只投影 **1 套**只读 Shadow PV/PVC。新增数据集不需要增加 PV/PVC，各数据集通过 `subPath` 区分。
3. **PV 根目录就是可见性边界**（安全模型的基石）：
   - 拿到某个 Shadow PVC 的租户，就能看到它指向的整个目录树。`subPath` **只用于组织目录，不是访问控制手段**。
   - 因此公共池的 PV 只指向 `published/` 目录，其中只放"所有被投影租户都可以读"的数据。
   - 有访问限制的数据（如受许可证约束），必须拆到独立的池，或使用二期的按数据集投影。
4. **只读防线以后端为准**：后端只读（NFS export 设为 `ro`，或使用只读凭证）是**必需项**。K8s 侧的多层只读设置（`readOnly`、`ro` 挂载选项、`Retain` 回收策略）只是纵深防御。租户 Namespace 必须启用 Pod Security Admission 的 `baseline` 或 `restricted` 级别，防止特权容器重新挂载为读写。
5. **控制器只读，数据面写入单独处理**：datadock 控制器不挂载、也不写入存储。数据发布（rename、维护软链）由持有读写凭证的独立发布工具完成。

---

## 2. 存储目录布局约定

```text
<存储根>/public/
├── staging/                      # 写入区：同步、校验数据用，不在任何 PV 的可见范围内
│   └── fineweb-edu/v2/
└── published/                    # 公共池的 PV 根目录只指向这里
    ├── fineweb-edu/
    │   ├── v1/
    │   └── current -> v1         # 相对路径软链，指向 defaultVersion，由发布工具维护
    └── llama3-eval/
        └── 2026Q4/
```

- **路径由约定推导，不允许自由填写**：数据集版本路径固定为 `<ClusterDataset.metadata.name>/<version>`。CRD 中不再提供 `subPath` 字段。名称和版本号的字符集保证每一段路径都以字母或数字开头，因此结构上不可能出现 `.`、`..` 或绝对路径。
- **发布流程**：数据写入 `staging/<name>/<version>`，校验完成后在同一文件系统内原子 `rename` 到 `published/<name>/<version>`，然后把 `ClusterDataset` 中该版本的 `state` 更新为 `Ready`。
- **`current` 软链**：使用相对路径（`current -> v1`），因此在整池挂载的容器内也能正确解析。`current` 是保留名，不能用作版本号。
- **发布工具**：`cmd/datadock-publish` 运行在持有读写挂载的运维节点或 Job 中。子命令包括 `publish`、`set-default`、`deprecate`，同时负责文件系统操作和更新对应的 CR。

---

## 3. 架构与核心工作流

### 3.1 资源投影链路（Pool Reconciler）

1. 平台管理员在共享存储上按第 2 节准备目录，创建 `ClusterDatasetPool`（只指向 `published/`）以及若干 `ClusterDataset`。
2. 对于匹配 `spec.namespaceSelector`、处于 Active 状态、且不在系统排除列表中的 Namespace，控制器创建：
   - **Shadow PV**：`pv-datadock-{pool}-{namespace}`。设置 `Retain`、`ReadOnlyMany`，通过 `claimRef` 预绑定到下面的 PVC。CSI 后端的 `volumeHandle` 按模板渲染，并保证在各 Namespace 之间唯一。
   - **Shadow PVC**：`datadock-pool-{pool}`，通过 `volumeName` 精确绑定上述 PV。
3. 当 Namespace 不再匹配、被删除，或 Pool 被删除时，控制器回收 PVC 和 PV。由于回收策略是 `Retain`，底层数据不受影响。

### 3.2 挂载注入链路（Pod Mutating Webhook）

1. 上层 Workload 在 Pod Template 中写入 Annotation：

   ```yaml
   metadata:
     annotations:
       datadock.scclabs.dev/mounts: |
         [
           {"pool": "public-main", "mountPath": "/datasets"},
           {"name": "llama3-eval", "version": "2026Q4", "mountPath": "/eval"}
         ]
   ```

2. Webhook 只处理带有该 Annotation 的 Pod（通过 `matchConditions` 过滤）。处理步骤：
   1. 解析 Annotation，并解析出具体版本；
   2. 校验挂载请求；
   3. 按 Pool 合并 Volume；
   4. 注入只读 VolumeMount 和环境变量；
   5. 写入 `injected` 和 `resolved` 两个 Annotation。
3. Webhook **不在准入阶段创建任何资源**（见 7.4）。

### 3.3 按场景推荐的挂载方式

| 场景 | 推荐挂载方式 | 原因 |
|---|---|---|
| `devbox` 交互开发 | 整池挂载 `{"pool": "...", "mountPath": "/datasets"}` | 方便浏览；Pod 运行期间新发布的数据集即时可见 |
| `trainjob` / `infersvc` | 按数据集挂载，显式指定 `name` + `version` | 保证可复现，版本不会悄悄变化 |

---

## 4. 仓库目录结构

```text
datadock/
├── api/
│   ├── go.mod                            # module github.com/scclabs/datadock/api（只依赖 k8s.io/api、k8s.io/apimachinery）
│   └── v1alpha1/
│       ├── groupversion_info.go
│       ├── clusterdatasetpool_types.go
│       ├── clusterdataset_types.go
│       ├── annotations.go                # Annotation/Label 常量与 MountRequest 结构
│       └── zz_generated.deepcopy.go
├── cmd/
│   ├── main.go                           # Controller + Webhook + cert-controller + Healthz
│   └── datadock-publish/main.go          # 数据发布工具（需要读写挂载）
├── internal/
│   ├── naming/                           # 命名、哈希、环境变量名规则
│   ├── selection/                        # Namespace 选择与系统排除列表
│   ├── projector/                        # (Pool, Namespace) -> Shadow PV/PVC，纯函数
│   ├── mounts/                           # Annotation 解析、mountPath 校验
│   ├── publish/                          # staging -> published 原子发布、current 软链、CR 状态更新
│   ├── controller/
│   │   ├── clusterdatasetpool_controller.go
│   │   └── clusterdataset_controller.go
│   └── webhook/
│       ├── v1/pod_webhook.go             # Pod Mutating Webhook
│       └── v1alpha1/                     # Pool / Dataset Validating Webhook
├── charts/datadock/
│   ├── Chart.yaml
│   ├── values.yaml
│   └── templates/
│       ├── crds/                         # 由 hack/sync-chart.sh 从 config/crd/bases 生成，crds.install / crds.keep 控制
│       ├── clusterrole-manager.yaml      # 由 hack/sync-chart.sh 从 config/rbac/role.yaml 生成
│       ├── deployment.yaml
│       ├── pdb.yaml
│       ├── rbac.yaml                     # 绑定、cert-controller 权限、dataset-viewer / admin
│       ├── webhook.yaml                  # Service、证书 Secret（或 cert-manager）、两份 WebhookConfiguration
│       └── admissionpolicy.yaml          # ValidatingAdmissionPolicy（保护托管的 PV/PVC）
├── config/
│   ├── crd/bases/                        # make manifests 生成
│   ├── rbac/role.yaml                    # make manifests 生成
│   ├── webhook/manifests.yaml            # make manifests 生成（仅供参考，Chart 中的 Webhook 配置手写）
│   └── samples/
├── hack/
│   ├── sync-chart.sh
│   └── e2e/run.sh                        # 在真实集群上运行的 e2e
├── docs/design.md
├── Dockerfile                            # 同时打包 /manager 与 /datadock-publish
├── Makefile
├── go.mod                                # replace github.com/scclabs/datadock/api => ./api
└── README.md
```

**多模块注意事项**：

- `controller-gen crd/object` 在 `api/` 目录内执行；`rbac/webhook` 在根模块执行。`make manifests` 会同时运行 `hack/sync-chart.sh`，把 CRD 和 RBAC 同步进 Chart。
- api 子模块单独打 `api/vX.Y.Z` 标签。
- Kubebuilder 脚手架默认不支持多模块布局，Makefile 已手工调整；新增 API 仍使用 `kubebuilder create api`，之后把类型移入 `api/` 子模块。

---

## 5. API 定义

### 5.1 `ClusterDatasetPool`

- 作用域：`Cluster`；简称：`cdspool`
- 名称约束：DNS label，**不超过 49 字符**（`datadock-pool-` 前缀占 14 字符，加上池名后作为 Pod Volume 名不能超过 63 字符）

```go
// +kubebuilder:resource:scope=Cluster,shortName=cdspool
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Purpose",type=string,JSONPath=`.spec.purpose`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedNamespaces`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 49",message="pool name must be a DNS label of at most 49 characters"
type ClusterDatasetPool struct { ... }

type PoolPurpose string

const (
	PoolPurposePublic        PoolPurpose = "Public"
	PoolPurposeTenantManaged PoolPurpose = "TenantManaged" // 二期预留，首期 Webhook 拒绝
)

type ClusterDatasetPoolSpec struct {
	// Purpose 池的用途，不可变
	// +kubebuilder:default=Public
	// +kubebuilder:validation:Enum=Public;TenantManaged
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="purpose is immutable"
	Purpose PoolPurpose `json:"purpose,omitempty"`

	DisplayName string `json:"displayName,omitempty"`

	// NamespaceSelector 必填，决定向哪些 Namespace 投影。
	// 空选择器 {} 表示所有 Namespace，但系统排除列表（控制器启动参数）始终生效。
	// +required
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector"`

	// Capacity 名义容量，只写入 PV/PVC，不会触发底层分配；不可变
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="capacity is immutable"
	Capacity resource.Quantity `json:"capacity"`

	// StorageClassName 用于隔离默认 StorageClass 的动态 Provisioner，无需真实创建同名 StorageClass；不可变
	// +kubebuilder:default=datadock-static
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable"
	StorageClassName *string `json:"storageClassName,omitempty"`

	// MountOptions 附加挂载参数，可修改（只对之后新建的挂载生效）。
	// 控制器始终会追加 "ro"；驱动不支持 ro 选项时可将 DisableROMountOption 设为 true。
	MountOptions         []string `json:"mountOptions,omitempty"`
	DisableROMountOption bool     `json:"disableROMountOption,omitempty"`

	// Source 后端定义，不可变（PV 的数据源字段不可修改；如需变更请新建 Pool 并迁移）
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source is immutable"
	Source PoolVolumeSource `json:"source"`
}

// +kubebuilder:validation:XValidation:rule="has(self.csi) != has(self.nfs)",message="exactly one of csi or nfs must be set"
type PoolVolumeSource struct {
	CSI *CSIPoolSource `json:"csi,omitempty"`
	NFS *NFSPoolSource `json:"nfs,omitempty"`
}

type CSIPoolSource struct {
	Driver string `json:"driver"`

	// VolumeHandleTemplate 渲染后作为 PV 的 volumeHandle，支持占位符 {pool}、{namespace}。
	// 必须包含 {namespace}，以保证各 Namespace 的 volumeHandle 唯一
	// （同一节点上多个 PV 共用一个 volumeHandle 时，kubelet 的全局挂载点会冲突）。
	// 如果驱动的 volumeHandle 有固定语义、无法包含 {namespace}（如 GPFS、FSx Lustre），
	// 首期不支持该驱动直接作为后端，请改用它的 NFS 导出。见第 9 节。
	// +kubebuilder:default="datadock-{pool}-{namespace}"
	// +kubebuilder:validation:XValidation:rule="self.contains('{namespace}')",message="volumeHandleTemplate must contain {namespace}"
	VolumeHandleTemplate string `json:"volumeHandleTemplate,omitempty"`

	FSType           string            `json:"fsType,omitempty"`
	VolumeAttributes map[string]string `json:"volumeAttributes,omitempty"`

	// Secret 统一放在运维 Namespace 中，由 kubelet 读取，租户无需也不应有读权限。必须是只读凭证。
	NodePublishSecretRef *corev1.SecretReference `json:"nodePublishSecretRef,omitempty"`
	NodeStageSecretRef   *corev1.SecretReference `json:"nodeStageSecretRef,omitempty"`
}

type NFSPoolSource struct {
	Server string `json:"server"`
	// Path 指向 published/ 目录
	Path string `json:"path"`
}

type ClusterDatasetPoolStatus struct {
	ObservedGeneration  int64 `json:"observedGeneration,omitempty"`
	ProjectedNamespaces int32 `json:"projectedNamespaces"`
	// FailedNamespaces 投影失败的 Namespace（最多列出 20 个），详细原因见 Event
	FailedNamespaces []string `json:"failedNamespaces,omitempty"`
	// Conditions: Ready, Degraded, DeletionBlocked
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
```

### 5.2 `ClusterDataset`

- 作用域：`Cluster`；简称：`cds`
- 名称约束：DNS label，不超过 63 字符（不允许 `.`，保证环境变量名的映射一一对应）

```go
// +kubebuilder:resource:scope=Cluster,shortName=cds
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Default-Version",type=string,JSONPath=`.spec.defaultVersion`
// +kubebuilder:printcolumn:name="Ready-Versions",type=integer,JSONPath=`.status.readyVersions`
// +kubebuilder:printcolumn:name="Category",type=string,JSONPath=`.spec.category`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="dataset name must be a DNS label"
// +kubebuilder:validation:XValidation:rule="!has(self.spec.defaultVersion) || self.spec.versions.exists(v, v.version == self.spec.defaultVersion && v.state != 'Preparing')",message="defaultVersion must reference a non-Preparing version"
type ClusterDataset struct { ... }

type ClusterDatasetSpec struct {
	DisplayName string   `json:"displayName"`
	Description string   `json:"description,omitempty"`
	Category    string   `json:"category,omitempty"`
	Tags        []string `json:"tags,omitempty"`

	// PoolRef 所属的 ClusterDatasetPool，不可变
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolRef is immutable"
	PoolRef string `json:"poolRef"`

	// DefaultVersion 未指定 version 时使用的版本；发布工具会同步维护 current 软链
	DefaultVersion string `json:"defaultVersion,omitempty"`

	// Versions 以 version 为键的 map 列表：API Server 自动保证版本号唯一，且转换规则能按键对应新旧条目
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MinItems=1
	Versions []DatasetVersion `json:"versions"`
}

type DatasetVersionState string

const (
	VersionStatePreparing  DatasetVersionState = "Preparing"  // 已登记，尚未发布到 published/，禁止挂载
	VersionStateReady      DatasetVersionState = "Ready"      // 已发布，允许挂载
	VersionStateDeprecated DatasetVersionState = "Deprecated" // 已弃用，仍允许挂载，Webhook 会返回 Warning
)

type DatasetVersion struct {
	// Version 版本号；保留字 current 不可用。
	// 目录路径由约定推导为 <name>/<version>。
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	Version string `json:"version"`

	// +kubebuilder:default=Preparing
	// +kubebuilder:validation:Enum=Preparing;Ready;Deprecated
	State DatasetVersionState `json:"state,omitempty"`

	Size      string `json:"size,omitempty"`
	FileCount int64  `json:"fileCount,omitempty"`
}

type ClusterDatasetStatus struct {
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`
	ReadyVersions      int32 `json:"readyVersions"`
	// Conditions: PoolResolved, Ready
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}
```

> 注：版本的默认状态改为 `Preparing`。版本应由发布工具在 rename 完成后再置为 `Ready`，避免目录还不存在时 Pod 就被放行，导致卡在 `CreateContainerConfigError`。

### 5.3 Pod Annotation 契约（`api/v1alpha1/annotations.go`）

```go
const (
	// AnnotationMounts 挂载请求，JSON 数组
	AnnotationMounts = "datadock.scclabs.dev/mounts"
	// AnnotationInjected Webhook 已完成注入，用于保证幂等
	AnnotationInjected = "datadock.scclabs.dev/injected"
	// AnnotationResolved 解析后的实际挂载清单（JSON），用于审计和复现
	AnnotationResolved = "datadock.scclabs.dev/resolved"

	// 托管 PV/PVC 的标签。不使用 app.kubernetes.io/managed-by，因为租户也可能设置该标签
	LabelManaged  = "datadock.scclabs.dev/managed" // 取值 "true"
	LabelPool     = "datadock.scclabs.dev/pool"
	LabelTargetNS = "datadock.scclabs.dev/namespace"

	FinalizerPoolProtection = "datadock.scclabs.dev/pool-protection"
)

type MountKind string

const (
	MountKindClusterDataset MountKind = "ClusterDataset" // 默认值
	MountKindDataset        MountKind = "Dataset"        // 二期预留，首期 Webhook 拒绝
)

// MountRequest 中 Pool 和 Name 必须二选一
type MountRequest struct {
	// Kind 数据集类型，默认 ClusterDataset。
	// 二期引入 Dataset 后也必须显式写明，不做"先查 Namespace 内、再查集群级"的隐式查找，
	// 防止租户用同名 Dataset 冒充公共数据集。
	Kind MountKind `json:"kind,omitempty"`

	// Name 数据集名称
	Name string `json:"name,omitempty"`
	// Version 为空时使用 defaultVersion；两者都为空时拒绝
	Version string `json:"version,omitempty"`

	// Pool 整池挂载。取值 "*" 表示挂载当前 Namespace 可用的全部公共池，
	// 每个池挂到 <mountPath>/<pool>
	Pool string `json:"pool,omitempty"`

	// MountPath 容器内的绝对路径
	MountPath string `json:"mountPath"`

	// ContainerNames 为空时注入 spec.containers 中的全部容器。
	// initContainers（包括 native sidecar）只有被显式列出时才会注入。
	ContainerNames []string `json:"containerNames,omitempty"`
}
```

**`resolved` Annotation 示例**：

```json
[
  {"kind": "Pool", "pool": "public-main", "mountPath": "/datasets"},
  {"kind": "ClusterDataset", "name": "llama3-eval", "version": "2026Q4", "pool": "public-main", "subPath": "llama3-eval/2026Q4", "mountPath": "/eval"}
]
```

**注入的环境变量**：

| 挂载类型 | 环境变量 | 值 |
|---|---|---|
| 按数据集 | `DATASET_<NAME>_DIR`（名称中的 `-` 替换为 `_` 并转大写） | `mountPath` |
| 整池 | `DATADOCK_POOL_<POOL>_DIR` | `mountPath`（`"*"` 时为 `<mountPath>/<pool>`） |
| 使用了 `"*"` | 额外注入 `DATADOCK_DATASETS_DIR` | `mountPath` |

如果容器中已经显式定义了同名环境变量，保留用户的定义，不覆盖。

---

## 6. 控制器实现细则

### 6.1 命名规则（`internal/naming`）

| 对象 | 名称 | 约束 |
|---|---|---|
| Shadow PVC | `datadock-pool-{pool}` | 由池名的 49 字符上限保证不超长 |
| Pod Volume | `datadock-pool-{pool}` | DNS label，不超过 63 字符 |
| Shadow PV | `pv-datadock-{pool}-{namespace}` | DNS subdomain，不超过 253 字符；正常情况下不会超长，仍保留"超长时截断并加 8 位 SHA256 哈希"的兜底 |
| volumeHandle | 按 `volumeHandleTemplate` 渲染 | 渲染结果在各 Namespace 之间唯一 |

### 6.2 Shadow PV / PVC 规格（`internal/projector`）

`internal/projector` 是纯函数，输入为**（后端源、目标 Namespace、只读标志、名称、标签）**，输出 PV 和 PVC。首期只由 Pool 调用；二期按数据集投影时复用同一个函数。

**PV**：

| 字段 | 取值 |
|---|---|
| `persistentVolumeReclaimPolicy` | `Retain` |
| `accessModes` | `[ReadOnlyMany]` |
| `storageClassName` | `pool.spec.storageClassName`（默认 `datadock-static`） |
| `mountOptions` | `pool.spec.mountOptions` 去重后追加 `ro`（`disableROMountOption` 为 true 时不追加） |
| `claimRef` | `{namespace: <ns>, name: datadock-pool-<pool>}`，**不填 uid** |
| `csi` | `readOnly: true`，`volumeHandle` 按模板渲染，原样复制 `volumeAttributes`、`fsType` 和两个 SecretRef |
| `nfs` | `readOnly: true`，复制 `server` 和 `path` |
| 标签 | `managed=true`、`pool`、`namespace` |
| ownerReferences | 指向 Pool（作为兜底，主要回收依赖 Finalizer） |

**PVC**：

| 字段 | 取值 |
|---|---|
| `accessModes` | `[ReadOnlyMany]` |
| `storageClassName` | 以 `*string` **显式设置**。如果为 nil，DefaultStorageClass 准入控制器会改写成集群默认类 |
| `volumeName` | 对应 PV 的名称 |
| `resources.requests.storage` | `pool.spec.capacity` |
| 标签 | 与 PV 相同 |
| ownerReferences | 指向 Pool |

### 6.3 协调逻辑（`clusterdatasetpool_controller.go`）

**Watch 范围**：

- `ClusterDatasetPool`。
- `Namespace`：通过 `EnqueueRequestsFromMapFunc` 映射到所有 Pool。
- 带 `datadock.scclabs.dev/managed=true` 标签的 PV 和 PVC：按 `datadock.scclabs.dev/pool` 标签映射回 Pool。

**每次协调**：

1. **计算期望集合**：先列出匹配 `namespaceSelector` 的 Namespace，再去掉系统排除列表和 `DeletionTimestamp != nil` 的 Namespace。
2. **期望集合中的每个 Namespace**：
   - 创建或修正 PV 和 PVC。PV 上可修改的字段（`mountOptions`、标签）发生漂移时自动修正；不可变字段不一致时报告 Degraded，不强行重建。
   - **同名 PVC 已存在但没有托管标签时**：不接管、不覆盖，记录 Event，并把该 Namespace 放进 `FailedNamespaces`。
   - **`Released` 状态自愈**：PV 处于 `Released`，且 `claimRef.uid` 与当前 PVC 的 UID 不一致（或 PVC 不存在且需要重建）时，**只清空** `claimRef.uid` 和 `claimRef.resourceVersion`，保留 namespace/name，以避免被其他 PVC 抢绑。
3. **不在期望集合中、但存在托管 PV/PVC 的 Namespace**：
   - 删除 PVC。正在被 Pod 使用的 PVC 由 K8s 自带的 `kubernetes.io/pvc-protection` 保护，控制器**不需要**自己检查 Pod。
   - PVC 消失后，删除处于 `Released` 或 `Available` 状态的 PV。
   - Namespace 删除后残留的 `Released` PV 也走这条路径回收。
4. **Pool 删除**（Finalizer 为 `pool-protection`）：
   - 如果仍有 `ClusterDataset` 引用该 Pool，设置 Condition `DeletionBlocked=True` 并等待。不使用 Validating Webhook 拦截删除，因为那种方式在 Webhook 不可用时容易出问题。
   - 否则按"先删全部 PVC，再删全部 PV"的顺序清理，最后移除 Finalizer。
5. **更新 status**：`projectedNamespaces`、`failedNamespaces`、`conditions`、`observedGeneration`。

### 6.4 `clusterdataset_controller.go`

- 校验 `poolRef` 指向的 Pool 存在且 `purpose=Public`，设置 Condition `PoolResolved`。
- 统计 `readyVersions`（`Ready` 与 `Deprecated` 的版本数），设置 `Ready` Condition。
- 控制器不访问存储，因此不校验目录是否真实存在。目录存在由发布工具保证。

### 6.5 运行时配置

- **高可用**：2 副本，开启 leader election。Webhook 服务由所有副本同时提供。配置 PDB（`minAvailable: 1`），并可配置 `priorityClassName`。
- **缓存范围**：通过 `cache.Options.ByObject`，PV 和 PVC 只缓存带 `managed=true` 标签的对象，RBAC 也相应收窄。Namespace 全量缓存。
- **启动参数**：`--excluded-namespaces`（由 Helm 中的 `systemExcludedNamespaces` 传入，默认包含 datadock 自身所在的 Namespace）。

---

## 7. Webhook 实现细则

### 7.1 Pod MutatingWebhookConfiguration

```yaml
webhooks:
  - name: pod-mutator.datadock.scclabs.dev
    rules:
      - operations: ["CREATE"]
        apiGroups: [""]
        apiVersions: ["v1"]
        resources: ["pods"]
    matchConditions:
      - name: has-mounts-annotation
        expression: >-
          has(object.metadata.annotations) &&
          'datadock.scclabs.dev/mounts' in object.metadata.annotations
    namespaceSelector:
      matchExpressions:
        - key: kubernetes.io/metadata.name
          operator: NotIn
          values: [kube-system, kube-public, kube-node-lease, datadock-system]   # systemExcludedNamespaces + Release Namespace
    failurePolicy: Fail          # 只影响带 Annotation 的 Pod
    sideEffects: None
    timeoutSeconds: 5
    reinvocationPolicy: Never
    admissionReviewVersions: ["v1"]
```

### 7.2 Pod 注入流程（`internal/webhook/v1/pod_webhook.go`）

1. 如果 Pod 已带有 `injected: "true"`，直接放行。
2. **一律使用 `req.Namespace`**：通过 `generateName` 创建的 Pod，在准入阶段 `pod.Namespace` 可能为空。
3. **解析并逐项校验**：
   - `pool` 与 `name` 必须二选一。首期中 `kind=Dataset`，或 `pool` 指向 `TenantManaged` 类型的池，一律拒绝。
   - **按数据集挂载**：数据集必须存在；版本解析为 `version`，没有则取 `defaultVersion`，两者都没有则拒绝；版本状态必须是 `Ready` 或 `Deprecated`（`Deprecated` 时返回 admission Warning）。
   - **整池挂载**：Pool 必须存在且为 `Public`。`"*"` 展开为所有匹配当前 Namespace 的公共池。
   - **Namespace 必须匹配所需 Pool 的选择器**，否则拒绝，错误信息写明原因。
   - **Shadow PVC 尚未创建时直接放行**：这类 Pod 会停在 `Pending`，调度器会自动重试，PVC 出现后即可调度。**不在准入阶段创建资源。**
4. **校验 `mountPath`**：
   - 必须以 `/` 开头，且 `path.Clean(p) == p`；
   - 不能是以下系统目录：`/`、`/bin`、`/sbin`、`/usr`、`/etc`、`/lib`、`/lib64`、`/proc`、`/sys`、`/dev`、`/run`、`/var/run`；
   - 同一 Pod 内各挂载请求之间，以及与目标容器已有的 `volumeMounts` 之间，不允许**路径相同或互相嵌套**。
5. **冲突检测**：
   - Pod 中已经有名为 `datadock-pool-<pool>` 的 Volume，但内容与要注入的不同时，**拒绝**（不能跳过，否则会挂错数据）。
   - 同一个数据集被请求挂载多次，或环境变量名重复时，拒绝。
   - `containerNames` 中写了不存在的容器名时，拒绝。
6. **注入**：
   - 每个 Pool 只注入 1 个 Volume：`persistentVolumeClaim{claimName: datadock-pool-<pool>, readOnly: true}`。
   - 按数据集挂载：`volumeMount{name, mountPath, subPath: <name>/<version>, readOnly: true}`。
   - 整池挂载：`volumeMount{name, mountPath, readOnly: true}`，不带 `subPath`。
   - 注入第 5.3 节中的环境变量。
   - 写入 `injected` 和 `resolved` 两个 Annotation。

### 7.3 CRD Validating Webhook（只处理 CEL 难以表达的校验）

- **Pool**：首期拒绝 `purpose=TenantManaged`；检查 `volumeHandleTemplate` 只使用了支持的占位符。
- **Dataset**：`poolRef` 指向的 Pool 必须存在且为 `Public`。版本处于 `Ready` 状态时，不允许被删除；如需下线，先改为 `Deprecated`。

### 7.4 为什么不在 Webhook 中创建资源

在准入阶段创建 PVC 会带来副作用，需要处理 `dryRun`，会拉长准入延迟，多副本之间还会竞争。如果 PVC 尚未就绪，Pod 停在 `Pending` 后会自动恢复。因此这里应交给 PVC 控制器完成投影，最终达到一致即可。

---

## 8. 安全模型

| 层次 | 措施 | 是否必需 |
|---|---|---|
| 后端 | NFS export 设为 `ro`，或使用只读凭证（JuiceFS/Ceph/GPFS） | **必需** |
| 目录布局 | PV 根目录只指向 `published/` | **必需** |
| Pod 安全 | 租户 Namespace 启用 PSA `baseline` 或 `restricted` 级别（禁止特权容器重新挂载） | **必需** |
| PV/PVC | `Retain`、`ReadOnlyMany`、CSI/NFS `readOnly: true`、挂载选项 `ro` | 默认开启 |
| Pod | Volume 和 VolumeMount 均设置 `readOnly: true` | 默认开启 |
| 托管对象保护 | ValidatingAdmissionPolicy（见下文） | 默认开启 |

**ValidatingAdmissionPolicy：保护托管的 PV/PVC**（随 Chart 部署）：

- **规则 1**：对带 `datadock.scclabs.dev/managed=true` 标签的 PVC 和 PV，UPDATE 和 DELETE 请求只允许以下身份发起：
  - datadock 控制器的 ServiceAccount；
  - `system:serviceaccount:kube-system:*`（包括 namespace-controller、generic-garbage-collector、persistent-volume-binder、pvc-protection-controller 等）；
  - `system:kube-controller-manager`；
  - `admissionPolicy.exemptGroups` 中的组（默认 `system:masters`），供管理员修复。
- **规则 2**：CREATE 名称以 `datadock-pool-` 开头的 PVC，只允许 datadock 控制器的 ServiceAccount 发起。防止租户抢先创建同名 PVC。

**租户直接挂载 Shadow PVC 的情况**：由于 PV 只指向 `published/`，直接挂载能看到的内容与整池挂载完全相同，并不会越权。因此首期**不需要**再拦截这种挂载。

**RBAC**：

- `datadock-manager`：控制器使用。可读写 Pool、Dataset 及其 status；可增删改查带托管标签的 PV 和 PVC；可读 Namespace；可创建 Event。
- `datadock-dataset-viewer`：可 `get/list/watch` Pool 和 Dataset。由于是集群级资源，**必须通过 ClusterRoleBinding 授权**（在命名空间里用 RoleBinding 绑定 `view` 拿不到）。Helm 中提供 `rbac.datasetViewer.bindAuthenticated` 开关，开启后绑定到 `system:authenticated`。
- `datadock-admin`：供平台管理员和 Console 后端管理 Pool 与 Dataset。

---

## 9. 存储驱动兼容性矩阵

> 带"待实测"标记的条目，需要在 e2e 环境中验证后再更新本表。

| 后端 | 首期接入方式 | volumeHandle | 注意事项 |
|---|---|---|---|
| 标准 NFS / VAST NFS / GPFS CES NFS | `source.nfs`（in-tree NFS PV） | 不适用 | 节点需要安装 NFS 客户端；内核会复用同一 export 的挂载，没有额外开销 |
| csi-driver-nfs | `source.csi` | 可以自由填写，模板可用 | 通过 `volumeAttributes` 传入 server/share |
| CephFS CSI（静态卷） | `source.csi` | 可以自由填写，模板可用 | 需要 `volumeAttributes.staticVolume: "true"` 和 `rootPath`；使用 ceph-fuse 时每个 PV 一个进程 |
| JuiceFS CSI（静态卷） | `source.csi` | 可以自由填写，模板可用 | **按 Namespace 区分 volumeHandle 后，每个节点上每个 Namespace 会各有一个 mount pod 和一份缓存**，租户多时需要评估节点内存和缓存盘；待实测 mount pod 共享相关配置 |
| IBM Spectrum Scale (GPFS) CSI | 首期不支持，改用 CES NFS | 有固定语义（`0;2;<clusterId>;<fsUid>;;;<path>`） | 二期评估 |
| AWS FSx for Lustre CSI | 首期不支持 | 固定为文件系统 ID | 二期评估 |
| 其他 Lustre / VAST CSI | 待实测 | 待实测 | — |

---

## 10. 与平台其他组件的协作

| 组件 | 集成方式 | 代码侵入度 |
|---|---|---|
| `workspace`（租户管理） | 保留现有 Namespace 标签（如 `workspace.scclabs.dev/enabled: "true"`），Pool 的 `namespaceSelector` 与之对齐；同时负责为租户 Namespace 设置 PSA 标签 | 零修改 |
| `devbox` | CRD 中增加 `datasets` 字段，默认生成整池挂载 `{"pool": "*", "mountPath": "/datasets"}`，序列化后写入 Pod Annotation | 约 20 行，无跨仓 Go 依赖 |
| `trainjob` / `infersvc` | CRD 中增加 `datasets []{name, version, mountPath}` 字段，序列化后写入 Annotation；建议在 Workload 层强制要求填写 `version` | 约 20 行，无跨仓 Go 依赖 |
| Console（`kubeport`） | 通过 K8s API（或经 `kubegate` 代理）读取 `ClusterDataset` 渲染数据集列表；管理员通过 `datadock-admin` 权限维护 | 标准 CRUD |

---

## 11. Helm Chart

```yaml
replicaCount: 2

image:
  repository: ghcr.io/scclabs/datadock
  pullPolicy: IfNotPresent
  tag: ""                         # 默认使用 Chart 的 appVersion

crds:
  install: true
  keep: true                      # 设置 helm.sh/resource-policy: keep，卸载 Chart 时不删除 CRD

webhook:
  port: 9443
  timeoutSeconds: 5
  certManager:
    enabled: false                # false 时使用内置 cert-controller 自签证书并注入 caBundle

systemExcludedNamespaces:         # Release 所在 Namespace 会自动追加
  - kube-system
  - kube-public
  - kube-node-lease

admissionPolicy:
  enabled: true                   # 部署第 8 节中的 ValidatingAdmissionPolicy
  exemptGroups:                   # 允许修复托管 PV/PVC 的管理员组
    - system:masters

rbac:
  datasetViewer:
    bindAuthenticated: false

metrics:
  enabled: false                  # 在 :8443 以 HTTPS + authn/authz 暴露 controller-runtime 指标
  port: 8443

priorityClassName: ""
pdb:
  enabled: true
  minAvailable: 1

resources:
  requests: { cpu: 100m, memory: 128Mi }
  limits:   { cpu: 500m, memory: 256Mi }
```

**证书方案**：默认使用 `open-policy-agent/cert-controller`，自动签发、轮换证书写入 `<release>-webhook-cert` Secret（以卷方式挂载），并向 `<release>-mutating`、`<release>-validating` 注入 `caBundle`；证书就绪前 Webhook 服务不启动、readyz 不通过。也可切换为 cert-manager（自签 Issuer + cainjector）。不使用 Helm `lookup` 生成自签证书。

**不在 Chart 中创建 Pool**：初版设想的 `defaultPools` 已移除。CRD 与 CR 同一次安装时，Helm 无法映射尚未注册的 Kind，且 Pool 的 Validating Webhook 在控制器就绪前不可用；Pool 应在安装后通过 `kubectl apply` 或 GitOps 管理。

**发布**：GitHub Release（tag `vX.Y.Z` 或 `vX.Y.Z-rc.N`）发布时，`release.yml` 构建 `linux/amd64,linux/arm64` 镜像推送到 `ghcr.io/scclabs/datadock`，并把 Chart 以同一版本推送到 `oci://ghcr.io/scclabs/charts/datadock`、附加到 Release。PR 与 main 上的 CI 只跑测试、lint 与 `helm lint`，不构建镜像。

---

## 12. 可观测性

- **Prometheus 指标**（首期只暴露 controller-runtime 内置指标；以下自定义指标列入后续迭代）：
  - `datadock_pool_projected_namespaces{pool}`
  - `datadock_pool_projection_errors_total{pool,reason}`
  - `datadock_webhook_requests_total{result}`
  - `datadock_webhook_denied_total{reason}`
  - `datadock_webhook_duration_seconds`
- **Event**：Pool 上记录投影失败和删除阻塞；Webhook 拒绝时在错误信息中写明数据集名、版本和原因。
- **Status Conditions**：Pool 有 `Ready`、`Degraded`、`DeletionBlocked`；Dataset 有 `PoolResolved`、`Ready`。

---

## 13. 测试策略

| 层次 | 范围 | 说明 |
|---|---|---|
| 单元测试 | `projector`（CSI/NFS 生成的 PV/PVC 规格、模板渲染）、`naming`（长度和哈希）、`mountPath` 与冲突校验、版本解析、环境变量名 | 表驱动测试 |
| envtest | CRD 的 CEL 规则（不可变字段、名称约束、版本唯一）、控制器生成的 PV/PVC **对象结构**、Webhook 的注入和拒绝逻辑、`Released` 自愈（手动构造 PV 状态） | envtest **没有** kube-controller-manager：PV 不会绑定，GC 不执行，Namespace 删除一直停在 Terminating。这些行为不在这一层断言 |
| e2e | `hack/e2e/run.sh`：在已安装 datadock 的真实集群（bz1-dev1）上，用 csi-driver-nfs 的 StorageClass 申请一块临时目录，由 `datadock-publish` 发布数据，再投影到带测试标签的 Namespace，跑真实的绑定、挂载、读取、写入失败、拒绝、VAP 拦截、`Released` 自愈、标签移除回收、Namespace 删除回收、Pool 删除阻塞 | 所有资源带 `$E2E_PREFIX` 前缀并在退出时清理；Pool 只选择测试标签，不影响集群其他租户 |

**e2e 必须覆盖的场景**：

1. 同一 Pool 下挂载两个数据集：断言只注入 1 个 Volume，有 2 个带不同 `subPath` 的只读 VolumeMount 和 2 个环境变量，并且容器内可以读到数据。
2. 整池挂载：能看到 `fineweb-edu/v1` 和 `current`；看不到 `staging/` 中的内容；在容器内执行 `touch` 失败。
3. 挂载 `Preparing` 状态的版本、不存在的数据集，或在未匹配的 Namespace 中挂载：Pod 被拒绝，错误信息清晰。
4. 租户删除 Shadow PVC：被 ValidatingAdmissionPolicy 拒绝。用管理员身份删除后，控制器重建 PVC，并通过 `Released` 自愈重新绑定。
5. 移除 Namespace 的匹配标签：Pod 运行期间 PVC 处于 Terminating，Pod 删除后 PVC 和 PV 被清理。
6. 删除 Namespace：残留的 `Released` PV 被回收。
7. Pool 仍被 Dataset 引用时删除：报告 `DeletionBlocked`，Shadow PVC 保留；删除 Dataset 后 Pool、PVC、PV 一并回收。

---

## 14. 执行清单

### Step 1：脚手架
- [x] 设置 remote `git@github.com:scclabs/datadock.git`。
- [x] 创建 `api/go.mod`（只依赖 `k8s.io/api`、`k8s.io/apimachinery`）和根目录 `go.mod`（依赖 controller-runtime，并 `replace` 到 `./api`）。Go 和依赖版本都取初始化时的最新稳定版。
- [x] Makefile 提供以下目标：`generate`、`manifests`（生成 CRD、RBAC 并同步到 Chart）、`test`、`test-e2e`、`build`、`docker-build`、`lint`、`helm-lint`、`helm-deploy`。

### Step 2：API
- [x] 按第 5 节实现类型定义、CEL 规则和 PrinterColumns，并运行 `make generate manifests`。
- [x] 为 CEL 规则编写 envtest 测试，覆盖不可变字段、名称长度、`current` 保留字和 `defaultVersion` 合法性。

### Step 3：投影器与控制器
- [x] `internal/naming` 和 `internal/projector`（纯函数，带单元测试）。
- [x] Pool 控制器：Watch 设置、期望集合计算、漂移修正、`Released` 自愈、回收、Finalizer、status 更新。
- [x] Dataset 控制器。
- [x] `cmd/main.go`：leader election、缓存范围、`--excluded-namespaces` 参数、证书（cert-controller 或 cert-manager）。

### Step 4：Webhook 与准入策略
- [x] Pod Mutating Webhook（按第 7.1 和 7.2 节）。
- [x] Pool 与 Dataset 的 Validating Webhook（按第 7.3 节）。
- [x] ValidatingAdmissionPolicy（按第 8 节）。

### Step 5：发布工具
- [x] `cmd/datadock-publish`：
  - `publish <name> <version>`：从 staging rename 到 published，并把版本状态更新为 `Ready`；
  - `set-default`：更新 `current` 软链和 `defaultVersion`；
  - `deprecate`。

### Step 6：测试
- [x] 单元测试与 envtest（按第 13 节）。
- [x] 真实集群 e2e 测试 `hack/e2e/run.sh`（按第 13 节中的 7 个场景）。

### Step 7：Chart、CI 与文档
- [x] 完善 Helm Chart，通过 `helm lint` 和 `helm template` 校验。
- [x] 多阶段构建 Dockerfile，基础镜像用 `gcr.io/distroless/static:nonroot`。
- [x] `.github/workflows/ci.yml`：lint、单元测试、envtest、生成文件一致性、`helm lint`；`.github/workflows/release.yml`：仅在 GitHub Release 发布时构建并推送镜像与 Chart。
- [x] 编写 README 和 `config/samples/`（NFS Pool、JuiceFS Pool、ClusterDataset、两种挂载方式的 Pod 示例）。

---

## 15. 验收样例

```yaml
# 1. 公共数据集存储池（NFS，指向 published/ 目录）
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
# 1b. JuiceFS CSI 示例
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDatasetPool
metadata:
  name: public-jfs
spec:
  capacity: 200Ti
  namespaceSelector:
    matchLabels:
      workspace.scclabs.dev/enabled: "true"
  source:
    csi:
      driver: csi.juicefs.com
      volumeHandleTemplate: "datadock-{pool}-{namespace}"
      volumeAttributes:
        subdir: /public/published
      nodePublishSecretRef:
        name: juicefs-public-readonly
        namespace: datadock-system
---
# 2. 注册数据集（版本状态由 datadock-publish 在 rename 后置为 Ready）
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDataset
metadata:
  name: fineweb-edu
spec:
  displayName: "FineWeb-Edu 高质量预训练数据集"
  category: LLM-Pretrain
  poolRef: public-main
  defaultVersion: v1
  versions:
    - version: v1
      state: Ready
      size: 1.2TiB
---
# 3a. 按数据集挂载（训练任务推荐用法）
apiVersion: v1
kind: Pod
metadata:
  name: verify-train-worker
  namespace: ws-demo
  annotations:
    datadock.scclabs.dev/mounts: |
      [{"name": "fineweb-edu", "version": "v1", "mountPath": "/dataset/fineweb"}]
spec:
  containers:
    - name: trainer
      image: busybox:1.36
      command: ["sh", "-c", "echo $DATASET_FINEWEB_EDU_DIR && ls -la /dataset/fineweb && sleep 3600"]
---
# 3b. 整池挂载（devbox 推荐用法）
apiVersion: v1
kind: Pod
metadata:
  name: verify-devbox
  namespace: ws-demo
  annotations:
    datadock.scclabs.dev/mounts: |
      [{"pool": "public-main", "mountPath": "/datasets"}]
spec:
  containers:
    - name: dev
      image: busybox:1.36
      command: ["sh", "-c", "ls /datasets && ls /datasets/fineweb-edu/current && (touch /datasets/x || echo read-only-ok) && sleep 3600"]
```

---

## 16. 二期规划：用户自管数据集

### 16.1 核心原则

- **PV 根目录就是可见性边界**。公共数据按池投影；私有或共享数据必须**按数据集版本投影**（PV 根目录直接指向 `tenants/<ns>/<dataset>/<version>`），否则拿到 PVC 的人能看到同一目录下的其他数据集。
- **租户永远不能指定后端路径、server、volumeHandle 或 Secret**。在平台托管模式下，路径由控制器推导。否则租户只需填写一个路径，就能读到其他租户的数据。
- **挂载契约中显式写明 `kind`**，不做"先查 Namespace 内、再查集群级"的隐式查找，防止同名数据集冒充公共数据集。

### 16.2 API 草案

```yaml
apiVersion: datadock.scclabs.dev/v1alpha1
kind: Dataset                       # 命名空间级资源，由租户自己管理
metadata:
  name: my-sft
  namespace: ws-alpha
spec:
  storage:                          # 二选一
    managed:                        # 平台托管：路径固定为 tenants/<ns>/<name>/<version>
      poolRef: tenant-main          # 一个 purpose: TenantManaged 的 ClusterDatasetPool
    # pvcRef:                       # 自带存储：只能引用本 Namespace 内的 PVC
    #   name: team-data
    #   subPath: sft
  versions:
    - version: v1
      state: Sealed                 # Uploading -> Sealed（封版后不可变） -> Deprecated
---
apiVersion: datadock.scclabs.dev/v1alpha1
kind: DatasetGrant                  # 由数据所有方授权共享，参考 Gateway API 的 ReferenceGrant
metadata:
  name: share-to-ws-beta
  namespace: ws-alpha
spec:
  datasets: ["my-sft"]
  to:
    - namespace: ws-beta
```

**挂载方式**：

```json
{"kind": "Dataset", "name": "my-sft", "version": "v1", "mountPath": "/data/sft"}
{"kind": "Dataset", "namespace": "ws-alpha", "name": "my-sft", "version": "v1", "mountPath": "/data/sft"}
```

第二种写法用于跨 Namespace 挂载，要求所有方已有对应的 `DatasetGrant`。

### 16.3 生命周期

1. **上传（`Uploading`）**：控制器在所有方 Namespace 中投影一个**可写**的 PVC，指向 `tenants/<ns>/staging/<name>/<version>`。租户可以通过 devbox 写入，或者创建 `DatasetImport` CR 从 S3 或 HuggingFace 拉取。
2. **封版（`Sealed`）**：控制器回收可写 PVC，由发布 Job 把目录 rename 到 `tenants/<ns>/published/<name>/<version>`。此后只能只读挂载，内容不可变。
3. **消费**：
   - 在所有方 Namespace 中挂载时，可以复用该租户托管池的 PVC，因为所有方本来就能看到自己全部的数据。
   - 被授权的 Namespace 挂载时，控制器在该 Namespace 中**按数据集版本**投影一个只读 PV/PVC。
4. **撤销授权**：已经运行的 Pod 不受影响（有 pvc-protection 保护）；新 Pod 被拒绝；Pod 全部退出后回收 PV/PVC。
5. **转为公共数据集**：通过 `DatasetPromotion` 发起申请，管理员审批后，把数据拷贝到公共池的 `staging/`，走公共发布流程，再生成 `ClusterDataset`。

### 16.4 配额与权限

- **对象数量**：用 ResourceQuota 限制，例如 `count/datasets.datadock.scclabs.dev`。
- **容量**：使用后端的目录配额（GPFS fileset quota、CephFS quota xattr、JuiceFS 目录配额、Lustre project quota），在 `TenantManaged` 类型的 Pool 中声明配额驱动。
- **RBAC**：提供聚合到 `edit` 的 ClusterRole，租户可以在自己的 Namespace 中管理 `Dataset`、`DatasetGrant` 和 `DatasetImport`。

### 16.5 首期预留的扩展点（已体现在本文档中）

1. `MountRequest` 中包含 `kind` 和 `pool` 字段，首期只实现 `ClusterDataset` 和整池挂载。
2. `internal/projector` 抽象为"后端路径 → PV/PVC"，不与"按池投影"绑定。
3. `ClusterDatasetPool.spec.purpose` 字段已定义，首期只接受 `Public`。
4. `staging/` 与 `published/` 分离的目录布局，以及 `<name>/<version>` 路径约定。
