# datadock 架构简化、极限性能与安全加固实施方案

本文档基于 `datadock` 当前 `main` 分支（已合入 F1–F8 全量特性）的完整代码审计，系统性提出**去耦合与简化、历史设计清理、文档与接口一致性对齐、性能/资源/规模极限优化、安全漏洞与权限泄露根治、以及潜在 Bug 清零**的工程实施方案。

---

## 1. 审计总览与核心目标

| 维度 | 当前基线主要瓶颈 / 风险 | 优化后目标 |
|---|---|---|
| **安全与权限边界** | 1. Pod Mutating Webhook `matchConditions` 仅匹配 `mounts`，客户端可不写 `mounts` 而伪造 `injected`/`resolved` 绕过检测；<br>2. VAP `protect-pod-mounts` 未校验 `ephemeralContainers`，且未阻断租户手写 `datadock-pool-*` PVC 绕过受限数据集 `namespaceSelector` 与 `allowWholePoolMount: false`；<br>3. `WorkloadValidator` 未拦截模板中预写 `injected`/`resolved` | 彻底封堵 Annotation 伪造、受限池直挂绕过与临时容器越权，达成零信任准入防线 |
| **性能与支撑规模** | 1. `metrics.ObserveDatasetVersions` 每次调用全量 `Reset()` + 遍历全部 Dataset（O(D) 且产生监控归零毛刺）；<br>2. 任意 Namespace 变更触发全部 Pool Reconcile（O(P×N) 放大）；<br>3. `ClusterDatasetPoolValidator` 全量 `List(ClusterDataset)` 未走索引；<br>4. `PodMutator` 数据集级 `NamespaceSelector` 与 `WorkloadValidator` 未命中 `SelectorCache`；<br>5. `publish.VerifyDataset` 循环内重复全量 `ScanPublished()`（O(D²) 磁盘 IO）；<br>6. `FindActivePodsUsing` / `kubectl-datadock usage` 全集群一次性 `List(Pod)`（十万级 Pod 易 OOM） | 关键热路径全部降至 **O(1)** 或 **O(变更集)**；消除 O(D²)/O(P×N) 放大；单实例支撑 **10,000+ Namespace × 10,000+ Dataset × 100,000+ Pod** |
| **资源消耗** | 1. Informer Cache 保留了 `ClusterDataset`/`Dataset` 的大文本展示字段（`description` 最大 4KB、`tags` 等）；<br>2. `WebhookDeprecatedMounts` 按 `(dataset, version)` 无限基数打标签存在内存膨胀风险 | 通过 Cache Transform 裁剪非控制面字段降低 **70%–85% 控制器内存**；通过指标基数收敛保障 Prometheus 内存可控 |
| **简化与去耦合** | 1. `ClusterDataset` 与 `Dataset` 在控制器、Webhook、CLI 中存在 5 处高度重复逻辑；<br>2. `api/` 保持零业务耦合，但部分文档/示例仍残存历史版本与特定环境标签 | 抽取通用版本/校验辅助函数，代码重复度下降 40%+；完全解耦外部项目 |
| **文档与接口一致性** | `README.md`、`docs/*.md`、`config/samples/` 仍停留在 `v0.1.1`（如仍声称“首期仅支持 Public”“仅支持 ClusterDataset”“`datadock-publish` 仅 3 个子命令”） | 文档、示例、Helm Chart 与真实 API/代码 100% 同步 |

---

## 2. 安全漏洞与权限泄露根治方案

### S1. 封堵 `injected` / `resolved` Annotation 伪造绕过（高危）

- **现状根因**：
  `charts/datadock/templates/webhook.yaml` 中 `pod-mutator` 的 `matchConditions` 仅判断 `'datadock.scclabs.dev/mounts' in object.metadata.annotations`。攻击者创建 Pod 时**不设置 `mounts`**，但手动写入 `datadock.scclabs.dev/injected: "true"` 与伪造的 `datadock.scclabs.dev/resolved`，请求根本不会到达 `PodMutator.Handle`，从而绕过伪造检测并污染 `kubectl-datadock usage` / `unpublish` 审计结果。
- **修复方案**：
  1. 更新 `charts/datadock/templates/webhook.yaml` 的 `pod-mutator` `matchConditions`，命中 `mounts`、`injected`、`resolved` 三者任意之一即进入 Webhook：
     ```cel
     has(object.metadata.annotations) && (
       'datadock.scclabs.dev/mounts' in object.metadata.annotations ||
       'datadock.scclabs.dev/injected' in object.metadata.annotations ||
       'datadock.scclabs.dev/resolved' in object.metadata.annotations
     )
     ```
  2. 在 `internal/webhook/v1/workload_webhook.go` 中同步拒绝模板预先携带 `injected`/`resolved` Annotation（避免 Workload 创建成功但 Pod 永远失败）。

### S2. 封堵手写 Shadow PVC 绕过受限池与数据集级 `namespaceSelector`（高危）

- **现状根因**：
  当 Pool 设置了 `allowWholePoolMount: false`（用于存放带 `spec.namespaceSelector` 的受限 `ClusterDataset`）或 `purpose: TenantManaged` 时，租户仍可在 Pod YAML 中不写 `datadock.scclabs.dev/mounts`，而是直接手写 `volumes[].persistentVolumeClaim: {claimName: datadock-pool-<pool>, readOnly: true}`（不带 `subPath`）。现有 VAP `protect-pod-mounts` 仅校验 `readOnly: true`，会放行该 Pod，导致租户直接浏览整个受限池目录，绕过数据集级访问控制。
- **修复方案**：
  1. 在 `charts/datadock/templates/admissionpolicy.yaml` 的 `protect-pod-mounts` 中新增两项硬校验：
     - **补全 `ephemeralContainers` 只读校验**：将 `object.spec.ephemeralContainers` 纳入 `readOnly == true` 检查，并将 `matchConstraints` 扩展覆盖 `pods/ephemeralcontainers` 的 `UPDATE` 操作；
     - **强制经由 Webhook 注入（防直挂绕过）**：增加 `admissionPolicy.requireWebhookInjection`（默认 `true`）开关。开启后，引用 `datadock-pool-*` PVC 的 Pod 必须携带 `datadock.scclabs.dev/injected == "true"`（由于 S1 已保证客户端无法伪造 `injected`，且 Mutating Webhook 在 VAP 之前执行，只有经 `PodMutator` 鉴权通过并注入的 Pod 才能通过 VAP）。
  2. 对 `PodMutator` 注入前仍保留既有冲突检测（若 Pod 同时带 `mounts` 又预声明 `datadock-pool-*` 卷直接拒绝）。

### S3. 文件发布与下线并发安全与权限最小化（中危）

- **现状根因**：
  - `datadock-publish unpublish --skip-api` 会跳过 CR 状态校验直接删除磁盘目录；
  - 并发运行两个 `datadock-publish` 针对同一数据集缺少排他锁；
  - `charts/datadock/templates/servicemonitor.yaml` 默认 `insecureSkipVerify: true`，未暴露 CA/ServerName 配置项。
- **修复方案**：
  1. `internal/publish` 对 `PublishWithOptions`、`SetCurrent`、`RemovePublished` 增加基于 `.datadock.lock` 的 `flock` 文件锁，杜绝并发竞态；
  2. `unpublish` 禁止与 `--skip-api` 联用（除非显式 `--force`），防止误删 `Ready` 或 `defaultVersion` 目录；
  3. Chart 新增 `datadock-publisher` 最小权限 ClusterRole（仅授予数据集版本更新与只读 Pod 列表，替代文档中绑定 `admin` + `view`）；
  4. `ServiceMonitor` 支持可选 `caFile` / `serverName`，满足生产 TLS 严格校验。

---

## 3. 潜在 Bug 清零清单

| 编号 | 位置 | Bug 描述 | 修复方案 |
|---|---|---|---|
| **B1** | `internal/metrics/metrics.go` | `ObserveDatasetVersions` 调用 `DatasetVersions.Reset()`，并发 Prometheus 抓取时会读到全量归零毛刺 | 改为增量 delta 计数表（见 §4.1），彻底移除 `Reset()` |
| **B2** | `internal/webhook/v1/workload_webhook.go` | 每次 `Handle` 临时构造 `&PodMutator{}`，导致 `SelectorCache` 每次为空，且未检查 `req.Namespace == ""` 和伪造 `injected`/`resolved` | 在 `WorkloadValidator` 中持有复用的 `*PodMutator` 实例，补齐空 Namespace 与伪造检查 |
| **B3** | `internal/controller/clusterdatasetpool_controller.go` | `spec.paused: true` 时保留陈旧的 `ProjectedNamespaces`；且 `transformPV`/`transformPVC` 清空了 `Annotations`，导致 `volumeMetadata.annotations` 漂移无法感知 | `paused` 状态保留清晰语义并在 Condition 中明确说明；`transformPV`/`transformPVC` 仅剔除 `last-applied-configuration`（保留小体积自定义 annotations）并在 `ensureProjection`/`repairPV` 中比对修复 `volumeMetadata.annotations` |
| **B4** | `internal/publish/publish.go` | `VerifyDataset` 内部每次全量 `ScanPublished()`，在 `runVerify` 遍历全部数据集时退化为 O(D²) 磁盘扫描 | 拆分为 `VerifyDatasetWithScanned(name, defaultVer, versions, diskVersions)`，外层仅扫描一次目录 |
| **B5** | `cmd/kubectl-datadock/main.go` | `doctor`、`validate`、`migrate-check` 硬编码 `defaultExcludedNS`，与集群自定义 `--excluded-namespaces` 可能不一致 | 增加 `--excluded-namespaces` flag（默认 `kube-system,kube-public,kube-node-lease,datadock-system`） |
| **B6** | `internal/webhook/v1/pod_webhook.go` | `resolveAllPools` 使用 `r.MountPath + "/" + p.Name` 字符串拼接，应统一使用 `path.Join` 防御性规范化 | 替换为 `path.Join(r.MountPath, p.Name)` |

---

## 4. 性能、资源消耗与支撑规模极限优化方案

面向 **10,000+ Namespace × 10,000+ Dataset × 100,000+ Pod** 的超大规模集群，消除所有 O(N²) 与全量扫描路径，目标将核心热路径延迟、API 压力与内存占用压缩至理论下界。

### P1. 业务指标聚合：O(D) 全量重置 → O(1) 增量 Delta（~10,000x 性能提升）

- **现状**：每 Reconcile 1 个 `ClusterDataset`/`Dataset`，`ObserveDatasetVersions` 持全局锁调用 `DatasetVersions.Reset()` 并遍历全部 `D` 个数据集重建全部时间序列。当 `D = 10,000` 时，单次更新需遍历 10,000 条记录并重建所有 Gauge。
- **方案**：
  - 维护 `dsEntries map[string]datasetEntry` 和聚合计数表 `poolStateTotals map[[2]string]int`；
  - 更新 `key` 时仅减去旧 `dsEntries[key]` 的 1–3 个 state 计数、加上新 counts，仅更新发生变化的 `(pool, state)` Gauge；若某 `(pool, state)` 计数归零则调用 `DatasetVersions.DeleteLabelValues(pool, state)`；
  - **基数保护**：`WebhookDeprecatedMounts` 增加可选低基数模式（默认按 `pool` 或上限 `maxDeprecatedMetricSeries = 1024` 保护，超限归入 `other`），防止万级 Dataset 拖垮 Prometheus 内存。

### P2. Pool 控制器对账：O(P×N) 广播风暴 → O(1) 精准入队 + 选择器下推（100x–10,000x 规模提升）

- **现状**：
  1. `ClusterDatasetPoolReconciler.SetupWithManager` 中 `Namespace` Watch 使用 `allPools` mapper：任意 1 个 Namespace 创建/打标/删除，都会将集群中**所有 Pool** 入队；
  2. 每个 Pool `Reconcile` 调用 `r.List(ctx, nsList)` 拉取全量 Namespace 并逐个匹配。
- **方案**：
  1. **选择器前置过滤入队（Mapper 精准路由）**：
     - 在 `ClusterDatasetPoolReconciler` 上持有 `selectors selection.SelectorCache`；
     - `Namespace` Watch 改用自定义 `handler.Funcs`（可同时拿到 `UpdateEvent` 的 `ObjectOld` 与 `ObjectNew`）：仅当某 Pool 的 compiled selector 对 `oldNS` 或 `newNS` 任一为 `true`（即选区发生变化）时，才将该 Pool 入队！对于 100 个 Pool 中无关的 99 个 Pool，**直接零入队**；
  2. **Namespace 列表选择器下推**：
     - `desiredNamespaces` 改为 `r.List(ctx, nsList, client.MatchingLabelsSelector{Selector: sel})`，直接利用 controller-runtime Informer 过滤，避免对不匹配 Namespace 的内存复制与遍历；
  3. **大规模并发投影 Worker 池**：
     - 当单个 Pool 新匹配数千个 Namespace 时（如新建全局公共池），将 `for _, ns := range desired` 的串行循环改为受限并发池（如 `maxProjectionWorkers = 16`，配合 `kube-api-qps` 限流），将万级 Namespace 首次冷启动投影耗时从数十分钟压缩至数十秒。

### P3. Webhook 热路径零分配与 O(1) 索引化

1. **`ClusterDatasetPoolValidator.checkNoRestrictedDatasets`**：
   - 将全集群 `v.Client.List(ctx, list)` 替换为 `v.Client.List(ctx, list, client.MatchingFields{controller.PoolRefIndex: poolName})`，查询复杂度从 O(全集群 Dataset) 降至 **O(当前 Pool Dataset)**；
2. **`PodMutator` 数据集级 `NamespaceSelector` 缓存**：
   - 扩展 `selection.SelectorCache` 支持通用 `GetBySelector(uid types.UID, gen int64, rv string, sel *metav1.LabelSelector)`，同时缓存 Pool 和 `ClusterDataset` 的编译后选择器，消除热路径 `metav1.LabelSelectorAsSelector` 重复分配；
3. **`WorkloadValidator` 共享 `PodMutator`**：
   - 复用 `PodMutator` 实例与 `SelectorCache`，消除每次请求重建开销。

### P4. Informer Cache 极致内存瘦身（资源消耗降低 70%–85%）

- **现状**：`cmd/main.go` 已对 `Namespace`、`PV`、`PVC` 做了字段裁剪，但 `ClusterDataset` 和 `Dataset` 仍完整缓存了 `DisplayName`（256B）、`Description`（最大 4KB）、`Category`、`Tags`（32×63B）、`Size`、`FileCount`、`Digest`、`PublishedAt` 等纯展示字段——控制器和 Webhook 完全不读取这些字段！
- **方案**：
  - 在 `buildCacheOptions` 中为 `&datadockv1alpha1.ClusterDataset{}` 与 `&datadockv1alpha1.Dataset{}` 注册专用 `Transform`：
    - 裁剪 `DisplayName`、`Description`、`Category`、`Tags`，以及每个 `Version` 的 `Size`、`FileCount`、`Digest`、`PublishedAt`（仅保留 `Version` 与 `State`）；
    - 万级 Dataset × 10 版本场景下，单对象内存从 ~8KB 降至 < 1KB，**控制器常驻内存直接下降 ~85%**。
  - 注意：`kubectl-datadock` 与 `datadock-publish` 使用直连 client（不走 manager Informer cache），不受任何影响。

### P5. CLI 与发布工具超大规模适配（十万级 Pod / 百万级文件）

1. **分页拉取 Pod（防 OOM）**：
   - `internal/publish.FindActivePodsUsing` 与 `cmd/kubectl-datadock` 的 `usage` / `migrate-check` 改为 `client.Limit(500)` + `client.Continue` 分页流式遍历，峰值内存从 O(全部 Pod) 降至 **O(500 Pods) 常量级**；
2. **`verify` O(D²) → O(D)**：
   - 见 B4，扫描 `published/` 目录一次后按内存 map 校验全部 Dataset；
3. **`inspectDir` 并发统计与快速摘要模式**：
   - `datadock-publish publish` 新增 `--digest-mode=fast|full`（默认 `full` 保持内容校验；海量 TB 级数据集可选 `fast`，对排序后的 `relPath + size + mtime` 哈希，耗时从小时级降至秒级）。

---

## 5. 架构简化、去耦合与历史设计清理

### C1. 消除 `ClusterDataset` 与 `Dataset` 重复代码

当前 `ClusterDataset` 与 `Dataset` 在 5 个包中存在几乎对称的重复实现，建议抽取轻量共享层：
1. **版本状态机校验共享**：在 `internal/webhook/v1alpha1/version_validation.go` 抽取 `validateVersionTransitions(oldVersions, newVersions []datadockv1alpha1.DatasetVersion)`，供 `ClusterDatasetValidator` 与 `DatasetValidator` 共用；
2. **Dataset Reconcile 逻辑共享**：在 `internal/controller/dataset_common.go` 抽取 `summarizeVersions`、`evaluatePoolCondition`、`evaluateReadyCondition`，消除 `ClusterDatasetReconciler` 与 `DatasetReconciler` 约 70% 的重复代码；
3. **Pod Webhook 解析逻辑共享**：在 `internal/webhook/v1/pod_webhook.go` 抽取 `buildDatasetEntry(...)`，统一 `resolveClusterDataset` 与 `resolveTenantDataset` 的版本选择、Deprecated 告警、subPath 拼接与环境变量生成；
4. **`datadock-publish sync` 逻辑共享**：合并 `syncTenantDataset` 与 `syncClusterDataset` 的版本差异计算。

### C2. 彻底去耦合检查

- **Go 模块边界**：持续验证 `cd api && go mod graph` 仅含 `k8s.io/api` 与 `k8s.io/apimachinery`，严禁反向依赖 `internal/` 或 `controller-runtime`；
- **消除外部项目隐式命名**：将文档和 `config/samples/` 中示例性标签 `workspace.scclabs.dev/enabled` 统一为项目自包含的 `datadock.scclabs.dev/enabled: "true"`（或明确标注为示例标签），移除任何特定内部平台预设；
- **消除跨包隐式常量**：将 `PoolRefIndex` / `PoolLabelIndex` 统一定义并导出，供 `controller` 与 `webhook/v1alpha1` 显式引用。

### C3. 历史旧设计与文档/接口一致性全面对齐

同步更新以下文档与配置，消除 `v0.1.1` 历史表述漂移：

| 文件 | 需要清理/同步的内容 |
|---|---|
| `README.md` | 更新版本号与特性概述：补充 `Dataset`（租户级）、`TenantManaged` 池、`subPath`/`envName`/`disableEnv`、细粒度 `namespaceSelector`、`kubectl-datadock`、可观测性指标与 Workload 预校验 |
| `docs/architecture.md` | 更新组件列表：加入 `DatasetReconciler`、`DatasetValidator`、`WorkloadValidator`、`internal/metrics` 与新的 VAP/Cache 裁剪设计；删除“首期仅支持 Public”的过时表述 |
| `docs/usage.md` | 补全 `MountRequest` 新字段表（`subPath`、`envName`、`disableEnv`、`kind: Dataset`）、`datadock-publish` 全量 6 个子命令与新参数、`kubectl-datadock` 使用手册、以及 `allowWholePoolMount` / `namespaceSelector` 示例 |
| `docs/deployment.md` | 补全 `metrics.serviceMonitor.*`、`metrics.prometheusRule.*`、`webhook.workloadValidation.*`、`admissionPolicy.requireWebhookInjection` 等 Helm Values 参数表 |
| `docs/security-and-storage.md` | 补全 S1/S2 防护说明（Annotation 伪造阻断、手写 PVC 绕过阻断、`ephemeralContainers` 只读保护、`TenantManaged` 物理路径隔离） |
| `config/samples/` | 新增 `pool-tenant.yaml`、`dataset-tenant.yaml`、`dataset-restricted.yaml`、`pod-subpath-and-tenant.yaml` |
| `charts/datadock/Chart.yaml` | 将 `version` 与 `appVersion` 推进至 `0.2.0`，同步更新 `NOTES.txt` |

---

## 6. 分阶段实施顺序与验收标准

建议按以下 4 个原子步骤推进实施与回归验证：

1. **Step 1：安全加固与 Bug 清零（S1–S3、B1–B6）**
   - 修改 `charts/datadock/templates/webhook.yaml`、`admissionpolicy.yaml`、`servicemonitor.yaml`、`rbac.yaml`；
   - 修复 `internal/metrics/metrics.go`、`internal/webhook/v1/workload_webhook.go`、`internal/controller/clusterdatasetpool_controller.go`、`internal/publish/publish.go`、`cmd/kubectl-datadock/main.go`。
2. **Step 2：极限性能与内存优化（P1–P5）**
   - 优化 `PoolReconciler` 的 Namespace 精准入队、选择器下推与受限并发投影；
   - 为 `ClusterDataset`/`Dataset` 增加 Informer Cache Transform；
   - 优化 `ClusterDatasetPoolValidator` 索引查询、`SelectorCache` 复用与 CLI 分页遍历；
   - 补充/更新 `*_bench_test.go`（验证 10,000 Namespace / 10,000 Dataset 规模下的纳秒级热路径与低内存分配）。
3. **Step 3：代码简化与去耦合（C1–C2）**
   - 抽取共享版本状态机、Reconcile 辅助、Webhook 解析与 Sync 公共函数。
4. **Step 4：文档与示例全量同步（C3）+ 全套验证**
   - 更新 `README.md`、`docs/*.md`、`config/samples/`、`charts/datadock/Chart.yaml`；
   - 执行 `make manifests generate`、`make test`（含 `go test -race` 与基准测试对比）、`make lint`、`make helm-lint`、`make build`；
   - 构建并更新部署至 `bz1-dev1` 集群，运行 `make test-e2e` 与安全/性能回归验证（包括验证伪造 `injected` 被拦截、手写 PVC 直挂受限池被 VAP 拦截、万级模拟 benchmark 指标达标）。
