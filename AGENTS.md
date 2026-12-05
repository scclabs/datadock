# datadock — 开发与 Agent 指南

完整架构、API 契约、部署与 E2E 使用说明见 [README.md](./README.md) 与 [docs/](./docs/)。

## 项目结构

```text
api/v1alpha1/              独立 Go module (github.com/scclabs/datadock/api)，定义 CRD 与 Annotation 契约
cmd/main.go                Manager 入口（Controller + Webhook + cert-controller）
cmd/datadock-publish/      数据发布 CLI（staging -> published 原子发布与 CR 状态更新）
internal/naming/           Shadow PV/PVC 与环境变量命名规则（纯函数）
internal/selection/        Namespace 选择与系统排除列表
internal/projector/        (Pool, Namespace) -> Shadow PV/PVC 规格生成（纯函数）
internal/mounts/           mounts Annotation 解析与 mountPath 校验
internal/publish/          文件系统原子发布与 current 软链维护
internal/controller/       ClusterDatasetPool / ClusterDataset 控制器
internal/webhook/          Pod Mutating Webhook (v1) 与 CRD Validating Webhook (v1alpha1)
charts/datadock/           手写 Helm Chart（CRD 与 ClusterRole 由 hack/sync-chart.sh 同步）
hack/e2e/run.sh            真实集群 E2E 测试脚本
```

## 不可协商的开发规则

1. **禁止手工编辑自动生成物**：
   - `api/v1alpha1/zz_generated.deepcopy.go`（`make generate`）
   - `config/crd/bases/*.yaml`、`config/rbac/role.yaml`、`config/webhook/manifests.yaml`（`make manifests`）
   - `charts/datadock/templates/crds/*`、`charts/datadock/templates/clusterrole-manager.yaml`（`hack/sync-chart.sh`）
2. **多模块生成**：`api/` 为独立 Go module（根目录通过 `replace => ./api` 引用）。修改 `api/` 下类型或 `+kubebuilder` 标记后必须执行 `make manifests generate`。
3. **CEL 注释禁忌**：携带 `+kubebuilder` CEL 规则的 Go 注释中禁止使用 `''`（`gofmt` 会将其替换为弯引号导致 CEL 失效），请使用 `size(x) == 0`。
4. **安全与只读边界**：
   - 控制器与 Webhook 不挂载、不写入共享存储，也不在准入阶段创建 PV/PVC。
   - 托管 PV/PVC 必须保持 `ReadOnlyMany`、`Retain` 与 `datadock.scclabs.dev/managed=true` 标签。
   - E2E 测试仅操作 `$E2E_PREFIX` 前缀资源，切勿在生产集群运行 `make test-e2e`。
5. **遵循 Kubernetes 日志规范**：日志首字母大写、结尾不加句号、明确资源类型、键值对成对平衡。

## 常用校验命令

```sh
make manifests generate    # 修改 API 或 RBAC 标记后同步生成物与 Chart
make test                  # 单元测试与 envtest 集成测试
make lint                  # 运行 golangci-lint
make helm-lint             # 校验并渲染 Helm Chart
make build                 # 构建 manager 与 datadock-publish
make test-e2e              # 针对当前 kubeconfig 集群运行 E2E（非生产）
```
