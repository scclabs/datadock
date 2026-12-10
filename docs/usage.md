# 使用指南

## 1. 创建 Pool 与 Dataset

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
      datadock.scclabs.dev/enabled: "true"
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

更多示例（`csi-driver-nfs`、JuiceFS、`TenantManaged` 租户池、受限数据集）见 [config/samples/](../config/samples/)。

## 2. 发布、校验与下线数据（`datadock-publish`）

在持有读写挂载的节点或 Job 中运行镜像内自带的 `/datadock-publish`（可绑定最小权限角色 `datadock-publisher`）：

```sh
# 原子发布、自动统计 size/fileCount、生成 .datadock-manifest.json 并设为默认版本
datadock-publish publish --root /mnt/public --dataset fineweb-edu --version v1 \
  --set-default --compute-stats=true --write-manifest --digest-mode=full

# 切换默认版本与废弃旧版本
datadock-publish set-default --root /mnt/public --dataset fineweb-edu --version v2
datadock-publish deprecate --dataset fineweb-edu --version v1

# 校验磁盘 published/、current 软链与集群 CR 一致性
datadock-publish verify --root /mnt/public --pool public-main

# 扫描 published/ 并同步至集群 CR（支持 --dry-run）
datadock-publish sync --root /mnt/public --pool public-main --dry-run

# 安全下线：仅允许已 Deprecated 且非 defaultVersion 的版本，自动检查无活跃 Pod 挂载后清理
datadock-publish unpublish --root /mnt/public --dataset fineweb-edu --version v1

# 租户私有数据集（传入 --namespace 操作 Dataset CR 及 <root>/{staging,published}/<ns>/）
datadock-publish publish --root /mnt/tenants --namespace team-a --dataset my-corpus --version v1 --set-default
```

常用全局参数：`--register`（版本不存在时自动登记）、`--resume`（目录已移动时续传 CR 更新）、`--dry-run`、`--output json|text`、`--digest-mode fast|full`。

## 3. 在 Pod 中挂载

**按数据集版本或子目录挂载**（推荐用于训练/推理任务）：

```yaml
metadata:
  annotations:
    datadock.scclabs.dev/mounts: |
      [
        {"name": "fineweb-edu", "version": "v1", "subPath": "train/en", "mountPath": "/data/train", "envName": "TRAIN_DATA_DIR"},
        {"name": "fineweb-edu", "version": "v1", "subPath": "val/en", "mountPath": "/data/val", "disableEnv": true},
        {"kind": "Dataset", "name": "my-corpus", "version": "v1", "mountPath": "/data/private"}
      ]
```

**整池挂载**（仅适用于 `allowWholePoolMount: true` 的公共池）：

```yaml
metadata:
  annotations:
    datadock.scclabs.dev/mounts: '[{"pool": "*", "mountPath": "/datasets"}]'
```

### `datadock.scclabs.dev/mounts` 字段说明

| 字段 | 说明 |
|---|---|
| `kind` | 可选，默认为 `ClusterDataset`；设为 `Dataset` 时从当前 Namespace 解析租户私有数据集（不跨 kind 回退） |
| `name` / `pool` | 二选一：数据集名，或池名（`"*"` 表示当前 Namespace 可用且允许整池挂载的全部公共池，各池位于 `<mountPath>/<pool>`） |
| `version` | 省略时使用 `spec.defaultVersion`；版本状态必须是 `Ready` 或 `Deprecated`（`Deprecated` 返回 Warning） |
| `subPath` | 可选，仅用于数据集挂载，挂载版本目录内的相对子路径（禁止绝对路径与 `..` 穿越） |
| `mountPath` | 绝对路径，不能覆盖或落入系统目录（`/`、`/bin`、`/usr`、`/etc`、`/var/run` 等及子路径），且不能与同 Pod 已有或其它请求路径重叠/嵌套 |
| `envName` | 可选，覆盖自动生成的环境变量名（需满足 POSIX 命名规范，与 `disableEnv` 和 `pool: "*"` 互斥） |
| `disableEnv` | 可选，设为 `true` 时不注入环境变量 |
| `containerNames` | 限定注入的容器；默认注入所有 `containers`，`initContainers` 需显式列出 |

### 注入的环境变量

不覆盖容器已有同名变量（若未设置 `disableEnv` 且未指定 `envName`）：

- 按数据集：`DATASET_<NAME>_DIR`（`-` 和 `.` 替换为 `_` 并转大写）= `mountPath`
- 按池：`DATADOCK_POOL_<POOL>_DIR`（`-` 和 `.` 替换为 `_` 并转大写）= `mountPath`（`"*"` 时为 `<mountPath>/<pool>`）
- 使用 `"*"`：额外注入 `DATADOCK_DATASETS_DIR` = `mountPath`

## 4. 使用 `kubectl-datadock` 运维与审计

```sh
kubectl datadock list --category Benchmark [--namespace team-a]
kubectl datadock usage fineweb-edu v1 [--namespace team-a] [--kind Dataset]
kubectl datadock doctor --namespace team-a --pod train-0 --pool public-main
kubectl datadock validate -f train-job.yaml --namespace team-a
kubectl datadock migrate-check old-pool new-pool
```
