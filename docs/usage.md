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

更多示例（`csi-driver-nfs`、JuiceFS）见 [config/samples/](../config/samples/)。

## 2. 发布数据

在持有读写挂载的节点或 Job 中运行镜像内自带的 `/datadock-publish`：

```sh
# 将 staging/fineweb-edu/v1 原子重命名到 published/fineweb-edu/v1，置为 Ready 并设为默认版本
datadock-publish publish --root /mnt/public --dataset fineweb-edu --version v1 --set-default
datadock-publish set-default --root /mnt/public --dataset fineweb-edu --version v2
datadock-publish deprecate --dataset fineweb-edu --version v1
```

`--register` 会在版本不存在时自动加入 `ClusterDataset`；`--skip-api` 仅执行文件系统操作。

## 3. 在 Pod 中挂载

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

### `datadock.scclabs.dev/mounts` 字段说明

| 字段 | 说明 |
|---|---|
| `kind` | 可选，默认为 `ClusterDataset`（`v1alpha1` 仅支持 `ClusterDataset`） |
| `name` / `pool` | 二选一：数据集名，或池名（`"*"` 表示当前 Namespace 可用的全部公共池，各池位于 `<mountPath>/<pool>`） |
| `version` | 省略时使用 `spec.defaultVersion`；版本状态必须是 `Ready` 或 `Deprecated`（`Deprecated` 返回 Warning） |
| `mountPath` | 绝对路径，不能覆盖或落入系统目录（`/`、`/bin`、`/usr`、`/etc`、`/var/run` 等及子路径），且不能与同 Pod 已有或其它请求路径重叠/嵌套 |
| `containerNames` | 限定注入的容器；默认注入所有 `containers`，`initContainers` 需显式列出 |

### 注入的环境变量

不覆盖容器已有同名变量：

- 按数据集：`DATASET_<NAME>_DIR`（`-` 和 `.` 替换为 `_` 并转大写）= `mountPath`
- 按池：`DATADOCK_POOL_<POOL>_DIR`（`-` 和 `.` 替换为 `_` 并转大写）= `mountPath`（`"*"` 时为 `<mountPath>/<pool>`）
- 使用 `"*"`：额外注入 `DATADOCK_DATASETS_DIR` = `mountPath`
