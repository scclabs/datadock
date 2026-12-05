# 开发、测试与发布

## 本地开发与校验

```sh
make manifests generate   # 生成 CRD/RBAC/DeepCopy 并经 hack/sync-chart.sh 同步到 Chart
make test                 # 运行单元测试与 envtest 集成测试
make lint helm-lint       # 运行 golangci-lint 与 Helm Chart 校验
make build                # 构建 manager 与 datadock-publish
make docker-build IMG=<registry>/datadock:dev
make helm-deploy HELM_ARGS="--set image.repository=<registry>/datadock --set image.tag=dev"
```

`api/` 是独立 Go module（`github.com/scclabs/datadock/api`），仅依赖 `k8s.io/api` 与 `k8s.io/apimachinery`，供中心控制面按需引入。

## E2E 测试

`make test-e2e` 运行 [hack/e2e/run.sh](../hack/e2e/run.sh)，针对当前 kubeconfig 指向的已安装 `datadock` 集群执行真实 PV 绑定、挂载、只读拒绝、VAP 拦截、`Released` 自愈、标签移除及删除回收测试。仅操作带 `$E2E_PREFIX`（默认 `dde2e`）前缀的对象并在退出时清理（`E2E_KEEP=1` 可保留现场）：

```sh
make test-e2e
E2E_PREFIX=mytest E2E_BUSYBOX_IMAGE=registry.local/busybox:1.36 hack/e2e/run.sh
```

常用环境变量：`DATADOCK_NAMESPACE`（默认 `datadock-system`）、`DATADOCK_IMAGE`、`E2E_STORAGE_CLASS`（默认 `shared-nfs`）、`E2E_BUSYBOX_IMAGE`（默认 `busybox:1.36`）、`E2E_TIMEOUT`（默认 `180`）、`E2E_KEEP`（默认 `0`）。

## CI 与发布

PR 与 `main` 上的 CI（[.github/workflows/ci.yml](../.github/workflows/ci.yml)）仅运行测试、lint、生成物一致性检查与 `helm lint`。在 GitHub 上发布 Release（tag `vX.Y.Z` 或 `vX.Y.Z-rc.N`）后，[.github/workflows/release.yml](../.github/workflows/release.yml) 构建多架构镜像 `ghcr.io/scclabs/datadock:<version>` 并推送同版本 Chart 至 `oci://ghcr.io/scclabs/charts/datadock`。
