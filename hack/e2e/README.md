# e2e

`run.sh` runs against the current kube context and needs:

- datadock installed (any namespace; set `DATADOCK_NAMESPACE`, default `datadock-system`);
- a ReadWriteMany StorageClass backed by csi-driver-nfs (`E2E_STORAGE_CLASS`, default `shared-nfs`);
- cluster-admin, including permission to impersonate users and groups.

It only touches objects prefixed with `E2E_PREFIX` (default `dde2e`): three
namespaces, one pool that selects `datadock.scclabs.dev/e2e=<prefix>`, two
datasets and one ClusterRoleBinding. Everything is removed on exit unless
`E2E_KEEP=1`.

```sh
make test-e2e
E2E_PREFIX=mytest E2E_BUSYBOX_IMAGE=registry.local/busybox:1.36 hack/e2e/run.sh
```

| Variable | Default | Meaning |
|---|---|---|
| `DATADOCK_NAMESPACE` | `datadock-system` | release namespace |
| `DATADOCK_IMAGE` | image of the installed deployment | image used to run `datadock-publish` |
| `E2E_STORAGE_CLASS` | `shared-nfs` | csi-driver-nfs StorageClass for the scratch directory |
| `E2E_BUSYBOX_IMAGE` | `busybox:1.36` | image for test pods |
| `E2E_TIMEOUT` | `180` | seconds to wait for each condition |
| `E2E_KEEP` | `0` | `1` keeps the resources for debugging |

Scenarios (docs/design.md §13): two datasets from one pool, wildcard pool
mount, admission denials, protection by the ValidatingAdmissionPolicy and
Released re-arm, label removal, namespace deletion, and pool deletion blocked
by datasets.
