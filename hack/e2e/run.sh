#!/usr/bin/env bash
# End-to-end test against a real cluster with datadock installed.
#
# It provisions a scratch directory from an NFS StorageClass (csi-driver-nfs),
# publishes two datasets into it with datadock-publish, projects the directory
# as a ClusterDatasetPool into labelled test namespaces and checks mounting,
# read-only enforcement, admission denials, the ValidatingAdmissionPolicy,
# Released re-arm and cleanup. Everything it creates is prefixed with
# $E2E_PREFIX and removed on exit unless E2E_KEEP=1.
set -euo pipefail

P="${E2E_PREFIX:-dde2e}"
RELEASE_NS="${DATADOCK_NAMESPACE:-datadock-system}"
STORAGE_CLASS="${E2E_STORAGE_CLASS:-shared-nfs}"
BUSYBOX="${E2E_BUSYBOX_IMAGE:-busybox:1.36}"
TIMEOUT="${E2E_TIMEOUT:-180}"

DATA_NS="${P}-data"   # holds the read-write scratch volume and the publisher
T1="${P}-t1"          # selected tenant
T2="${P}-t2"          # unselected tenant
T3="${P}-t3"          # selected tenant that gets deleted
SEL_KEY="datadock.scclabs.dev/e2e"
POOL="${P}-csi"
DS1="${P}-fineweb"
DS2="${P}-wiki"
CLAIM="datadock-pool-${POOL}"
ENV1="DATASET_$(echo "${DS1}" | tr 'a-z-' 'A-Z_')_DIR"
ENV2="DATASET_$(echo "${DS2}" | tr 'a-z-' 'A-Z_')_DIR"

failures=0
log() { printf '\n\033[1m==> %s\033[0m\n' "$*"; }
pass() { printf '  \033[32mPASS\033[0m %s\n' "$*"; }
fail() { printf '  \033[31mFAIL\033[0m %s\n' "$*"; failures=$((failures + 1)); }
check() { # check <description> <command...>
  local desc="$1"; shift
  if "$@" >/dev/null 2>&1; then pass "${desc}"; else fail "${desc}"; fi
}
eventually() { # eventually <description> <command...>; retries until TIMEOUT
  local desc="$1"; shift
  local deadline=$((SECONDS + TIMEOUT))
  until "$@" >/dev/null 2>&1; do
    if ((SECONDS > deadline)); then fail "${desc} (timed out after ${TIMEOUT}s)"; return 1; fi
    sleep 3
  done
  pass "${desc}"
}
denied() { # denied <description> <expected substring> <command...>
  local desc="$1" want="$2"; shift 2
  local out
  if out="$("$@" 2>&1)"; then fail "${desc}: request was allowed"; return; fi
  if grep -qF -- "${want}" <<<"${out}"; then pass "${desc}"; else fail "${desc}: unexpected error: ${out}"; fi
}

cleanup() {
  if [[ "${E2E_KEEP:-0}" == "1" ]]; then echo "E2E_KEEP=1: leaving test resources in place"; return; fi
  log "Cleaning up"
  kubectl delete ns "${T1}" "${T2}" "${T3}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete clusterdataset "${DS1}" "${DS2}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  kubectl delete clusterdatasetpool "${POOL}" --ignore-not-found --timeout=120s >/dev/null 2>&1 || true
  kubectl delete clusterrolebinding "${P}-publisher" --ignore-not-found >/dev/null 2>&1 || true
  kubectl delete ns "${DATA_NS}" --ignore-not-found --wait=false >/dev/null 2>&1 || true
}
trap cleanup EXIT

# jp <want> <kubectl args...>: true when the kubectl output equals want.
# Polling helpers must re-run kubectl on every attempt, so never pass a "$(...)"
# to eventually.
jp() { local want="$1"; shift; [[ "$(kubectl "$@" 2>/dev/null)" == "${want}" ]]; }
pvc_phase() { kubectl -n "$1" get pvc "${CLAIM}" -o jsonpath='{.status.phase}' 2>/dev/null; }
pvc_bound() { [[ "$(pvc_phase "$1")" == "Bound" ]]; }
pvc_gone() { ! kubectl -n "$1" get pvc "${CLAIM}" >/dev/null 2>&1; }
pvc_terminating() { [[ -n "$(kubectl -n "$1" get pvc "${CLAIM}" -o jsonpath='{.metadata.deletionTimestamp}' 2>/dev/null)" ]]; }
pv_gone() { ! kubectl get pv "pv-datadock-${POOL}-$1" >/dev/null 2>&1; }
pod_ready() { kubectl -n "$1" wait pod "$2" --for=condition=Ready --timeout=5s; }
in_pod() { local ns="$1" pod="$2"; shift 2; kubectl -n "${ns}" exec "${pod}" -- sh -c "$*"; }

mount_pod() { # mount_pod <ns> <name> <mounts-json>
  cat <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: $2
  namespace: $1
  annotations:
    datadock.scclabs.dev/mounts: '$3'
spec:
  terminationGracePeriodSeconds: 1
  containers:
    - name: main
      image: ${BUSYBOX}
      command: [sleep, "3600"]
YAML
}

log "Preflight"
kubectl -n "${RELEASE_NS}" rollout status deploy -l app.kubernetes.io/name=datadock --timeout=60s >/dev/null 2>&1 ||
  kubectl -n "${RELEASE_NS}" wait deploy -l app.kubernetes.io/name=datadock --for=condition=Available --timeout=60s
IMAGE="${DATADOCK_IMAGE:-$(kubectl -n "${RELEASE_NS}" get deploy -l app.kubernetes.io/name=datadock \
  -o jsonpath='{.items[0].spec.template.spec.containers[0].image}')}"
ADMIN_ROLE="$(kubectl get clusterrole -l app.kubernetes.io/name=datadock -o name | grep -- '-admin$' | head -1)"
echo "image=${IMAGE} adminRole=${ADMIN_ROLE} storageClass=${STORAGE_CLASS}"

log "Provisioning scratch storage"
kubectl create ns "${DATA_NS}" >/dev/null
kubectl apply -f - >/dev/null <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: store
  namespace: ${DATA_NS}
spec:
  accessModes: [ReadWriteMany]
  storageClassName: ${STORAGE_CLASS}
  resources:
    requests:
      storage: 1Gi
YAML
kubectl -n "${DATA_NS}" wait pvc store --for=jsonpath='{.status.phase}'=Bound --timeout="${TIMEOUT}s" >/dev/null
PV="$(kubectl -n "${DATA_NS}" get pvc store -o jsonpath='{.spec.volumeName}')"
SERVER="$(kubectl get pv "${PV}" -o jsonpath='{.spec.csi.volumeAttributes.server}')"
SHARE="$(kubectl get pv "${PV}" -o jsonpath='{.spec.csi.volumeAttributes.share}')"
SUBDIR="$(kubectl get pv "${PV}" -o jsonpath='{.spec.csi.volumeAttributes.subdir}')"
ROOT="${SHARE%/}/${SUBDIR}"
echo "scratch=${SERVER}:${ROOT}"

log "Creating pool and datasets"
kubectl apply -f - >/dev/null <<YAML
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDatasetPool
metadata:
  name: ${POOL}
spec:
  displayName: datadock e2e
  capacity: 1Gi
  namespaceSelector:
    matchLabels:
      ${SEL_KEY}: "${P}"
  mountOptions: [vers=3]
  source:
    csi:
      driver: nfs.csi.k8s.io
      volumeAttributes:
        server: ${SERVER}
        share: ${ROOT}/published
---
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDataset
metadata:
  name: ${DS1}
spec:
  displayName: e2e fineweb
  poolRef: ${POOL}
  versions:
    - version: v1
    - version: v2
---
apiVersion: datadock.scclabs.dev/v1alpha1
kind: ClusterDataset
metadata:
  name: ${DS2}
spec:
  displayName: e2e wiki
  poolRef: ${POOL}
  versions:
    - version: v1
YAML
check "versions start as Preparing" \
  test "$(kubectl get clusterdataset "${DS1}" -o jsonpath='{.spec.versions[0].state}')" = Preparing

log "Publishing datasets with datadock-publish"
kubectl -n "${DATA_NS}" create sa publisher >/dev/null
kubectl create clusterrolebinding "${P}-publisher" --clusterrole="${ADMIN_ROLE#clusterrole.rbac.authorization.k8s.io/}" \
  --serviceaccount="${DATA_NS}:publisher" >/dev/null
publish_step() { # publish_step <name> <args...>
  local name="$1"; shift
  printf '    - name: %s\n      image: %s\n      securityContext: {runAsUser: 0}\n      args: [' "${name}" "${IMAGE}"
  local first=1; for a in "$@"; do ((first)) || printf ', '; printf '"%s"' "${a}"; first=0; done
  printf ']\n      command: [/datadock-publish]\n      volumeMounts: [{name: store, mountPath: /store}]\n'
}
{
  cat <<YAML
apiVersion: v1
kind: Pod
metadata:
  name: publisher
  namespace: ${DATA_NS}
spec:
  serviceAccountName: publisher
  restartPolicy: Never
  volumes:
    - name: store
      persistentVolumeClaim: {claimName: store}
  initContainers:
    - name: stage
      image: ${BUSYBOX}
      volumeMounts: [{name: store, mountPath: /store}]
      command:
        - sh
        - -ec
        - |
          mkdir -p /store/staging/${DS1}/v1 /store/staging/${DS2}/v1 /store/staging/unpublished /store/published
          echo fineweb-v1 > /store/staging/${DS1}/v1/data.txt
          echo wiki-v1 > /store/staging/${DS2}/v1/data.txt
          echo secret > /store/staging/unpublished/leak.txt
          chmod -R a+rwX /store
YAML
  publish_step publish-fineweb publish --root /store --dataset "${DS1}" --version v1 --set-default
  publish_step publish-wiki publish --root /store --dataset "${DS2}" --version v1
  cat <<YAML
  containers:
    - name: list
      image: ${BUSYBOX}
      command: [ls, -lR, /store/published]
      volumeMounts: [{name: store, mountPath: /store}]
YAML
} | kubectl apply -f - >/dev/null
eventually "publisher pod succeeded" \
  jp Succeeded -n "${DATA_NS}" get pod publisher -o jsonpath='{.status.phase}' || {
  kubectl -n "${DATA_NS}" logs publisher --all-containers || true
  exit 1
}
check "${DS1} v1 is Ready" test "$(kubectl get clusterdataset "${DS1}" -o jsonpath='{.spec.versions[0].state}')" = Ready
check "${DS1} defaultVersion is v1" test "$(kubectl get clusterdataset "${DS1}" -o jsonpath='{.spec.defaultVersion}')" = v1
check "${DS1} v2 stays Preparing" test "$(kubectl get clusterdataset "${DS1}" -o jsonpath='{.spec.versions[1].state}')" = Preparing
eventually "${DS2} reports one ready version" \
  jp 1 get clusterdataset "${DS2}" -o jsonpath='{.status.readyVersions}'

log "Projecting the pool into tenant namespaces"
kubectl create ns "${T1}" >/dev/null
kubectl create ns "${T2}" >/dev/null
kubectl label ns "${T1}" "${SEL_KEY}=${P}" >/dev/null
eventually "shadow PVC in ${T1} is Bound" pvc_bound "${T1}"
check "no shadow PVC in unselected ${T2}" pvc_gone "${T2}"
PVJSON="$(kubectl get pv "pv-datadock-${POOL}-${T1}" -o json)"
check "shadow PV is Retain/ReadOnlyMany/read-only with ro option" python3 -c '
import json, sys
pv = json.loads(sys.argv[1])["spec"]
assert pv["persistentVolumeReclaimPolicy"] == "Retain", pv
assert pv["accessModes"] == ["ReadOnlyMany"], pv
assert pv["csi"]["readOnly"] is True, pv
assert "ro" in pv["mountOptions"] and "vers=3" in pv["mountOptions"], pv
assert pv["csi"]["volumeHandle"].endswith(sys.argv[2]), pv
' "${PVJSON}" "${T1}"
eventually "pool reports a projected namespace" \
  jp 1 get clusterdatasetpool "${POOL}" -o jsonpath='{.status.projectedNamespaces}'

log "Scenario 1: two datasets from one pool"
mount_pod "${T1}" ds-pod "[{\"name\":\"${DS1}\",\"mountPath\":\"/data/fineweb\"},{\"name\":\"${DS2}\",\"version\":\"v1\",\"mountPath\":\"/data/wiki\"}]" |
  kubectl apply -f - >/dev/null
eventually "dataset pod is Ready" pod_ready "${T1}" ds-pod
POD="$(kubectl -n "${T1}" get pod ds-pod -o json)"
check "one volume, two read-only subPath mounts, two env vars" python3 -c '
import json, sys
pod, claim, ds1, ds2, env1, env2 = json.loads(sys.argv[1]), *sys.argv[2:]
vols = [v for v in pod["spec"]["volumes"] if v.get("persistentVolumeClaim", {}).get("claimName") == claim]
assert len(vols) == 1 and vols[0]["persistentVolumeClaim"]["readOnly"], vols
c = pod["spec"]["containers"][0]
mounts = {m["mountPath"]: m for m in c["volumeMounts"] if m["name"] == vols[0]["name"]}
assert mounts["/data/fineweb"]["subPath"] == ds1 + "/v1" and mounts["/data/fineweb"]["readOnly"], mounts
assert mounts["/data/wiki"]["subPath"] == ds2 + "/v1" and mounts["/data/wiki"]["readOnly"], mounts
env = {e["name"]: e.get("value") for e in c.get("env", [])}
assert env[env1] == "/data/fineweb" and env[env2] == "/data/wiki", env
assert pod["metadata"]["annotations"]["datadock.scclabs.dev/injected"] == "true"
' "${POD}" "${CLAIM}" "${DS1}" "${DS2}" "${ENV1}" "${ENV2}"
check "reads ${DS1}/v1" test "$(in_pod "${T1}" ds-pod "cat \$${ENV1}/data.txt")" = fineweb-v1
check "reads ${DS2}/v1" test "$(in_pod "${T1}" ds-pod 'cat /data/wiki/data.txt')" = wiki-v1
check "dataset mount is read-only" test "$(in_pod "${T1}" ds-pod 'touch /data/fineweb/x 2>/dev/null && echo wrote || echo denied')" = denied

log "Scenario 2: wildcard pool mount"
mount_pod "${T1}" pool-pod '[{"pool":"*","mountPath":"/datasets"}]' | kubectl apply -f - >/dev/null
eventually "pool pod is Ready" pod_ready "${T1}" pool-pod
check "sees ${DS1}/v1 and current" test "$(in_pod "${T1}" pool-pod "cat /datasets/${POOL}/${DS1}/current/data.txt")" = fineweb-v1
check "DATADOCK_DATASETS_DIR is /datasets" test "$(in_pod "${T1}" pool-pod 'echo $DATADOCK_DATASETS_DIR')" = /datasets
check "cannot see staging" test "$(in_pod "${T1}" pool-pod "ls /datasets/${POOL}/ | grep -c -e staging -e unpublished || true")" = 0
check "pool mount is read-only" test "$(in_pod "${T1}" pool-pod "touch /datasets/${POOL}/x 2>/dev/null && echo wrote || echo denied")" = denied

log "Scenario 3: admission denials"
denied "Preparing version is refused" "Preparing" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny "[{\"name\":\"${DS1}\",\"version\":\"v2\",\"mountPath\":\"/d\"}]")
denied "unknown dataset is refused" "not found" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny '[{"name":"no-such-dataset","mountPath":"/d"}]')
denied "unselected namespace is refused" "${T2}" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T2}" deny "[{\"name\":\"${DS1}\",\"mountPath\":\"/d\"}]")
denied "system mountPath is refused" "/etc" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny "[{\"name\":\"${DS1}\",\"mountPath\":\"/etc\"}]")
denied "malformed annotation is refused" "datadock.scclabs.dev/mounts" \
  kubectl create --dry-run=server -f - < <(mount_pod "${T1}" deny '[{"name":1}]')

log "Scenario 4: managed volumes are protected"
kubectl -n "${T1}" create rolebinding tenant-edit --clusterrole=edit --serviceaccount="${T1}:default" >/dev/null
TENANT=(--as="system:serviceaccount:${T1}:default")
denied "tenant cannot delete the shadow PVC" "datadock manages" \
  kubectl "${TENANT[@]}" -n "${T1}" delete pvc "${CLAIM}" --dry-run=server
denied "tenant cannot squat a datadock-pool-* name" "datadock manages" \
  kubectl "${TENANT[@]}" -n "${T1}" create --dry-run=server -f - < <(cat <<YAML
apiVersion: v1
kind: PersistentVolumeClaim
metadata:
  name: datadock-pool-squat
spec:
  accessModes: [ReadOnlyMany]
  resources: {requests: {storage: 1Gi}}
YAML
)
kubectl -n "${T1}" delete pod ds-pod pool-pod --wait=true >/dev/null
OLD_UID="$(kubectl -n "${T1}" get pvc "${CLAIM}" -o jsonpath='{.metadata.uid}')"
check "an exempt admin can delete the shadow PVC" \
  kubectl --as=datadock-e2e-admin --as-group=system:masters -n "${T1}" delete pvc "${CLAIM}" --wait=true
eventually "controller recreates the PVC and re-arms the Released PV" bash -c "
  uid=\$(kubectl -n ${T1} get pvc ${CLAIM} -o jsonpath='{.metadata.uid}') &&
  [ -n \"\$uid\" ] && [ \"\$uid\" != ${OLD_UID} ] &&
  [ \"\$(kubectl -n ${T1} get pvc ${CLAIM} -o jsonpath='{.status.phase}')\" = Bound ]"

log "Scenario 5: removing the namespace label"
mount_pod "${T1}" holder '[{"pool":"*","mountPath":"/datasets"}]' | kubectl apply -f - >/dev/null
eventually "holder pod is Ready" pod_ready "${T1}" holder
kubectl label ns "${T1}" "${SEL_KEY}-" >/dev/null
eventually "PVC is Terminating while the pod still uses it" pvc_terminating "${T1}"
check "running pod still reads data" test "$(in_pod "${T1}" holder "cat /datasets/${POOL}/${DS1}/v1/data.txt")" = fineweb-v1
kubectl -n "${T1}" delete pod holder --wait=true >/dev/null
eventually "PVC is removed after the pod exits" pvc_gone "${T1}"
eventually "PV is removed" pv_gone "${T1}"

log "Scenario 6: deleting a namespace"
kubectl create ns "${T3}" >/dev/null
kubectl label ns "${T3}" "${SEL_KEY}=${P}" >/dev/null
eventually "shadow PVC in ${T3} is Bound" pvc_bound "${T3}"
kubectl delete ns "${T3}" --wait=false >/dev/null
eventually "PV of the deleted namespace is removed" pv_gone "${T3}"

log "Scenario 7: pool deletion is blocked by datasets"
kubectl label ns "${T1}" "${SEL_KEY}=${P}" >/dev/null
eventually "shadow PVC in ${T1} is Bound again" pvc_bound "${T1}"
kubectl delete clusterdatasetpool "${POOL}" --wait=false >/dev/null
eventually "pool reports DeletionBlocked" \
  jp True get clusterdatasetpool "${POOL}" -o jsonpath='{.status.conditions[?(@.type=="DeletionBlocked")].status}'
check "shadow PVC survives while datasets exist" pvc_bound "${T1}"
kubectl delete clusterdataset "${DS1}" "${DS2}" >/dev/null
eventually "pool is deleted after its datasets" bash -c "! kubectl get clusterdatasetpool ${POOL}"
check "shadow PVC is removed with the pool" pvc_gone "${T1}"
eventually "shadow PV is removed with the pool" pv_gone "${T1}"

echo
if ((failures > 0)); then
  printf '\033[31m%d check(s) failed\033[0m\n' "${failures}"
  exit 1
fi
printf '\033[32mAll checks passed\033[0m\n'
