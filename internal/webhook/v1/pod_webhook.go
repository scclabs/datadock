/*
Copyright 2026 scclabs.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package v1 contains the Pod mutating webhook that injects dataset mounts.
package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"path"
	"slices"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/metrics"
	"github.com/scclabs/datadock/internal/mounts"
	"github.com/scclabs/datadock/internal/naming"
	"github.com/scclabs/datadock/internal/selection"
)

// PodMutatorPath is where the pod webhook is served.
const PodMutatorPath = "/mutate--v1-pod"

// kindPoolRoot marks the pseudo entry that only carries DATADOCK_DATASETS_DIR
// for a "*" pool mount; it is never recorded in the resolved annotation.
const kindPoolRoot = "PoolRoot"

var podlog = logf.Log.WithName("pod-mutator")

// SetupPodWebhookWithManager registers the pod mutator.
func SetupPodWebhookWithManager(mgr ctrl.Manager, excluded selection.Excluded) error {
	mgr.GetWebhookServer().Register(PodMutatorPath, &webhook.Admission{Handler: &PodMutator{
		Client:   mgr.GetClient(),
		Decoder:  admission.NewDecoder(mgr.GetScheme()),
		Excluded: excluded,
	}})
	return nil
}

// +kubebuilder:webhook:path=/mutate--v1-pod,mutating=true,failurePolicy=fail,sideEffects=None,groups="",resources=pods,verbs=create,versions=v1,name=pod-mutator.datadock.scclabs.dev,admissionReviewVersions=v1,reinvocationPolicy=Never

// PodMutator injects dataset volumes, mounts and env into annotated pods.
// It never creates objects: a pod whose shadow claim is not there yet stays
// Pending until the controller projects the pool.
type PodMutator struct {
	Client    client.Reader
	Decoder   admission.Decoder
	Excluded  selection.Excluded
	selectors selection.SelectorCache
}

// entry is one resolved volumeMount.
type entry struct {
	resolved   datadockv1alpha1.ResolvedMount
	env        string
	dataset    string
	datasetKey string
	containers []string
}

// Handle implements admission.Handler.
func (m *PodMutator) Handle(ctx context.Context, req admission.Request) admission.Response {
	start := time.Now()
	defer func() {
		metrics.WebhookDurationSeconds.WithLabelValues("pod-mutator").Observe(time.Since(start).Seconds())
	}()

	pod := &corev1.Pod{}
	if err := m.Decoder.Decode(req, pod); err != nil {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultErrored, metrics.ReasonOther).Inc()
		return admission.Errored(http.StatusBadRequest, err)
	}
	if _, forgedInjected := pod.Annotations[datadockv1alpha1.AnnotationInjected]; forgedInjected {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultDenied, metrics.ReasonForgedAnnotation).Inc()
		return admission.Denied(fmt.Sprintf("%s is managed by datadock and must not be set on pod creation", datadockv1alpha1.AnnotationInjected))
	}
	if _, forgedResolved := pod.Annotations[datadockv1alpha1.AnnotationResolved]; forgedResolved {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultDenied, metrics.ReasonForgedAnnotation).Inc()
		return admission.Denied(fmt.Sprintf("%s is managed by datadock and must not be set on pod creation", datadockv1alpha1.AnnotationResolved))
	}
	raw, ok := pod.Annotations[datadockv1alpha1.AnnotationMounts]
	if !ok {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultAllowed, metrics.ReasonNone).Inc()
		return admission.Allowed("")
	}
	if req.Namespace == "" {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultDenied, metrics.ReasonOther).Inc()
		return admission.Denied("pod namespace is required")
	}

	entries, warnings, err := m.resolve(ctx, req.Namespace, raw)
	if err != nil {
		if apierrors.IsNotFound(err) || isDenial(err) {
			metrics.WebhookPodMutations.WithLabelValues(metrics.ResultDenied, denialReason(err)).Inc()
			return admission.Denied(err.Error())
		}
		podlog.Error(err, "Failed to resolve dataset mounts", "namespace", req.Namespace)
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultErrored, metrics.ReasonOther).Inc()
		return admission.Errored(http.StatusInternalServerError, err)
	}
	if err := inject(pod, entries); err != nil {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultDenied, metrics.ReasonVolumeConflict).Inc()
		return admission.Denied(err.Error())
	}

	out, err := json.Marshal(pod)
	if err != nil {
		metrics.WebhookPodMutations.WithLabelValues(metrics.ResultErrored, metrics.ReasonOther).Inc()
		return admission.Errored(http.StatusInternalServerError, err)
	}
	metrics.WebhookPodMutations.WithLabelValues(metrics.ResultMutated, metrics.ReasonNone).Inc()
	resp := admission.PatchResponseFromRaw(req.Object.Raw, out)
	resp.Warnings = warnings
	return resp
}

type denial struct {
	reason string
	msg    string
}

func (d denial) Error() string { return d.msg }

func deny(format string, args ...any) error {
	return denial{reason: metrics.ReasonOther, msg: fmt.Sprintf(format, args...)}
}

func denyWithReason(reason, format string, args ...any) error {
	return denial{reason: reason, msg: fmt.Sprintf(format, args...)}
}

func isDenial(err error) bool {
	_, ok := err.(denial)
	return ok
}

func denialReason(err error) string {
	if d, ok := err.(denial); ok && d.reason != "" {
		return d.reason
	}
	return metrics.ReasonOther
}

// resolve turns the annotation into concrete mounts.
func (m *PodMutator) resolve(ctx context.Context, namespace, raw string) ([]entry, []string, error) {
	reqs, err := mounts.Parse(raw)
	if err != nil {
		return nil, nil, denyWithReason(metrics.ReasonInvalidAnnotation, "%v", err)
	}
	ns := &corev1.Namespace{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: namespace}, ns); err != nil {
		return nil, nil, err
	}

	var (
		entries  []entry
		warnings []string
	)
	for _, r := range reqs {
		switch {
		case r.Name != "":
			var (
				e    entry
				warn string
				err  error
			)
			if r.Kind == datadockv1alpha1.MountKindDataset {
				e, warn, err = m.resolveTenantDataset(ctx, ns, r)
			} else {
				e, warn, err = m.resolveClusterDataset(ctx, ns, r)
			}
			if err != nil {
				return nil, nil, err
			}
			if warn != "" {
				warnings = append(warnings, warn)
			}
			entries = append(entries, e)
		case r.Pool == datadockv1alpha1.PoolWildcard:
			es, err := m.resolveAllPools(ctx, ns, r)
			if err != nil {
				return nil, nil, err
			}
			entries = append(entries, es...)
		default:
			pool, err := m.usablePool(ctx, ns, r.Pool, datadockv1alpha1.PoolPurposePublic)
			if err != nil {
				return nil, nil, err
			}
			if !pool.EffectiveAllowWholePoolMount() {
				return nil, nil, denyWithReason(metrics.ReasonWholePoolDisallowed, "ClusterDatasetPool %q does not allow whole-pool mounts", pool.Name)
			}
			env := naming.PoolEnv(pool.Name)
			if r.DisableEnv {
				env = ""
			} else if r.EnvName != "" {
				env = r.EnvName
			}
			entries = append(entries, entry{
				resolved:   datadockv1alpha1.ResolvedMount{Kind: "Pool", Pool: pool.Name, MountPath: r.MountPath},
				env:        env,
				containers: r.ContainerNames,
			})
		}
	}
	return entries, warnings, checkConflicts(entries)
}

func (m *PodMutator) resolveClusterDataset(ctx context.Context, ns *corev1.Namespace, r datadockv1alpha1.MountRequest) (entry, string, error) {
	ds := &datadockv1alpha1.ClusterDataset{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: r.Name}, ds); err != nil {
		if apierrors.IsNotFound(err) {
			return entry{}, "", denyWithReason(metrics.ReasonDatasetNotFound, "ClusterDataset %q not found", r.Name)
		}
		return entry{}, "", err
	}
	version := r.Version
	if version == "" {
		version = ds.Spec.DefaultVersion
	}
	if version == "" {
		return entry{}, "", denyWithReason(metrics.ReasonVersionNotReady, "ClusterDataset %q has no defaultVersion; set version explicitly", r.Name)
	}
	v, ok := ds.FindVersion(version)
	if !ok {
		return entry{}, "", denyWithReason(metrics.ReasonVersionNotReady, "ClusterDataset %q has no version %q", r.Name, version)
	}
	if !v.Mountable() {
		return entry{}, "", denyWithReason(metrics.ReasonVersionNotReady, "ClusterDataset %q version %q is %s and cannot be mounted yet", r.Name, version, v.State)
	}
	pool, err := m.usablePool(ctx, ns, ds.Spec.PoolRef, datadockv1alpha1.PoolPurposePublic)
	if err != nil {
		return entry{}, "", err
	}
	if ds.Spec.NamespaceSelector != nil {
		allowed, err := selection.MatchesNamespaceSelector(ds.Spec.NamespaceSelector, ns)
		if err != nil {
			return entry{}, "", denyWithReason(metrics.ReasonDatasetAccessDenied, "ClusterDataset %q: %v", ds.Name, err)
		}
		if !allowed {
			return entry{}, "", denyWithReason(metrics.ReasonDatasetAccessDenied, "ClusterDataset %q is not accessible in namespace %q", ds.Name, ns.Name)
		}
	}
	warn := ""
	if v.State == datadockv1alpha1.VersionStateDeprecated {
		warn = fmt.Sprintf("ClusterDataset %q version %q is deprecated", r.Name, version)
		metrics.WebhookDeprecatedMounts.WithLabelValues(r.Name, version).Inc()
	}
	subPath := ds.SubPath(version)
	if r.SubPath != "" {
		subPath = subPath + "/" + r.SubPath
	}
	env := naming.DatasetEnv(ds.Name)
	if r.DisableEnv {
		env = ""
	} else if r.EnvName != "" {
		env = r.EnvName
	}
	return entry{
		resolved: datadockv1alpha1.ResolvedMount{
			Kind: string(datadockv1alpha1.MountKindClusterDataset), Name: ds.Name, Version: version,
			Pool: pool.Name, SubPath: subPath, MountPath: r.MountPath,
		},
		env:        env,
		dataset:    ds.Name,
		datasetKey: string(datadockv1alpha1.MountKindClusterDataset) + "/" + ds.Name + "/" + r.SubPath,
		containers: r.ContainerNames,
	}, warn, nil
}

func (m *PodMutator) resolveTenantDataset(ctx context.Context, ns *corev1.Namespace, r datadockv1alpha1.MountRequest) (entry, string, error) {
	ds := &datadockv1alpha1.Dataset{}
	if err := m.Client.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: r.Name}, ds); err != nil {
		if apierrors.IsNotFound(err) {
			return entry{}, "", denyWithReason(metrics.ReasonDatasetNotFound, "Dataset %s/%s not found", ns.Name, r.Name)
		}
		return entry{}, "", err
	}
	version := r.Version
	if version == "" {
		version = ds.Spec.DefaultVersion
	}
	if version == "" {
		return entry{}, "", denyWithReason(metrics.ReasonVersionNotReady, "Dataset %s/%s has no defaultVersion; set version explicitly", ns.Name, r.Name)
	}
	v, ok := ds.FindVersion(version)
	if !ok {
		return entry{}, "", denyWithReason(metrics.ReasonVersionNotReady, "Dataset %s/%s has no version %q", ns.Name, r.Name, version)
	}
	if !v.Mountable() {
		return entry{}, "", denyWithReason(metrics.ReasonVersionNotReady, "Dataset %s/%s version %q is %s and cannot be mounted yet", ns.Name, r.Name, version, v.State)
	}
	pool, err := m.usablePool(ctx, ns, ds.Spec.PoolRef, datadockv1alpha1.PoolPurposeTenantManaged)
	if err != nil {
		return entry{}, "", err
	}
	warn := ""
	if v.State == datadockv1alpha1.VersionStateDeprecated {
		warn = fmt.Sprintf("Dataset %s/%s version %q is deprecated", ns.Name, r.Name, version)
		metrics.WebhookDeprecatedMounts.WithLabelValues(ns.Name+"/"+r.Name, version).Inc()
	}
	subPath := ds.SubPath(version)
	if r.SubPath != "" {
		subPath = subPath + "/" + r.SubPath
	}
	env := naming.DatasetEnv(ds.Name)
	if r.DisableEnv {
		env = ""
	} else if r.EnvName != "" {
		env = r.EnvName
	}
	return entry{
		resolved: datadockv1alpha1.ResolvedMount{
			Kind: string(datadockv1alpha1.MountKindDataset), Name: ds.Name, Version: version,
			Pool: pool.Name, SubPath: subPath, MountPath: r.MountPath,
		},
		env:        env,
		dataset:    ds.Name,
		datasetKey: string(datadockv1alpha1.MountKindDataset) + "/" + ds.Name + "/" + r.SubPath,
		containers: r.ContainerNames,
	}, warn, nil
}

func (m *PodMutator) resolveAllPools(ctx context.Context, ns *corev1.Namespace, r datadockv1alpha1.MountRequest) ([]entry, error) {
	pools := &datadockv1alpha1.ClusterDatasetPoolList{}
	if err := m.Client.List(ctx, pools); err != nil {
		return nil, err
	}
	slices.SortFunc(pools.Items, func(a, b datadockv1alpha1.ClusterDatasetPool) int { return strings.Compare(a.Name, b.Name) })
	var out []entry
	for i := range pools.Items {
		p := &pools.Items[i]
		if !p.DeletionTimestamp.IsZero() || p.EffectivePurpose() != datadockv1alpha1.PoolPurposePublic || !p.EffectiveAllowWholePoolMount() {
			continue
		}
		ok, err := m.selectsPool(p, ns)
		if err != nil || !ok {
			continue
		}
		mp := r.MountPath + "/" + p.Name
		env := naming.PoolEnv(p.Name)
		if r.DisableEnv {
			env = ""
		}
		out = append(out, entry{
			resolved:   datadockv1alpha1.ResolvedMount{Kind: "Pool", Pool: p.Name, MountPath: mp},
			env:        env,
			containers: r.ContainerNames,
		})
	}
	if len(out) == 0 {
		return nil, denyWithReason(metrics.ReasonPoolNotSelected, "no ClusterDatasetPool is available in namespace %q", ns.Name)
	}
	// The parent directory is exported once for discovery.
	if !r.DisableEnv {
		out = append(out, entry{
			resolved:   datadockv1alpha1.ResolvedMount{Kind: kindPoolRoot, MountPath: r.MountPath},
			env:        naming.DatasetsRootEnv,
			containers: r.ContainerNames,
		})
	}
	return out, nil
}

// usablePool returns the pool if pods in ns may mount it for wantPurpose.
func (m *PodMutator) usablePool(ctx context.Context, ns *corev1.Namespace, name string, wantPurpose datadockv1alpha1.PoolPurpose) (*datadockv1alpha1.ClusterDatasetPool, error) {
	pool := &datadockv1alpha1.ClusterDatasetPool{}
	if err := m.Client.Get(ctx, types.NamespacedName{Name: name}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, denyWithReason(metrics.ReasonPoolNotFound, "ClusterDatasetPool %q not found", name)
		}
		return nil, err
	}
	if pool.EffectivePurpose() != wantPurpose {
		return nil, denyWithReason(metrics.ReasonPoolNotSelected, "ClusterDatasetPool %q has purpose %s, expected %s", name, pool.EffectivePurpose(), wantPurpose)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return nil, denyWithReason(metrics.ReasonPoolNotSelected, "ClusterDatasetPool %q is being deleted", name)
	}
	ok, err := m.selectsPool(pool, ns)
	if err != nil {
		return nil, deny("ClusterDatasetPool %q: %v", name, err)
	}
	if !ok {
		return nil, denyWithReason(metrics.ReasonPoolNotSelected, "ClusterDatasetPool %q is not available in namespace %q (namespace does not match its namespaceSelector)", name, ns.Name)
	}
	return pool, nil
}

func (m *PodMutator) selectsPool(pool *datadockv1alpha1.ClusterDatasetPool, ns *corev1.Namespace) (bool, error) {
	if !selection.PoolAndNamespaceEligible(pool, ns, m.Excluded) {
		return false, nil
	}
	sel, err := m.selectors.Get(pool)
	if err != nil {
		return false, err
	}
	return selection.SelectsCompiled(pool, sel, ns, m.Excluded), nil
}

// checkConflicts rejects duplicate datasets, env names and overlapping paths
// in O(E * depth) time using an exact/ancestor path table.
func checkConflicts(entries []entry) error {
	if len(entries) <= 1 {
		return nil
	}
	datasets := make(map[string]struct{}, len(entries))
	envs := make(map[string]struct{}, len(entries))
	exactPaths := make(map[string]string, len(entries))
	ancestorPaths := make(map[string]string, len(entries))

	for _, e := range entries {
		if e.datasetKey != "" {
			if _, exists := datasets[e.datasetKey]; exists {
				return denyWithReason(metrics.ReasonPathConflict, "%s %q is requested more than once", e.resolved.Kind, e.dataset)
			}
			datasets[e.datasetKey] = struct{}{}
		}
		if e.env != "" {
			if _, exists := envs[e.env]; exists {
				return denyWithReason(metrics.ReasonPathConflict, "mounts produce the environment variable %s more than once", e.env)
			}
			envs[e.env] = struct{}{}
		}
		if e.resolved.Kind == kindPoolRoot {
			// Not a mount: only an environment variable for the parent directory.
			continue
		}
		mp := e.resolved.MountPath
		if prev, exists := exactPaths[mp]; exists {
			return denyWithReason(metrics.ReasonPathConflict, "mountPath %q overlaps %q", mp, prev)
		}
		if child, exists := ancestorPaths[mp]; exists {
			return denyWithReason(metrics.ReasonPathConflict, "mountPath %q overlaps %q", mp, child)
		}
		for dir := path.Dir(mp); dir != "/"; dir = path.Dir(dir) {
			if prev, exists := exactPaths[dir]; exists {
				return denyWithReason(metrics.ReasonPathConflict, "mountPath %q overlaps %q", mp, prev)
			}
		}
		exactPaths[mp] = mp
		for dir := path.Dir(mp); dir != "/"; dir = path.Dir(dir) {
			if _, exists := ancestorPaths[dir]; !exists {
				ancestorPaths[dir] = mp
			}
		}
	}
	return nil
}

// inject mutates the pod in place.
func inject(pod *corev1.Pod, entries []entry) error {
	poolOrder, injectedVols, injectedClaims := collectPoolVolumes(entries)
	if err := validateAndAppendPodVolumes(pod, poolOrder, injectedVols, injectedClaims); err != nil {
		return err
	}

	idx, err := indexPodContainers(pod, injectedVols)
	if err != nil {
		return err
	}

	resolved := make([]datadockv1alpha1.ResolvedMount, 0, len(entries))
	for _, e := range entries {
		if err := injectEntry(idx, e); err != nil {
			return err
		}
		if e.resolved.Kind != kindPoolRoot {
			resolved = append(resolved, e.resolved)
		}
	}

	data, err := json.Marshal(resolved)
	if err != nil {
		return err
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[datadockv1alpha1.AnnotationInjected] = "true"
	pod.Annotations[datadockv1alpha1.AnnotationResolved] = string(data)
	return nil
}

func collectPoolVolumes(entries []entry) ([]string, map[string]string, map[string]struct{}) {
	var poolOrder []string
	injectedVols := make(map[string]string)
	injectedClaims := make(map[string]struct{})
	for _, e := range entries {
		if e.resolved.Kind == kindPoolRoot {
			continue
		}
		name := naming.VolumeName(e.resolved.Pool)
		claim := naming.ClaimName(e.resolved.Pool)
		if _, seen := injectedVols[name]; !seen {
			injectedVols[name] = claim
			injectedClaims[claim] = struct{}{}
			poolOrder = append(poolOrder, e.resolved.Pool)
		}
	}
	return poolOrder, injectedVols, injectedClaims
}

func validateAndAppendPodVolumes(
	pod *corev1.Pod,
	poolOrder []string,
	injectedVols map[string]string,
	injectedClaims map[string]struct{},
) error {
	for _, v := range pod.Spec.Volumes {
		if _, conflict := injectedVols[v.Name]; conflict {
			return fmt.Errorf("pod already defines reserved datadock volume %q", v.Name)
		}
		if v.PersistentVolumeClaim == nil {
			continue
		}
		if _, conflict := injectedClaims[v.PersistentVolumeClaim.ClaimName]; conflict {
			return fmt.Errorf("pod already has a volume referencing datadock claim %q", v.PersistentVolumeClaim.ClaimName)
		}
		if strings.HasPrefix(v.PersistentVolumeClaim.ClaimName, naming.ClaimPrefix) && !v.PersistentVolumeClaim.ReadOnly {
			return fmt.Errorf("pod volume %q references datadock claim %q without readOnly=true", v.Name, v.PersistentVolumeClaim.ClaimName)
		}
	}
	for _, name := range poolOrder {
		pod.Spec.Volumes = append(pod.Spec.Volumes, corev1.Volume{
			Name: naming.VolumeName(name),
			VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
				ClaimName: naming.ClaimName(name), ReadOnly: true,
			}},
		})
	}
	return nil
}

type containerIndex struct {
	all               []*corev1.Container
	byName            map[string]*corev1.Container
	preExistingMounts map[*corev1.Container]int
	existingEnvs      map[*corev1.Container]map[string]struct{}
}

func indexPodContainers(pod *corev1.Pod, injectedVols map[string]string) (*containerIndex, error) {
	total := len(pod.Spec.Containers) + len(pod.Spec.InitContainers)
	idx := &containerIndex{
		all:               make([]*corev1.Container, 0, len(pod.Spec.Containers)),
		byName:            make(map[string]*corev1.Container, total),
		preExistingMounts: make(map[*corev1.Container]int, total),
		existingEnvs:      make(map[*corev1.Container]map[string]struct{}, total),
	}
	register := func(c *corev1.Container, regular bool) error {
		for _, vm := range c.VolumeMounts {
			if _, reserved := injectedVols[vm.Name]; reserved {
				return fmt.Errorf("container %q already mounts reserved datadock volume %q", c.Name, vm.Name)
			}
		}
		if regular {
			idx.all = append(idx.all, c)
		}
		idx.byName[c.Name] = c
		idx.preExistingMounts[c] = len(c.VolumeMounts)
		if len(c.Env) > 0 {
			envSet := make(map[string]struct{}, len(c.Env))
			for _, ev := range c.Env {
				envSet[ev.Name] = struct{}{}
			}
			idx.existingEnvs[c] = envSet
		}
		return nil
	}
	for i := range pod.Spec.Containers {
		if err := register(&pod.Spec.Containers[i], true); err != nil {
			return nil, err
		}
	}
	for i := range pod.Spec.InitContainers {
		if err := register(&pod.Spec.InitContainers[i], false); err != nil {
			return nil, err
		}
	}
	return idx, nil
}

func injectEntry(idx *containerIndex, e entry) error {
	var targets []*corev1.Container
	if len(e.containers) == 0 {
		targets = idx.all
	} else {
		targets = make([]*corev1.Container, 0, len(e.containers))
		for _, n := range e.containers {
			c, ok := idx.byName[n]
			if !ok {
				return fmt.Errorf("containerNames: container %q not found", n)
			}
			targets = append(targets, c)
		}
	}
	for _, c := range targets {
		if e.resolved.Kind != kindPoolRoot {
			for _, vm := range c.VolumeMounts[:idx.preExistingMounts[c]] {
				if mounts.Overlap(path.Clean(vm.MountPath), e.resolved.MountPath) {
					return fmt.Errorf("container %q already mounts %q, which overlaps %q", c.Name, vm.MountPath, e.resolved.MountPath)
				}
			}
			c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
				Name:      naming.VolumeName(e.resolved.Pool),
				MountPath: e.resolved.MountPath,
				SubPath:   e.resolved.SubPath,
				ReadOnly:  true,
			})
		}
		if e.env != "" {
			envSet := idx.existingEnvs[c]
			if _, exists := envSet[e.env]; !exists {
				if envSet == nil {
					envSet = make(map[string]struct{}, 4)
					idx.existingEnvs[c] = envSet
				}
				envSet[e.env] = struct{}{}
				c.Env = append(c.Env, corev1.EnvVar{Name: e.env, Value: e.resolved.MountPath})
			}
		}
	}
	return nil
}
