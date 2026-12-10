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

package controller

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"sync"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/recorder"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/metrics"
	"github.com/scclabs/datadock/internal/naming"
	"github.com/scclabs/datadock/internal/projector"
	"github.com/scclabs/datadock/internal/selection"
)

const (
	// PoolRefIndex indexes ClusterDatasets and Datasets by spec.poolRef.
	PoolRefIndex = "spec.poolRef"
	// PoolLabelIndex indexes managed shadow PVs and PVCs by datadock.scclabs.dev/pool.
	PoolLabelIndex = "metadata.labels.pool"

	maxFailedNamespaces    = 20
	defaultPoolConcurrency = 4
	maxProjectionWorkers   = 16
	reasonPaused           = "Paused"
	reasonActive           = "Active"
)

// ClusterDatasetPoolReconciler projects pools into namespaces as shadow PV/PVC pairs.
type ClusterDatasetPoolReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	Recorder                recorder.EventRecorder
	Excluded                selection.Excluded
	MaxConcurrentReconciles int
	selectors               selection.SelectorCache
}

// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=clusterdatasetpools,verbs=get;list;watch;patch
// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=clusterdatasetpools/status,verbs=get;patch
// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=clusterdatasetpools/finalizers,verbs=update
// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=clusterdatasets,verbs=get;list;watch
// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=datasets,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=namespaces,verbs=get;list;watch
// +kubebuilder:rbac:groups="",resources=persistentvolumes,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=get;list;watch;create;patch;delete
// +kubebuilder:rbac:groups=events.k8s.io,resources=events,verbs=create;patch

// Reconcile converges the shadow volumes of one pool.
func (r *ClusterDatasetPoolReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	pool := &datadockv1alpha1.ClusterDatasetPool{}
	if err := r.Get(ctx, req.NamespacedName, pool); err != nil {
		if apierrors.IsNotFound(err) {
			// The pool is gone; remove anything still labelled with it.
			metrics.DeletePoolMetrics(req.Name)
			_, err := r.cleanupOrphans(ctx, req.Name, nil)
			return ctrl.Result{}, err
		}
		return ctrl.Result{}, err
	}

	if !pool.DeletionTimestamp.IsZero() {
		return r.reconcileDelete(ctx, pool)
	}

	if !controllerutil.ContainsFinalizer(pool, datadockv1alpha1.FinalizerPoolProtection) {
		patch := client.MergeFrom(pool.DeepCopy())
		controllerutil.AddFinalizer(pool, datadockv1alpha1.FinalizerPoolProtection)
		if err := r.Patch(ctx, pool, patch); err != nil {
			return ctrl.Result{}, err
		}
	}

	if pool.Spec.Paused {
		return ctrl.Result{}, r.setStatus(ctx, pool, statusInput{
			projected: pool.Status.ProjectedNamespaces,
			paused:    true,
		})
	}

	desired, desiredSet, err := r.desiredNamespaces(ctx, pool)
	if err != nil {
		return ctrl.Result{}, r.setStatus(ctx, pool, statusInput{err: err})
	}

	pvcs, pvs, err := r.listPoolResources(ctx, pool.Name)
	if err != nil {
		return ctrl.Result{}, err
	}
	wantClaimName := naming.ClaimName(pool.Name)
	pvcByNS := make(map[string]*corev1.PersistentVolumeClaim, len(pvcs.Items))
	for i := range pvcs.Items {
		p := &pvcs.Items[i]
		if p.Name == wantClaimName {
			pvcByNS[p.Namespace] = p
		}
	}
	pvByName := make(map[string]*corev1.PersistentVolume, len(pvs.Items))
	for i := range pvs.Items {
		p := &pvs.Items[i]
		pvByName[p.Name] = p
	}

	in := r.projectAll(ctx, pool, desired, wantClaimName, pvcByNS, pvByName)

	if _, err := r.cleanupOrphansFromLists(ctx, wantClaimName, desiredSet, pvcs.Items, pvs.Items); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{}, r.setStatus(ctx, pool, in)
}

func (r *ClusterDatasetPoolReconciler) projectAll(
	ctx context.Context,
	pool *datadockv1alpha1.ClusterDatasetPool,
	desired []string,
	wantClaimName string,
	pvcByNS map[string]*corev1.PersistentVolumeClaim,
	pvByName map[string]*corev1.PersistentVolume,
) statusInput {
	log := logf.FromContext(ctx)
	wantMountOpts := projector.MountOptions(pool.Spec.MountOptions, !pool.Spec.DisableROMountOption)
	in := statusInput{}
	if len(desired) <= 1 {
		for _, ns := range desired {
			pvName := naming.PVName(pool.Name, ns)
			bound, err := r.ensureProjection(ctx, pool, ns, pvName, wantClaimName, wantMountOpts, pvByName[pvName], pvcByNS[ns])
			if err != nil {
				log.Error(err, "Failed to project pool", "namespace", ns)
				r.recordEvent(pool, corev1.EventTypeWarning, "ProjectionFailed", "Project", "namespace %s: %v", ns, err)
				in.failed = append(in.failed, ns)
				continue
			}
			if bound {
				in.projected++
			}
		}
		return in
	}

	workers := min(maxProjectionWorkers, len(desired))
	jobs := make(chan string, len(desired))
	for _, ns := range desired {
		jobs <- ns
	}
	close(jobs)

	var (
		mu sync.Mutex
		wg sync.WaitGroup
	)
	for range workers {
		wg.Go(func() {
			for ns := range jobs {
				pvName := naming.PVName(pool.Name, ns)
				bound, err := r.ensureProjection(ctx, pool, ns, pvName, wantClaimName, wantMountOpts, pvByName[pvName], pvcByNS[ns])
				if err != nil {
					log.Error(err, "Failed to project pool", "namespace", ns)
					r.recordEvent(pool, corev1.EventTypeWarning, "ProjectionFailed", "Project", "namespace %s: %v", ns, err)
					mu.Lock()
					in.failed = append(in.failed, ns)
					mu.Unlock()
					continue
				}
				if bound {
					mu.Lock()
					in.projected++
					mu.Unlock()
				}
			}
		})
	}
	wg.Wait()
	slices.Sort(in.failed)
	return in
}

func (r *ClusterDatasetPoolReconciler) recordEvent(obj runtime.Object, eventtype, reason, action, msgFmt string, args ...any) {
	if r.Recorder != nil {
		r.Recorder.Eventf(obj, nil, eventtype, reason, action, msgFmt, args...)
	}
}

// desiredNamespaces lists the namespaces the pool must be projected into.
func (r *ClusterDatasetPoolReconciler) desiredNamespaces(ctx context.Context, pool *datadockv1alpha1.ClusterDatasetPool) ([]string, map[string]struct{}, error) {
	purpose := pool.EffectivePurpose()
	if purpose != datadockv1alpha1.PoolPurposePublic && purpose != datadockv1alpha1.PoolPurposeTenantManaged {
		return nil, nil, nil
	}
	sel, err := r.selectors.Get(pool)
	if err != nil {
		return nil, nil, err
	}
	nsList := &corev1.NamespaceList{}
	if err := r.List(ctx, nsList, client.MatchingLabelsSelector{Selector: sel}); err != nil {
		return nil, nil, err
	}
	out := make([]string, 0, len(nsList.Items))
	set := make(map[string]struct{}, len(nsList.Items))
	for i := range nsList.Items {
		ns := &nsList.Items[i]
		if selection.PoolAndNamespaceEligible(pool, ns, r.Excluded) {
			out = append(out, ns.Name)
			set[ns.Name] = struct{}{}
		}
	}
	slices.Sort(out)
	return out, set, nil
}

func (r *ClusterDatasetPoolReconciler) listPoolResources(ctx context.Context, pool string) (*corev1.PersistentVolumeClaimList, *corev1.PersistentVolumeList, error) {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, client.MatchingFields{PoolLabelIndex: pool}); err != nil {
		return nil, nil, err
	}
	pvs := &corev1.PersistentVolumeList{}
	if err := r.List(ctx, pvs, client.MatchingFields{PoolLabelIndex: pool}); err != nil {
		return nil, nil, err
	}
	return pvcs, pvs, nil
}

// ensureProjection creates or repairs the shadow PV and PVC in ns and reports
// whether the claim is bound.
func (r *ClusterDatasetPoolReconciler) ensureProjection(
	ctx context.Context,
	pool *datadockv1alpha1.ClusterDatasetPool,
	ns, wantPVName, wantClaimName string,
	wantMountOpts []string,
	pv *corev1.PersistentVolume,
	pvc *corev1.PersistentVolumeClaim,
) (bool, error) {
	pvcExists := pvc != nil

	// PV first: it is pre-bound to the claim by name.
	if pv == nil {
		proj := projector.ForPool(pool, ns)
		if err := r.Create(ctx, proj.PersistentVolume()); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("PersistentVolume %s exists and is not managed by datadock", wantPVName)
			}
			return false, err
		}
	} else if err := r.repairPV(ctx, pool, ns, wantClaimName, wantMountOpts, pv, pvc, pvcExists); err != nil {
		return false, err
	}

	if !pvcExists {
		proj := projector.ForPool(pool, ns)
		if err := r.Create(ctx, proj.PersistentVolumeClaim()); err != nil {
			if apierrors.IsAlreadyExists(err) {
				return false, fmt.Errorf("PersistentVolumeClaim %s/%s exists and is not managed by datadock", ns, wantClaimName)
			}
			return false, err
		}
		return false, nil
	}
	if pvc.Labels[datadockv1alpha1.LabelManaged] != datadockv1alpha1.LabelManagedValue {
		return false, fmt.Errorf("PersistentVolumeClaim %s/%s exists and is not managed by datadock", ns, pvc.Name)
	}
	if !pvc.DeletionTimestamp.IsZero() {
		// Still in use by pods; it is recreated once it is gone.
		return false, nil
	}
	if pvc.Spec.VolumeName != wantPVName {
		return false, fmt.Errorf("PersistentVolumeClaim %s/%s is bound to %q, expected %q", ns, pvc.Name, pvc.Spec.VolumeName, wantPVName)
	}
	if !isReadOnlyMany(pvc.Spec.AccessModes) {
		return false, fmt.Errorf("PersistentVolumeClaim %s/%s has unexpected accessModes %v", ns, pvc.Name, pvc.Spec.AccessModes)
	}
	wantLabels := expectedLabels(pool, ns)
	wantAnns := expectedAnnotations(pool)
	labelsChanged := !maps.Equal(pvc.Labels, wantLabels)
	annsChanged := !hasExpectedAnnotations(pvc.Annotations, wantAnns)
	if labelsChanged || annsChanged {
		patch := client.MergeFrom(pvc.DeepCopy())
		if labelsChanged {
			pvc.Labels = wantLabels
		}
		if annsChanged {
			pvc.Annotations = mergeAnnotations(pvc.Annotations, wantAnns)
		}
		if err := r.Patch(ctx, pvc, patch); err != nil {
			return false, err
		}
	}
	return pvc.Status.Phase == corev1.ClaimBound, nil
}

// repairPV fixes drift on mutable fields and re-arms a Released PV whose
// claim was deleted, so a recreated claim can bind again.
func (r *ClusterDatasetPoolReconciler) repairPV(
	ctx context.Context,
	pool *datadockv1alpha1.ClusterDatasetPool,
	ns, wantClaimName string,
	wantMountOpts []string,
	pv *corev1.PersistentVolume,
	pvc *corev1.PersistentVolumeClaim,
	pvcExists bool,
) error {
	if pv.Labels[datadockv1alpha1.LabelManaged] != datadockv1alpha1.LabelManagedValue {
		return fmt.Errorf("PersistentVolume %s exists and is not managed by datadock", pv.Name)
	}
	if !samePoolVolumeSource(pool, ns, &pv.Spec.PersistentVolumeSource) {
		return fmt.Errorf("PersistentVolume %s has a different source; delete it to let datadock recreate it", pv.Name)
	}
	if !pv.DeletionTimestamp.IsZero() {
		return fmt.Errorf("PersistentVolume %s is being deleted", pv.Name)
	}

	wantLabels := expectedLabels(pool, ns)
	wantAnns := expectedAnnotations(pool)
	labelsChanged := !maps.Equal(pv.Labels, wantLabels)
	annsChanged := !hasExpectedAnnotations(pv.Annotations, wantAnns)
	mountOptsChanged := !slices.Equal(pv.Spec.MountOptions, wantMountOpts)
	reclaimChanged := pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain
	accessModesChanged := !isReadOnlyMany(pv.Spec.AccessModes)

	ref := pv.Spec.ClaimRef
	refMismatch := ref == nil || ref.Namespace != ns || ref.Name != wantClaimName
	refStaleUID := !refMismatch && ref.UID != "" && (!pvcExists || pvc.UID != ref.UID)

	if !labelsChanged && !annsChanged && !mountOptsChanged && !reclaimChanged && !accessModesChanged && !refMismatch && !refStaleUID {
		return nil
	}

	patch := client.MergeFrom(pv.DeepCopy())
	if labelsChanged {
		pv.Labels = wantLabels
	}
	if annsChanged {
		pv.Annotations = mergeAnnotations(pv.Annotations, wantAnns)
	}
	if mountOptsChanged {
		pv.Spec.MountOptions = slices.Clone(wantMountOpts)
	}
	if reclaimChanged {
		pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimRetain
	}
	if accessModesChanged {
		pv.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}
	}
	if refMismatch {
		pv.Spec.ClaimRef = &corev1.ObjectReference{
			APIVersion: "v1",
			Kind:       "PersistentVolumeClaim",
			Namespace:  ns,
			Name:       wantClaimName,
		}
	} else if refStaleUID {
		// Released: the old claim is gone. Keep namespace/name so no other
		// claim can grab the volume, drop the stale UID so the new one binds.
		pv.Spec.ClaimRef.UID = ""
		pv.Spec.ClaimRef.ResourceVersion = ""
	}
	if err := r.Patch(ctx, pv, patch); err != nil {
		return err
	}
	if refStaleUID {
		r.recordEvent(pool, corev1.EventTypeNormal, "PVRebound", "Repair",
			"Re-armed Released PersistentVolume %s for namespace %s", pv.Name, ns)
	} else {
		r.recordEvent(pool, corev1.EventTypeNormal, "PVDriftRepaired", "Repair",
			"Repaired spec or label drift on PersistentVolume %s for namespace %s", pv.Name, ns)
	}
	return nil
}

func isReadOnlyMany(modes []corev1.PersistentVolumeAccessMode) bool {
	return len(modes) == 1 && modes[0] == corev1.ReadOnlyMany
}

func expectedLabels(pool *datadockv1alpha1.ClusterDatasetPool, ns string) map[string]string {
	out := make(map[string]string, 3)
	if pool.Spec.VolumeMetadata != nil {
		maps.Copy(out, pool.Spec.VolumeMetadata.Labels)
	}
	out[datadockv1alpha1.LabelManaged] = datadockv1alpha1.LabelManagedValue
	out[datadockv1alpha1.LabelPool] = pool.Name
	out[datadockv1alpha1.LabelTargetNS] = ns
	return out
}

func expectedAnnotations(pool *datadockv1alpha1.ClusterDatasetPool) map[string]string {
	if pool.Spec.VolumeMetadata == nil || len(pool.Spec.VolumeMetadata.Annotations) == 0 {
		return nil
	}
	return pool.Spec.VolumeMetadata.Annotations
}

func hasExpectedAnnotations(existing, want map[string]string) bool {
	for k, v := range want {
		if existing[k] != v {
			return false
		}
	}
	return true
}

func mergeAnnotations(existing, want map[string]string) map[string]string {
	out := make(map[string]string, len(existing)+len(want))
	maps.Copy(out, existing)
	maps.Copy(out, want)
	return out
}

func samePoolVolumeSource(pool *datadockv1alpha1.ClusterDatasetPool, ns string, src *corev1.PersistentVolumeSource) bool {
	want := projector.ForPool(pool, ns).Source
	if want.NFS != nil {
		return src.NFS != nil && src.NFS.Server == want.NFS.Server && src.NFS.Path == want.NFS.Path && src.NFS.ReadOnly
	}
	if want.CSI != nil {
		if src.CSI == nil || !src.CSI.ReadOnly || src.CSI.Driver != want.CSI.Driver || src.CSI.FSType != want.CSI.FSType {
			return false
		}
		if src.CSI.VolumeHandle != want.CSI.VolumeHandle {
			return false
		}
		if !maps.Equal(src.CSI.VolumeAttributes, want.CSI.VolumeAttributes) {
			return false
		}
		return equality.Semantic.DeepEqual(src.CSI.NodePublishSecretRef, want.CSI.NodePublishSecretRef) &&
			equality.Semantic.DeepEqual(src.CSI.NodeStageSecretRef, want.CSI.NodeStageSecretRef)
	}
	return false
}

// cleanupOrphans deletes managed claims outside the desired namespaces and
// then the volumes whose claims are gone.
func (r *ClusterDatasetPoolReconciler) cleanupOrphans(ctx context.Context, pool string, desired []string) (int, error) {
	pvcs, pvs, err := r.listPoolResources(ctx, pool)
	if err != nil {
		return 0, err
	}
	var desiredSet map[string]struct{}
	if len(desired) > 0 {
		desiredSet = make(map[string]struct{}, len(desired))
		for _, ns := range desired {
			desiredSet[ns] = struct{}{}
		}
	}
	return r.cleanupOrphansFromLists(ctx, naming.ClaimName(pool), desiredSet, pvcs.Items, pvs.Items)
}

func (r *ClusterDatasetPoolReconciler) cleanupOrphansFromLists(
	ctx context.Context,
	wantClaimName string,
	desiredSet map[string]struct{},
	pvcs []corev1.PersistentVolumeClaim,
	pvs []corev1.PersistentVolume,
) (int, error) {
	log := logf.FromContext(ctx)
	var remaining map[string]struct{}
	remainingCount := 0

	for i := range pvcs {
		pvc := &pvcs[i]
		if pvc.Name != wantClaimName {
			continue
		}
		if _, ok := desiredSet[pvc.Namespace]; ok {
			continue
		}
		if remaining == nil {
			remaining = make(map[string]struct{})
		}
		remaining[pvc.Namespace] = struct{}{}
		remainingCount++
		if !pvc.DeletionTimestamp.IsZero() {
			continue
		}
		// pvc-protection keeps the claim until no pod uses it.
		if err := r.Delete(ctx, pvc); client.IgnoreNotFound(err) != nil {
			return 0, err
		}
		log.Info("Deleted shadow PersistentVolumeClaim", "namespace", pvc.Namespace, "name", pvc.Name)
	}

	for i := range pvs {
		pv := &pvs[i]
		ns := pv.Labels[datadockv1alpha1.LabelTargetNS]
		if _, ok := desiredSet[ns]; ok {
			continue
		}
		if _, ok := remaining[ns]; ok || !pv.DeletionTimestamp.IsZero() {
			continue
		}
		if err := r.Delete(ctx, pv); client.IgnoreNotFound(err) != nil {
			return 0, err
		}
		log.Info("Deleted shadow PersistentVolume", "name", pv.Name)
	}
	return remainingCount, nil
}

func (r *ClusterDatasetPoolReconciler) reconcileDelete(ctx context.Context, pool *datadockv1alpha1.ClusterDatasetPool) (ctrl.Result, error) {
	if !controllerutil.ContainsFinalizer(pool, datadockv1alpha1.FinalizerPoolProtection) {
		return ctrl.Result{}, nil
	}

	datasets := &datadockv1alpha1.ClusterDatasetList{}
	if err := r.List(ctx, datasets, client.MatchingFields{PoolRefIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	tenantDatasets := &datadockv1alpha1.DatasetList{}
	if err := r.List(ctx, tenantDatasets, client.MatchingFields{PoolRefIndex: pool.Name}); err != nil {
		return ctrl.Result{}, err
	}
	if n := len(datasets.Items) + len(tenantDatasets.Items); n > 0 {
		names := make([]string, 0, n)
		for _, d := range datasets.Items {
			names = append(names, d.Name)
		}
		for _, d := range tenantDatasets.Items {
			names = append(names, d.Namespace+"/"+d.Name)
		}
		slices.Sort(names)
		msg := fmt.Sprintf("%d dataset(s) still reference the pool: %v", n, names)
		r.recordEvent(pool, corev1.EventTypeWarning, "DeletionBlocked", "Delete", "%s", msg)
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    datadockv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "DatasetsReferencePool",
			Message: msg,
		})
	}

	remainingCount, err := r.cleanupOrphans(ctx, pool.Name, nil)
	if err != nil {
		return ctrl.Result{}, err
	}
	if remainingCount > 0 {
		// Wait for claims held by running pods; the PVC watch requeues us.
		msg := fmt.Sprintf("waiting for %d shadow PersistentVolumeClaim(s) to be released", remainingCount)
		r.recordEvent(pool, corev1.EventTypeWarning, "DeletionBlocked", "Delete", "%s", msg)
		return ctrl.Result{}, r.patchConditions(ctx, pool, metav1.Condition{
			Type:    datadockv1alpha1.PoolConditionDeletionBlocked,
			Status:  metav1.ConditionTrue,
			Reason:  "ClaimsInUse",
			Message: msg,
		})
	}

	metrics.DeletePoolMetrics(pool.Name)
	patch := client.MergeFrom(pool.DeepCopy())
	controllerutil.RemoveFinalizer(pool, datadockv1alpha1.FinalizerPoolProtection)
	return ctrl.Result{}, r.Patch(ctx, pool, patch)
}

type statusInput struct {
	projected int32
	failed    []string
	paused    bool
	err       error
}

func (r *ClusterDatasetPoolReconciler) setStatus(ctx context.Context, pool *datadockv1alpha1.ClusterDatasetPool, in statusInput) error {
	oldStatus := *pool.Status.DeepCopy()
	pool.Status.ObservedGeneration = pool.Generation
	pool.Status.ProjectedNamespaces = in.projected
	failed := in.failed
	if len(failed) > maxFailedNamespaces {
		failed = failed[:maxFailedNamespaces]
	}
	pool.Status.FailedNamespaces = failed

	ready := metav1.Condition{Type: datadockv1alpha1.PoolConditionReady, ObservedGeneration: pool.Generation}
	degraded := metav1.Condition{Type: datadockv1alpha1.PoolConditionDegraded, ObservedGeneration: pool.Generation}
	pausedCond := metav1.Condition{Type: datadockv1alpha1.PoolConditionPaused, ObservedGeneration: pool.Generation}
	switch {
	case in.paused:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, reasonPaused, "reconciliation is paused by spec.paused"
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionFalse, reasonPaused, ""
		pausedCond.Status, pausedCond.Reason, pausedCond.Message = metav1.ConditionTrue, reasonPaused, "reconciliation is paused by spec.paused"
	case in.err != nil:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "InvalidSpec", in.err.Error()
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionTrue, "InvalidSpec", in.err.Error()
		pausedCond.Status, pausedCond.Reason, pausedCond.Message = metav1.ConditionFalse, reasonActive, ""
	case len(in.failed) > 0:
		msg := fmt.Sprintf("projection failed in %d namespace(s); see events", len(in.failed))
		ready.Status, ready.Reason, ready.Message = metav1.ConditionFalse, "ProjectionFailed", msg
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionTrue, "ProjectionFailed", msg
		pausedCond.Status, pausedCond.Reason, pausedCond.Message = metav1.ConditionFalse, reasonActive, ""
	default:
		ready.Status, ready.Reason, ready.Message = metav1.ConditionTrue, "Projected", "all selected namespaces are projected"
		degraded.Status, degraded.Reason, degraded.Message = metav1.ConditionFalse, "Projected", ""
		pausedCond.Status, pausedCond.Reason, pausedCond.Message = metav1.ConditionFalse, reasonActive, ""
	}
	meta.SetStatusCondition(&pool.Status.Conditions, ready)
	meta.SetStatusCondition(&pool.Status.Conditions, degraded)
	if in.paused {
		meta.SetStatusCondition(&pool.Status.Conditions, pausedCond)
	} else {
		meta.RemoveStatusCondition(&pool.Status.Conditions, datadockv1alpha1.PoolConditionPaused)
	}
	meta.RemoveStatusCondition(&pool.Status.Conditions, datadockv1alpha1.PoolConditionDeletionBlocked)

	metrics.ObservePoolStatus(pool.Name, int(in.projected), len(in.failed), ready.Status == metav1.ConditionTrue)

	if equality.Semantic.DeepEqual(oldStatus, pool.Status) {
		return in.err
	}
	base := pool.DeepCopy()
	base.Status = oldStatus
	if err := r.Status().Patch(ctx, pool, client.MergeFrom(base)); err != nil {
		return err
	}
	return in.err
}

func (r *ClusterDatasetPoolReconciler) patchConditions(ctx context.Context, pool *datadockv1alpha1.ClusterDatasetPool, c metav1.Condition) error {
	oldStatus := *pool.Status.DeepCopy()
	c.ObservedGeneration = pool.Generation
	meta.SetStatusCondition(&pool.Status.Conditions, c)
	if equality.Semantic.DeepEqual(oldStatus, pool.Status) {
		return nil
	}
	base := pool.DeepCopy()
	base.Status = oldStatus
	return r.Status().Patch(ctx, pool, client.MergeFrom(base))
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterDatasetPoolReconciler) SetupWithManager(mgr ctrl.Manager) error {
	enqueueMatchingPools := func(ctx context.Context, q workqueue.TypedRateLimitingInterface[reconcile.Request], nss ...*corev1.Namespace) {
		pools := &datadockv1alpha1.ClusterDatasetPoolList{}
		if err := mgr.GetClient().List(ctx, pools); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to list ClusterDatasetPools")
			return
		}
		for i := range pools.Items {
			p := &pools.Items[i]
			sel, err := r.selectors.Get(p)
			if err != nil {
				continue
			}
			for _, ns := range nss {
				if ns == nil {
					continue
				}
				if sel.Matches(selection.NamespaceLabels(ns)) {
					q.Add(reconcile.Request{NamespacedName: types.NamespacedName{Name: p.Name}})
					break
				}
			}
		}
	}
	matchingPoolsHandler := handler.Funcs{
		CreateFunc: func(ctx context.Context, e event.CreateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ns, ok := e.Object.(*corev1.Namespace); ok {
				enqueueMatchingPools(ctx, q, ns)
			}
		},
		UpdateFunc: func(ctx context.Context, e event.UpdateEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			oldNS, _ := e.ObjectOld.(*corev1.Namespace)
			newNS, _ := e.ObjectNew.(*corev1.Namespace)
			enqueueMatchingPools(ctx, q, oldNS, newNS)
		},
		DeleteFunc: func(ctx context.Context, e event.DeleteEvent, q workqueue.TypedRateLimitingInterface[reconcile.Request]) {
			if ns, ok := e.Object.(*corev1.Namespace); ok {
				enqueueMatchingPools(ctx, q, ns)
			}
		},
	}
	byPoolLabel := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		if p := obj.GetLabels()[datadockv1alpha1.LabelPool]; p != "" {
			return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: p}}}
		}
		return nil
	})
	byPoolRef := handler.EnqueueRequestsFromMapFunc(func(_ context.Context, obj client.Object) []reconcile.Request {
		switch d := obj.(type) {
		case *datadockv1alpha1.ClusterDataset:
			if d.Spec.PoolRef != "" {
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: d.Spec.PoolRef}}}
			}
		case *datadockv1alpha1.Dataset:
			if d.Spec.PoolRef != "" {
				return []reconcile.Request{{NamespacedName: types.NamespacedName{Name: d.Spec.PoolRef}}}
			}
		}
		return nil
	})

	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = defaultPoolConcurrency
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&datadockv1alpha1.ClusterDatasetPool{}, builder.WithPredicates(specOrDeletePredicate())).
		Watches(&corev1.Namespace{}, matchingPoolsHandler, builder.WithPredicates(namespaceChanged(r.Excluded))).
		Watches(&corev1.PersistentVolume{}, byPoolLabel, builder.WithPredicates(managedPVPredicate())).
		Watches(&corev1.PersistentVolumeClaim{}, byPoolLabel, builder.WithPredicates(managedPVCPredicate())).
		Watches(&datadockv1alpha1.ClusterDataset{}, byPoolRef, builder.WithPredicates(deleteOnlyPredicate())).
		Watches(&datadockv1alpha1.Dataset{}, byPoolRef, builder.WithPredicates(deleteOnlyPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: concurrency}).
		Named("clusterdatasetpool").
		Complete(r)
}

// specOrDeletePredicate ignores self-triggered status updates while keeping
// spec/generation, deletion, and finalizer changes.
func specOrDeletePredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			return e.ObjectOld.GetGeneration() != e.ObjectNew.GetGeneration() ||
				e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero() ||
				!slices.Equal(e.ObjectOld.GetFinalizers(), e.ObjectNew.GetFinalizers())
		},
	}
}

// namespaceChanged only passes non-excluded namespace events that can change selection.
func namespaceChanged(excluded selection.Excluded) predicate.Predicate {
	notExcluded := func(obj client.Object) bool {
		return !excluded.Has(obj.GetName())
	}
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return notExcluded(e.Object) },
		DeleteFunc: func(e event.DeleteEvent) bool { return notExcluded(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			return notExcluded(e.ObjectNew) &&
				(!maps.Equal(e.ObjectOld.GetLabels(), e.ObjectNew.GetLabels()) ||
					e.ObjectOld.GetDeletionTimestamp().IsZero() != e.ObjectNew.GetDeletionTimestamp().IsZero())
		},
	}
}

func isManaged(obj client.Object) bool {
	return obj.GetLabels()[datadockv1alpha1.LabelManaged] == datadockv1alpha1.LabelManagedValue
}

func managedPVPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool { return isManaged(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isManaged(e.ObjectNew) && !isManaged(e.ObjectOld) {
				return false
			}
			oldPV, ok1 := e.ObjectOld.(*corev1.PersistentVolume)
			newPV, ok2 := e.ObjectNew.(*corev1.PersistentVolume)
			if !ok1 || !ok2 {
				return true
			}
			return oldPV.Status.Phase != newPV.Status.Phase ||
				oldPV.DeletionTimestamp.IsZero() != newPV.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldPV.Labels, newPV.Labels) ||
				!slices.Equal(oldPV.Spec.MountOptions, newPV.Spec.MountOptions) ||
				!slices.Equal(oldPV.Spec.AccessModes, newPV.Spec.AccessModes) ||
				oldPV.Spec.PersistentVolumeReclaimPolicy != newPV.Spec.PersistentVolumeReclaimPolicy ||
				!equality.Semantic.DeepEqual(oldPV.Spec.ClaimRef, newPV.Spec.ClaimRef)
		},
		GenericFunc: func(e event.GenericEvent) bool { return isManaged(e.Object) },
	}
}

func managedPVCPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc: func(e event.CreateEvent) bool { return false },
		DeleteFunc: func(e event.DeleteEvent) bool { return isManaged(e.Object) },
		UpdateFunc: func(e event.UpdateEvent) bool {
			if !isManaged(e.ObjectNew) && !isManaged(e.ObjectOld) {
				return false
			}
			oldPVC, ok1 := e.ObjectOld.(*corev1.PersistentVolumeClaim)
			newPVC, ok2 := e.ObjectNew.(*corev1.PersistentVolumeClaim)
			if !ok1 || !ok2 {
				return true
			}
			return oldPVC.Status.Phase != newPVC.Status.Phase ||
				oldPVC.DeletionTimestamp.IsZero() != newPVC.DeletionTimestamp.IsZero() ||
				!maps.Equal(oldPVC.Labels, newPVC.Labels) ||
				oldPVC.Spec.VolumeName != newPVC.Spec.VolumeName
		},
		GenericFunc: func(e event.GenericEvent) bool { return isManaged(e.Object) },
	}
}

func deleteOnlyPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(event.CreateEvent) bool { return false },
		UpdateFunc:  func(event.UpdateEvent) bool { return false },
		GenericFunc: func(event.GenericEvent) bool { return false },
		DeleteFunc:  func(event.DeleteEvent) bool { return true },
	}
}
