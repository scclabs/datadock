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

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/metrics"
)

const defaultDatasetConcurrency = 8

// ClusterDatasetReconciler resolves the pool of a dataset and summarizes its versions.
type ClusterDatasetReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=clusterdatasets,verbs=get;list;watch
// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=clusterdatasets/status,verbs=get;patch

// Reconcile updates the status of one ClusterDataset.
func (r *ClusterDatasetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ds := &datadockv1alpha1.ClusterDataset{}
	metricKey := "ClusterDataset/" + req.Name
	if err := r.Get(ctx, req.NamespacedName, ds); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteDatasetVersions(metricKey)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	oldStatus := *ds.Status.DeepCopy()

	var ready int32
	stateCounts := make(map[string]int, 3)
	for _, v := range ds.Spec.Versions {
		state := string(v.State)
		if state == "" {
			state = string(datadockv1alpha1.VersionStatePreparing)
		}
		stateCounts[state]++
		if v.Mountable() {
			ready++
		}
	}
	metrics.ObserveDatasetVersions(metricKey, ds.Spec.PoolRef, stateCounts)
	ds.Status.ReadyVersions = ready
	ds.Status.ObservedGeneration = ds.Generation

	poolCond := metav1.Condition{Type: datadockv1alpha1.DatasetConditionPoolResolved, ObservedGeneration: ds.Generation}
	pool := &datadockv1alpha1.ClusterDatasetPool{}
	err := r.Get(ctx, types.NamespacedName{Name: ds.Spec.PoolRef}, pool)
	switch {
	case apierrors.IsNotFound(err):
		poolCond.Status, poolCond.Reason = metav1.ConditionFalse, "PoolNotFound"
		poolCond.Message = fmt.Sprintf("ClusterDatasetPool %q not found", ds.Spec.PoolRef)
	case err != nil:
		return ctrl.Result{}, err
	case pool.EffectivePurpose() != datadockv1alpha1.PoolPurposePublic:
		poolCond.Status, poolCond.Reason = metav1.ConditionFalse, "PoolNotPublic"
		poolCond.Message = fmt.Sprintf("ClusterDatasetPool %q has purpose %s", pool.Name, pool.EffectivePurpose())
	case !pool.DeletionTimestamp.IsZero():
		poolCond.Status, poolCond.Reason = metav1.ConditionFalse, "PoolDeleting"
		poolCond.Message = fmt.Sprintf("ClusterDatasetPool %q is being deleted", pool.Name)
	default:
		poolCond.Status, poolCond.Reason, poolCond.Message = metav1.ConditionTrue, "Resolved", ""
	}

	readyCond := metav1.Condition{Type: datadockv1alpha1.DatasetConditionReady, ObservedGeneration: ds.Generation}
	switch {
	case poolCond.Status != metav1.ConditionTrue:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, poolCond.Reason, poolCond.Message
	case ready == 0:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, "NoReadyVersion", "no version is Ready or Deprecated"
	default:
		readyCond.Status, readyCond.Reason = metav1.ConditionTrue, "Ready"
		readyCond.Message = fmt.Sprintf("%d mountable version(s)", ready)
	}
	meta.SetStatusCondition(&ds.Status.Conditions, poolCond)
	meta.SetStatusCondition(&ds.Status.Conditions, readyCond)

	if equality.Semantic.DeepEqual(oldStatus, ds.Status) {
		return ctrl.Result{}, nil
	}
	base := ds.DeepCopy()
	base.Status = oldStatus
	return ctrl.Result{}, r.Status().Patch(ctx, ds, client.MergeFrom(base))
}

// SetupWithManager sets up the controller with the Manager.
func (r *ClusterDatasetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byPool := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		list := &datadockv1alpha1.ClusterDatasetList{}
		if err := mgr.GetClient().List(ctx, list, client.MatchingFields{PoolRefIndex: obj.GetName()}); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to list ClusterDatasets")
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(list.Items))
		for _, d := range list.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Name: d.Name}})
		}
		return reqs
	})

	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = defaultDatasetConcurrency
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&datadockv1alpha1.ClusterDataset{}, builder.WithPredicates(specOrDeletePredicate())).
		Watches(&datadockv1alpha1.ClusterDatasetPool{}, byPool, builder.WithPredicates(poolRelevantToDatasetPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: concurrency}).
		Named("clusterdataset").
		Complete(r)
}

func poolRelevantToDatasetPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldPool, ok1 := e.ObjectOld.(*datadockv1alpha1.ClusterDatasetPool)
			newPool, ok2 := e.ObjectNew.(*datadockv1alpha1.ClusterDatasetPool)
			if !ok1 || !ok2 {
				return true
			}
			return oldPool.EffectivePurpose() != newPool.EffectivePurpose() ||
				oldPool.DeletionTimestamp.IsZero() != newPool.DeletionTimestamp.IsZero()
		},
	}
}

// PoolLabelValue extracts the pool label for field indexing.
func PoolLabelValue(obj client.Object) []string {
	if p := obj.GetLabels()[datadockv1alpha1.LabelPool]; p != "" {
		return []string{p}
	}
	return nil
}

// PoolRefValue extracts spec.poolRef for field indexing.
func PoolRefValue(obj client.Object) []string {
	switch d := obj.(type) {
	case *datadockv1alpha1.ClusterDataset:
		return []string{d.Spec.PoolRef}
	case *datadockv1alpha1.Dataset:
		return []string{d.Spec.PoolRef}
	default:
		return nil
	}
}

// IndexPoolRef registers the controller field indexes (ClusterDataset and Dataset
// spec.poolRef, and managed PV/PVC pool label indexes).
func IndexPoolRef(ctx context.Context, mgr ctrl.Manager) error {
	if err := mgr.GetFieldIndexer().IndexField(ctx, &datadockv1alpha1.ClusterDataset{}, PoolRefIndex, PoolRefValue); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &datadockv1alpha1.Dataset{}, PoolRefIndex, PoolRefValue); err != nil {
		return err
	}
	if err := mgr.GetFieldIndexer().IndexField(ctx, &corev1.PersistentVolume{}, PoolLabelIndex, PoolLabelValue); err != nil {
		return err
	}
	return mgr.GetFieldIndexer().IndexField(ctx, &corev1.PersistentVolumeClaim{}, PoolLabelIndex, PoolLabelValue)
}
