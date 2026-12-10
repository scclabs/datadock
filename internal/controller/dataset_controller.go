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

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/metrics"
)

// DatasetReconciler resolves the TenantManaged pool of a namespace-scoped
// Dataset and summarizes its versions.
type DatasetReconciler struct {
	client.Client
	Scheme                  *runtime.Scheme
	MaxConcurrentReconciles int
}

// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=datasets,verbs=get;list;watch
// +kubebuilder:rbac:groups=datadock.scclabs.dev,resources=datasets/status,verbs=get;patch

// Reconcile updates the status of one Dataset.
func (r *DatasetReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	ds := &datadockv1alpha1.Dataset{}
	metricKey := "Dataset/" + req.Namespace + "/" + req.Name
	if err := r.Get(ctx, req.NamespacedName, ds); err != nil {
		if apierrors.IsNotFound(err) {
			metrics.DeleteDatasetVersions(metricKey)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}
	oldStatus := *ds.Status.DeepCopy()

	ready := summarizeDatasetVersions(metricKey, ds.Spec.PoolRef, ds.Spec.Versions)
	ds.Status.ReadyVersions = ready
	ds.Status.ObservedGeneration = ds.Generation

	poolCond, readyCond, err := evaluateDatasetConditions(
		ctx, r.Client, ds.Spec.PoolRef, datadockv1alpha1.PoolPurposeTenantManaged,
		"PoolNotTenantManaged", ds.Generation, ready,
	)
	if err != nil {
		return ctrl.Result{}, err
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
func (r *DatasetReconciler) SetupWithManager(mgr ctrl.Manager) error {
	byPool := handler.EnqueueRequestsFromMapFunc(func(ctx context.Context, obj client.Object) []reconcile.Request {
		list := &datadockv1alpha1.DatasetList{}
		if err := mgr.GetClient().List(ctx, list, client.MatchingFields{PoolRefIndex: obj.GetName()}); err != nil {
			logf.FromContext(ctx).Error(err, "Failed to list Datasets")
			return nil
		}
		reqs := make([]reconcile.Request, 0, len(list.Items))
		for _, d := range list.Items {
			reqs = append(reqs, reconcile.Request{NamespacedName: types.NamespacedName{Namespace: d.Namespace, Name: d.Name}})
		}
		return reqs
	})

	concurrency := r.MaxConcurrentReconciles
	if concurrency <= 0 {
		concurrency = defaultDatasetConcurrency
	}

	return ctrl.NewControllerManagedBy(mgr).
		For(&datadockv1alpha1.Dataset{}, builder.WithPredicates(specOrDeletePredicate())).
		Watches(&datadockv1alpha1.ClusterDatasetPool{}, byPool, builder.WithPredicates(poolRelevantToDatasetPredicate())).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: concurrency}).
		Named("dataset").
		Complete(r)
}
