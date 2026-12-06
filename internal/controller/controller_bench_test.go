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
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/projector"
	"github.com/scclabs/datadock/internal/selection"
)

func benchScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = datadockv1alpha1.AddToScheme(s)
	return s
}

func buildPoolObjects(n int, extraPools int) (*datadockv1alpha1.ClusterDatasetPool, []client.Object) {
	pool := &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "pub-0",
			UID:        "pool-uid-0",
			Generation: 1,
			Finalizers: []string{datadockv1alpha1.FinalizerPoolProtection},
		},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"tenant": "true"}},
			Capacity:          resource.MustParse("100Ti"),
			MountOptions:      []string{"vers=3"},
			Source: datadockv1alpha1.PoolVolumeSource{
				NFS: &datadockv1alpha1.NFSPoolSource{Server: "10.0.0.10", Path: "/public/published"},
			},
		},
	}

	objs := make([]client.Object, 0, 1+n*3+extraPools)
	objs = append(objs, pool)
	for i := range n {
		nsName := fmt.Sprintf("ns-%05d", i)
		ns := &corev1.Namespace{
			ObjectMeta: metav1.ObjectMeta{
				Name:   nsName,
				Labels: map[string]string{"tenant": "true"},
			},
		}
		proj := projector.ForPool(pool, nsName)
		pv := proj.PersistentVolume()
		pvc := proj.PersistentVolumeClaim()
		pvc.UID = types.UID(fmt.Sprintf("pvc-uid-%d", i))
		pvc.Status.Phase = corev1.ClaimBound
		pv.Spec.ClaimRef.UID = pvc.UID
		pv.Status.Phase = corev1.VolumeBound
		objs = append(objs, ns, pv, pvc)
	}
	// Add objects belonging to other pools to simulate multi-pool clusters.
	for p := 1; p <= extraPools; p++ {
		otherPool := &datadockv1alpha1.ClusterDatasetPool{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pub-%d", p), UID: types.UID(fmt.Sprintf("pool-uid-%d", p))},
			Spec:       pool.Spec,
		}
		objs = append(objs, otherPool)
		for i := range min(n, 200) {
			nsName := fmt.Sprintf("ns-%05d", i)
			proj := projector.ForPool(otherPool, nsName)
			pv := proj.PersistentVolume()
			pvc := proj.PersistentVolumeClaim()
			pvc.UID = types.UID(fmt.Sprintf("other-pvc-uid-%d-%d", p, i))
			pvc.Status.Phase = corev1.ClaimBound
			pv.Spec.ClaimRef.UID = pvc.UID
			objs = append(objs, pv, pvc)
		}
	}
	return pool, objs
}

func BenchmarkPoolReconcile_SteadyState(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			pool, objs := buildPoolObjects(n, 5)
			c := fake.NewClientBuilder().
				WithScheme(benchScheme()).
				WithObjects(objs...).
				WithIndex(&datadockv1alpha1.ClusterDataset{}, PoolRefIndex, PoolRefValue).
				WithIndex(&corev1.PersistentVolume{}, PoolLabelIndex, PoolLabelValue).
				WithIndex(&corev1.PersistentVolumeClaim{}, PoolLabelIndex, PoolLabelValue).
				WithStatusSubresource(pool).
				Build()
			r := &ClusterDatasetPoolReconciler{
				Client:   c,
				Scheme:   benchScheme(),
				Recorder: &events.FakeRecorder{},
				Excluded: selection.NewExcluded([]string{"kube-system"}),
			}
			ctx := context.Background()
			req := ctrl.Request{NamespacedName: types.NamespacedName{Name: pool.Name}}
			// Warm initial status so steady-state reconciles test steady-state work.
			if _, err := r.Reconcile(ctx, req); err != nil {
				b.Fatalf("warmup reconcile: %v", err)
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.Reconcile(ctx, req); err != nil {
					b.Fatalf("reconcile: %v", err)
				}
			}
		})
	}
}

func BenchmarkCleanupOrphans_SteadyState(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			pool, objs := buildPoolObjects(n, 0)
			c := fake.NewClientBuilder().
				WithScheme(benchScheme()).
				WithObjects(objs...).
				WithIndex(&corev1.PersistentVolume{}, PoolLabelIndex, PoolLabelValue).
				WithIndex(&corev1.PersistentVolumeClaim{}, PoolLabelIndex, PoolLabelValue).
				Build()
			r := &ClusterDatasetPoolReconciler{
				Client:   c,
				Scheme:   benchScheme(),
				Recorder: &events.FakeRecorder{},
			}
			desired := make([]string, n)
			for i := range n {
				desired[i] = fmt.Sprintf("ns-%05d", i)
			}
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if _, err := r.cleanupOrphans(ctx, pool.Name, desired); err != nil {
					b.Fatalf("cleanupOrphans: %v", err)
				}
			}
		})
	}
}
