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

package v1

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/selection"
)

func benchWebhookScheme() *runtime.Scheme {
	s := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(s)
	_ = datadockv1alpha1.AddToScheme(s)
	return s
}

func buildWebhookObjects(numPools, numDatasets int) []client.Object {
	objs := make([]client.Object, 0, 1+numPools+numDatasets)
	objs = append(objs, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "tenant-0",
			Labels: map[string]string{"tenant": "true"},
		},
	})
	for i := range numPools {
		objs = append(objs, &datadockv1alpha1.ClusterDatasetPool{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pool-%05d", i)},
			Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"tenant": "true"}},
				Capacity:          resource.MustParse("100Ti"),
				Source: datadockv1alpha1.PoolVolumeSource{
					NFS: &datadockv1alpha1.NFSPoolSource{Server: "10.0.0.10", Path: "/public/published"},
				},
			},
		})
	}
	for i := range numDatasets {
		objs = append(objs, &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("ds-%05d", i)},
			Spec: datadockv1alpha1.ClusterDatasetSpec{
				DisplayName:    fmt.Sprintf("Dataset %d", i),
				PoolRef:        fmt.Sprintf("pool-%05d", i%max(1, numPools)),
				DefaultVersion: "v1",
				Versions:       []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
			},
		})
	}
	return objs
}

func makeAdmissionRequest(ns, mountsJSON string) admission.Request {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "bench-pod",
			Namespace:   ns,
			Annotations: map[string]string{datadockv1alpha1.AnnotationMounts: mountsJSON},
		},
		Spec: corev1.PodSpec{
			Containers: []corev1.Container{{Name: "main", Image: "busybox"}},
		},
	}
	raw, _ := json.Marshal(pod)
	return admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: ns,
			Operation: admissionv1.Create,
			Object:    runtime.RawExtension{Raw: raw},
		},
	}
}

func BenchmarkPodMutator_DatasetMount(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			s := benchWebhookScheme()
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(buildWebhookObjects(10, n)...).Build()
			m := &PodMutator{
				Client:   c,
				Decoder:  admission.NewDecoder(s),
				Excluded: selection.NewExcluded([]string{"kube-system"}),
			}
			req := makeAdmissionRequest("tenant-0", `[{"name":"ds-00000","version":"v1","mountPath":"/data/ds0"}]`)
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				resp := m.Handle(ctx, req)
				if !resp.Allowed {
					b.Fatalf("expected allowed, got: %v", resp.Result)
				}
			}
		})
	}
}

func BenchmarkPodMutator_WildcardPoolMount(b *testing.B) {
	for _, n := range []int{100, 1000} {
		b.Run(fmt.Sprintf("Pools=%d", n), func(b *testing.B) {
			s := benchWebhookScheme()
			c := fake.NewClientBuilder().WithScheme(s).WithObjects(buildWebhookObjects(n, 10)...).Build()
			m := &PodMutator{
				Client:   c,
				Decoder:  admission.NewDecoder(s),
				Excluded: selection.NewExcluded([]string{"kube-system"}),
			}
			req := makeAdmissionRequest("tenant-0", `[{"pool":"*","mountPath":"/datasets"}]`)
			ctx := context.Background()

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				resp := m.Handle(ctx, req)
				if !resp.Allowed {
					b.Fatalf("expected allowed, got: %v", resp.Result)
				}
			}
		})
	}
}

func BenchmarkCheckConflicts(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("N=%d", n), func(b *testing.B) {
			entries := make([]entry, n)
			for i := range n {
				entries[i] = entry{
					resolved: datadockv1alpha1.ResolvedMount{
						Kind:      "Pool",
						Pool:      fmt.Sprintf("pool-%05d", i),
						MountPath: fmt.Sprintf("/datasets/pool-%05d", i),
					},
					env: fmt.Sprintf("DATADOCK_POOL_%05d_DIR", i),
				}
			}

			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if err := checkConflicts(entries); err != nil {
					b.Fatalf("checkConflicts: %v", err)
				}
			}
		})
	}
}
