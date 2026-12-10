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

package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

func heavyNamespace(i int) *corev1.Namespace {
	return &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprintf("ns-%05d", i),
			Labels: map[string]string{
				"kubernetes.io/metadata.name":   fmt.Sprintf("ns-%05d", i),
				"workspace.scclabs.dev/enabled": "true",
			},
			Annotations: map[string]string{
				corev1.LastAppliedConfigAnnotation: strings.Repeat(`{"apiVersion":"v1","kind":"Namespace"}`, 32),
				"cni.cilium.io/vpc-info":           strings.Repeat("x", 512),
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{
					Manager:   "kubectl",
					Operation: metav1.ManagedFieldsOperationApply,
					FieldsV1:  metav1.NewFieldsV1(`{"f:metadata":{"f:labels":{"f:a":"` + strings.Repeat("x", 512) + `"}}}`),
				},
			},
			Finalizers: []string{"kubernetes"},
		},
		Spec:   corev1.NamespaceSpec{Finalizers: []corev1.FinalizerName{"kubernetes"}},
		Status: corev1.NamespaceStatus{Phase: corev1.NamespaceActive},
	}
}

func heavyPVC(i int) *corev1.PersistentVolumeClaim {
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "datadock-pool-pub",
			Namespace: fmt.Sprintf("ns-%05d", i),
			Labels: map[string]string{
				"datadock.scclabs.dev/managed":   "true",
				"datadock.scclabs.dev/pool":      "pub",
				"datadock.scclabs.dev/namespace": fmt.Sprintf("ns-%05d", i),
			},
			Annotations: map[string]string{
				corev1.LastAppliedConfigAnnotation: strings.Repeat(`{"kind":"PersistentVolumeClaim"}`, 32),
				"pv.kubernetes.io/bind-completed":  "yes",
			},
			ManagedFields: []metav1.ManagedFieldsEntry{
				{
					Manager:   "datadock",
					Operation: metav1.ManagedFieldsOperationUpdate,
					FieldsV1:  metav1.NewFieldsV1(`{"f:spec":{"f:volumeName":"` + strings.Repeat("y", 512) + `"}}`),
				},
			},
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
			VolumeName:  fmt.Sprintf("pv-datadock-pub-ns-%05d", i),
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Ti")},
			},
		},
		Status: corev1.PersistentVolumeClaimStatus{
			Phase:       corev1.ClaimBound,
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany},
			Capacity:    corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("100Ti")},
			Conditions: []corev1.PersistentVolumeClaimCondition{
				{Type: corev1.PersistentVolumeClaimResizing, Message: strings.Repeat("c", 256)},
			},
		},
	}
}

func TestCacheTransforms(t *testing.T) {
	opts := buildCacheOptions(true, "datadock-system", "datadock-webhook-cert")
	if opts.DefaultTransform == nil {
		t.Fatal("DefaultTransform must be set")
	}
	hasScopedSecret := false
	for obj, cfg := range opts.ByObject {
		if _, ok := obj.(*corev1.Secret); ok && cfg.Field != nil {
			hasScopedSecret = true
		}
	}
	if !hasScopedSecret {
		t.Fatal("Secret cache must be scoped when cert rotation is enabled")
	}

	nsObj, err := transformNamespace(heavyNamespace(1))
	if err != nil {
		t.Fatal(err)
	}
	ns := nsObj.(*corev1.Namespace)
	if ns.ManagedFields != nil || ns.Annotations != nil ||
		len(ns.Finalizers) != 0 || ns.Labels["workspace.scclabs.dev/enabled"] != "true" {
		t.Fatalf("unexpected transformed namespace: %+v", ns)
	}

	pvcObj, err := transformPVC(heavyPVC(1))
	if err != nil {
		t.Fatal(err)
	}
	pvc := pvcObj.(*corev1.PersistentVolumeClaim)
	if pvc.ManagedFields != nil || pvc.Annotations != nil ||
		len(pvc.Status.Conditions) != 0 || pvc.Status.Phase != corev1.ClaimBound || pvc.Spec.VolumeName == "" {
		t.Fatalf("unexpected transformed pvc: %+v", pvc)
	}

	rawNS, _ := json.Marshal(heavyNamespace(1))
	strippedNS, _ := json.Marshal(ns)
	if len(strippedNS) >= len(rawNS)/3 {
		t.Fatalf("expected >3x serialized size reduction for Namespace, raw=%d stripped=%d", len(rawNS), len(strippedNS))
	}
	rawPVC, _ := json.Marshal(heavyPVC(1))
	strippedPVC, _ := json.Marshal(pvc)
	if len(strippedPVC) >= len(rawPVC)/3 {
		t.Fatalf("expected >3x serialized size reduction for PVC, raw=%d stripped=%d", len(rawPVC), len(strippedPVC))
	}

	ds := &datadockv1alpha1.ClusterDataset{
		ObjectMeta: metav1.ObjectMeta{Name: "fineweb"},
		Spec: datadockv1alpha1.ClusterDatasetSpec{
			DisplayName:    "FineWeb-Edu",
			Description:    strings.Repeat("large description payload ", 120),
			Category:       "LLM-Pretrain",
			Tags:           []string{"llm", "web", "en"},
			PoolRef:        "pub",
			DefaultVersion: "v1",
			Versions: []datadockv1alpha1.DatasetVersion{{
				Version:   "v1",
				State:     datadockv1alpha1.VersionStateReady,
				Size:      "10TiB",
				FileCount: 100000,
				Digest:    "sha256:" + strings.Repeat("a", 64),
			}},
		},
	}
	rawDS, _ := json.Marshal(ds)
	dsObj, err := transformClusterDataset(ds.DeepCopy())
	if err != nil {
		t.Fatal(err)
	}
	strippedDS, _ := json.Marshal(dsObj)
	if len(strippedDS) >= len(rawDS)/5 {
		t.Fatalf("expected >5x serialized size reduction for ClusterDataset, raw=%d stripped=%d", len(rawDS), len(strippedDS))
	}
}

func BenchmarkCacheTransform_Retention(b *testing.B) {
	for _, n := range []int{100, 10000} {
		b.Run(fmt.Sprintf("RawCopy/N=%d", n), func(b *testing.B) {
			nss := make([]*corev1.Namespace, n)
			pvcs := make([]*corev1.PersistentVolumeClaim, n)
			for i := range n {
				nss[i] = heavyNamespace(i)
				pvcs[i] = heavyPVC(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var totalBytes int64
			for b.Loop() {
				for i := range n {
					raw1, _ := json.Marshal(nss[i])
					raw2, _ := json.Marshal(pvcs[i])
					totalBytes += int64(len(raw1) + len(raw2))
				}
			}
			b.ReportMetric(float64(totalBytes)/float64(b.N), "bytes/cluster")
		})
		b.Run(fmt.Sprintf("Transformed/N=%d", n), func(b *testing.B) {
			nss := make([]*corev1.Namespace, n)
			pvcs := make([]*corev1.PersistentVolumeClaim, n)
			for i := range n {
				nss[i] = heavyNamespace(i)
				pvcs[i] = heavyPVC(i)
			}
			b.ReportAllocs()
			b.ResetTimer()
			var totalBytes int64
			for b.Loop() {
				for i := range n {
					ns := nss[i].DeepCopy()
					pvc := pvcs[i].DeepCopy()
					_, _ = transformNamespace(ns)
					_, _ = transformPVC(pvc)
					raw1, _ := json.Marshal(ns)
					raw2, _ := json.Marshal(pvc)
					totalBytes += int64(len(raw1) + len(raw2))
				}
			}
			b.ReportMetric(float64(totalBytes)/float64(b.N), "bytes/cluster")
		})
	}
}
