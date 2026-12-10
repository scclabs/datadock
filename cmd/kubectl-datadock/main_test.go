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
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

func newTestClient(t *testing.T) *fake.ClientBuilder {
	t.Helper()
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(datadockv1alpha1.AddToScheme(s))
	return fake.NewClientBuilder().WithScheme(s)
}

func TestListUsageDoctorValidateMigrate(t *testing.T) {
	pool := &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{Name: "pub"},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			Capacity:          resource.MustParse("10Ti"),
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"enabled": "true"}},
			Source: datadockv1alpha1.PoolVolumeSource{
				NFS: &datadockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/pub"},
			},
		},
		Status: datadockv1alpha1.ClusterDatasetPoolStatus{ProjectedNamespaces: 1},
	}
	poolNew := pool.DeepCopy()
	poolNew.Name = "pub-v2"

	ds := &datadockv1alpha1.ClusterDataset{
		ObjectMeta: metav1.ObjectMeta{Name: "fineweb"},
		Spec: datadockv1alpha1.ClusterDatasetSpec{
			DisplayName:    "FineWeb",
			Category:       "LLM",
			PoolRef:        "pub",
			DefaultVersion: "v1",
			Versions:       []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
		},
	}
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a", Labels: map[string]string{"enabled": "true"}}}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: "datadock-pool-pub", Namespace: "team-a"},
		Status:     corev1.PersistentVolumeClaimStatus{Phase: corev1.ClaimBound},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "train-0",
			Namespace: "team-a",
			Annotations: map[string]string{
				datadockv1alpha1.AnnotationMounts:   `[{"name":"fineweb","version":"v1","mountPath":"/data/fw"}]`,
				datadockv1alpha1.AnnotationInjected: "true",
				datadockv1alpha1.AnnotationResolved: `[{"kind":"ClusterDataset","name":"fineweb",` +
					`"version":"v1","pool":"pub","subPath":"fineweb/v1","mountPath":"/data/fw"}]`,
			},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning},
	}

	c := newTestClient(t).WithObjects(pool, poolNew, ds, ns, pvc, pod).Build()
	ctx := context.Background()

	var buf bytes.Buffer
	if err := run(ctx, c, &buf, "list", []string{"--category", "LLM"}); err != nil {
		t.Fatalf("list: %v", err)
	}
	if !strings.Contains(buf.String(), "fineweb") {
		t.Fatalf("list output missing fineweb: %s", buf.String())
	}

	buf.Reset()
	if err := run(ctx, c, &buf, "usage", []string{"fineweb", "v1"}); err != nil {
		t.Fatalf("usage: %v", err)
	}
	if !strings.Contains(buf.String(), "train-0") {
		t.Fatalf("usage output missing train-0: %s", buf.String())
	}

	buf.Reset()
	doctorArgs := []string{"--namespace", "team-a", "--pod", "train-0", "--pool", "pub"}
	if err := run(ctx, c, &buf, "doctor", doctorArgs); err != nil {
		t.Fatalf("doctor: %v\n%s", err, buf.String())
	}

	manifest := filepath.Join(t.TempDir(), "pod.yaml")
	if err := os.WriteFile(manifest, []byte(`
apiVersion: v1
kind: Pod
metadata:
  name: check-pod
  namespace: team-a
  annotations:
    datadock.scclabs.dev/mounts: '[{"name":"fineweb","version":"v1","mountPath":"/data/fw"}]'
spec:
  containers:
    - name: main
      image: busybox
`), 0o600); err != nil {
		t.Fatal(err)
	}
	buf.Reset()
	if err := run(ctx, c, &buf, "validate", []string{"-f", manifest}); err != nil {
		t.Fatalf("validate: %v", err)
	}
	if !strings.Contains(buf.String(), "validate OK") {
		t.Fatalf("unexpected validate output: %s", buf.String())
	}

	buf.Reset()
	if err := run(ctx, c, &buf, "migrate-check", []string{"pub", "pub-v2"}); err != nil {
		t.Fatalf("migrate-check: %v\n%s", err, buf.String())
	}
}
