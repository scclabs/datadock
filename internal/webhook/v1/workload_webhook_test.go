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
	"testing"

	admissionv1 "k8s.io/api/admission/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/selection"
)

func TestWorkloadValidatorWarnAndEnforce(t *testing.T) {
	s := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(s))
	utilruntime.Must(datadockv1alpha1.AddToScheme(s))

	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "team-a"}}
	c := fake.NewClientBuilder().WithScheme(s).WithObjects(ns).Build()

	dep := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "trainer", Namespace: "team-a"},
		Spec: appsv1.DeploymentSpec{
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						datadockv1alpha1.AnnotationMounts: `[{"name":"missing-ds","mountPath":"/data"}]`,
					},
				},
				Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
			},
		},
	}
	raw, err := json.Marshal(dep)
	if err != nil {
		t.Fatal(err)
	}
	req := admission.Request{
		AdmissionRequest: admissionv1.AdmissionRequest{
			Namespace: "team-a",
			Kind:      metav1.GroupVersionKind{Group: "apps", Version: "v1", Kind: "Deployment"},
			Object:    runtime.RawExtension{Raw: raw},
		},
	}

	warnVal := &WorkloadValidator{
		Client:   c,
		Decoder:  admission.NewDecoder(s),
		Excluded: selection.NewExcluded(nil),
		Mode:     WorkloadValidationWarn,
	}
	resp := warnVal.Handle(context.Background(), req)
	if !resp.Allowed || len(resp.Warnings) == 0 {
		t.Fatalf("warn mode expected allowed with warning, got allowed=%v warnings=%v", resp.Allowed, resp.Warnings)
	}

	enforceVal := &WorkloadValidator{
		Client:   c,
		Decoder:  admission.NewDecoder(s),
		Excluded: selection.NewExcluded(nil),
		Mode:     WorkloadValidationEnforce,
	}
	resp = enforceVal.Handle(context.Background(), req)
	if resp.Allowed {
		t.Fatalf("enforce mode expected denial, got allowed")
	}
}
