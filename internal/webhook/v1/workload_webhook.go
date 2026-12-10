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
	"fmt"
	"net/http"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/metrics"
	"github.com/scclabs/datadock/internal/selection"
)

// WorkloadValidatorPath is where the optional workload template validator is served.
const WorkloadValidatorPath = "/validate-datadock-workload"

// WorkloadValidationMode controls whether workload template validation warns or denies.
type WorkloadValidationMode string

const (
	// WorkloadValidationWarn allows the workload and attaches admission warnings.
	WorkloadValidationWarn WorkloadValidationMode = "warn"
	// WorkloadValidationEnforce denies invalid workload templates.
	WorkloadValidationEnforce WorkloadValidationMode = "enforce"
)

// SetupWorkloadWebhookWithManager registers the optional workload template validator.
func SetupWorkloadWebhookWithManager(mgr ctrl.Manager, excluded selection.Excluded, mode WorkloadValidationMode) error {
	if mode == "" {
		mode = WorkloadValidationWarn
	}
	mgr.GetWebhookServer().Register(WorkloadValidatorPath, &webhook.Admission{Handler: &WorkloadValidator{
		Client:   mgr.GetClient(),
		Decoder:  admission.NewDecoder(mgr.GetScheme()),
		Excluded: excluded,
		Mode:     mode,
	}})
	return nil
}

// WorkloadValidator pre-validates datadock.scclabs.dev/mounts on Deployment,
// StatefulSet, DaemonSet, Job, and CronJob pod templates.
type WorkloadValidator struct {
	Client   client.Reader
	Decoder  admission.Decoder
	Excluded selection.Excluded
	Mode     WorkloadValidationMode
	mutator  PodMutator
}

// Handle implements admission.Handler.
func (v *WorkloadValidator) Handle(ctx context.Context, req admission.Request) admission.Response {
	start := time.Now()
	defer func() {
		metrics.WebhookDurationSeconds.WithLabelValues("workload-validator").Observe(time.Since(start).Seconds())
	}()

	tmpl, err := v.extractTemplate(req)
	if err != nil {
		return admission.Errored(http.StatusBadRequest, err)
	}
	if tmpl == nil {
		return admission.Allowed("")
	}
	if _, forged := tmpl.Annotations[datadockv1alpha1.AnnotationInjected]; forged {
		return v.rejectOrWarn(nil, fmt.Errorf("%s is managed by datadock and must not be set on pod template",
			datadockv1alpha1.AnnotationInjected))
	}
	if _, forged := tmpl.Annotations[datadockv1alpha1.AnnotationResolved]; forged {
		return v.rejectOrWarn(nil, fmt.Errorf("%s is managed by datadock and must not be set on pod template",
			datadockv1alpha1.AnnotationResolved))
	}
	raw, ok := tmpl.Annotations[datadockv1alpha1.AnnotationMounts]
	if !ok {
		return admission.Allowed("")
	}
	if req.Namespace == "" {
		return v.rejectOrWarn(nil, fmt.Errorf("workload namespace is required"))
	}

	// Reuse a shared PodMutator instance so SelectorCache stays warm across requests.
	v.mutator.Client = v.Client
	v.mutator.Excluded = v.Excluded
	entries, warnings, err := v.mutator.resolve(ctx, req.Namespace, raw)
	if err == nil {
		synth := &corev1.Pod{
			ObjectMeta: tmpl.ObjectMeta,
			Spec:       *tmpl.Spec.DeepCopy(),
		}
		err = inject(synth, entries)
	}
	if err != nil {
		return v.rejectOrWarn(warnings, err)
	}
	resp := admission.Allowed("")
	resp.Warnings = warnings
	return resp
}

func (v *WorkloadValidator) rejectOrWarn(warnings []string, err error) admission.Response {
	if v.Mode == WorkloadValidationEnforce {
		return admission.Denied(fmt.Sprintf("datadock mount template validation failed: %v", err))
	}
	resp := admission.Allowed("")
	resp.Warnings = append(warnings, fmt.Sprintf("datadock mount template warning: %v", err))
	return resp
}

func (v *WorkloadValidator) extractTemplate(req admission.Request) (*corev1.PodTemplateSpec, error) {
	switch req.Kind.Kind {
	case "Deployment":
		obj := &appsv1.Deployment{}
		if err := v.Decoder.Decode(req, obj); err != nil {
			return nil, err
		}
		return &obj.Spec.Template, nil
	case "StatefulSet":
		obj := &appsv1.StatefulSet{}
		if err := v.Decoder.Decode(req, obj); err != nil {
			return nil, err
		}
		return &obj.Spec.Template, nil
	case "DaemonSet":
		obj := &appsv1.DaemonSet{}
		if err := v.Decoder.Decode(req, obj); err != nil {
			return nil, err
		}
		return &obj.Spec.Template, nil
	case "Job":
		obj := &batchv1.Job{}
		if err := v.Decoder.Decode(req, obj); err != nil {
			return nil, err
		}
		return &obj.Spec.Template, nil
	case "CronJob":
		obj := &batchv1.CronJob{}
		if err := v.Decoder.Decode(req, obj); err != nil {
			return nil, err
		}
		return &obj.Spec.JobTemplate.Spec.Template, nil
	default:
		return nil, nil
	}
}
