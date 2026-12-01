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

package v1alpha1

import (
	"context"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/naming"
)

// SetupClusterDatasetPoolWebhookWithManager registers the pool validator.
func SetupClusterDatasetPoolWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &datadockv1alpha1.ClusterDatasetPool{}).
		WithValidator(&ClusterDatasetPoolValidator{}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-datadock-scclabs-dev-v1alpha1-clusterdatasetpool,mutating=false,failurePolicy=fail,sideEffects=None,groups=datadock.scclabs.dev,resources=clusterdatasetpools,verbs=create;update,versions=v1alpha1,name=vclusterdatasetpool-v1alpha1.datadock.scclabs.dev,admissionReviewVersions=v1

// ClusterDatasetPoolValidator covers the checks CEL cannot express.
type ClusterDatasetPoolValidator struct{}

// ValidateCreate implements admission.Validator.
func (v *ClusterDatasetPoolValidator) ValidateCreate(_ context.Context, obj *datadockv1alpha1.ClusterDatasetPool) (admission.Warnings, error) {
	return nil, validatePool(obj)
}

// ValidateUpdate implements admission.Validator.
func (v *ClusterDatasetPoolValidator) ValidateUpdate(_ context.Context, _, newObj *datadockv1alpha1.ClusterDatasetPool) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		// Let finalizer removal through even if the spec became invalid.
		return nil, nil
	}
	return nil, validatePool(newObj)
}

// ValidateDelete implements admission.Validator. Deletion is guarded by the
// pool-protection finalizer instead of the webhook.
func (v *ClusterDatasetPoolValidator) ValidateDelete(_ context.Context, _ *datadockv1alpha1.ClusterDatasetPool) (admission.Warnings, error) {
	return nil, nil
}

func validatePool(p *datadockv1alpha1.ClusterDatasetPool) error {
	if p.EffectivePurpose() != datadockv1alpha1.PoolPurposePublic {
		return fmt.Errorf("spec.purpose %q is not supported yet; only Public pools are", p.Spec.Purpose)
	}
	if p.Spec.NamespaceSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(p.Spec.NamespaceSelector); err != nil {
			return fmt.Errorf("spec.namespaceSelector: %w", err)
		}
	}
	if c := p.Spec.Source.CSI; c != nil && naming.UnknownPlaceholder(c.VolumeHandleTemplate) {
		return fmt.Errorf("spec.source.csi.volumeHandleTemplate %q: only {pool} and {namespace} are supported", c.VolumeHandleTemplate)
	}
	if p.Spec.Capacity.Sign() <= 0 {
		return fmt.Errorf("spec.capacity must be positive")
	}
	return nil
}
