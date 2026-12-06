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

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

// SetupClusterDatasetWebhookWithManager registers the dataset validator.
func SetupClusterDatasetWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &datadockv1alpha1.ClusterDataset{}).
		WithValidator(&ClusterDatasetValidator{Client: mgr.GetClient()}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-datadock-scclabs-dev-v1alpha1-clusterdataset,mutating=false,failurePolicy=fail,sideEffects=None,groups=datadock.scclabs.dev,resources=clusterdatasets,verbs=create;update,versions=v1alpha1,name=vclusterdataset-v1alpha1.datadock.scclabs.dev,admissionReviewVersions=v1

// ClusterDatasetValidator checks pool references and version transitions.
type ClusterDatasetValidator struct {
	Client client.Reader
}

// ValidateCreate implements admission.Validator.
func (v *ClusterDatasetValidator) ValidateCreate(ctx context.Context, obj *datadockv1alpha1.ClusterDataset) (admission.Warnings, error) {
	return nil, v.validatePool(ctx, obj)
}

// ValidateUpdate implements admission.Validator.
func (v *ClusterDatasetValidator) ValidateUpdate(_ context.Context, oldObj, newObj *datadockv1alpha1.ClusterDataset) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		return nil, nil
	}
	for _, old := range oldObj.Spec.Versions {
		if old.State != datadockv1alpha1.VersionStateReady && old.State != datadockv1alpha1.VersionStateDeprecated {
			continue
		}
		cur, ok := newObj.FindVersion(old.Version)
		if !ok {
			if old.State == datadockv1alpha1.VersionStateReady {
				return nil, fmt.Errorf("version %q is Ready and cannot be removed; set it to Deprecated first", old.Version)
			}
			continue
		}
		if cur.State == datadockv1alpha1.VersionStatePreparing {
			return nil, fmt.Errorf("version %q is %s and cannot go back to Preparing; published versions are immutable", old.Version, old.State)
		}
	}
	return nil, nil
}

// ValidateDelete implements admission.Validator.
func (v *ClusterDatasetValidator) ValidateDelete(_ context.Context, _ *datadockv1alpha1.ClusterDataset) (admission.Warnings, error) {
	return nil, nil
}

func (v *ClusterDatasetValidator) validatePool(ctx context.Context, d *datadockv1alpha1.ClusterDataset) error {
	pool := &datadockv1alpha1.ClusterDatasetPool{}
	if err := v.Client.Get(ctx, types.NamespacedName{Name: d.Spec.PoolRef}, pool); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("spec.poolRef: ClusterDatasetPool %q not found", d.Spec.PoolRef)
		}
		return err
	}
	if pool.EffectivePurpose() != datadockv1alpha1.PoolPurposePublic {
		return fmt.Errorf("spec.poolRef: ClusterDatasetPool %q is not a Public pool", d.Spec.PoolRef)
	}
	if !pool.DeletionTimestamp.IsZero() {
		return fmt.Errorf("spec.poolRef: ClusterDatasetPool %q is being deleted", d.Spec.PoolRef)
	}
	return nil
}
