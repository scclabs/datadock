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
	"path"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/naming"
)

const reservedMetadataPrefix = "datadock.scclabs.dev/"

// SetupClusterDatasetPoolWebhookWithManager registers the pool validator.
func SetupClusterDatasetPoolWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr, &datadockv1alpha1.ClusterDatasetPool{}).
		WithValidator(&ClusterDatasetPoolValidator{Client: mgr.GetClient()}).
		Complete()
}

// +kubebuilder:webhook:path=/validate-datadock-scclabs-dev-v1alpha1-clusterdatasetpool,mutating=false,failurePolicy=fail,sideEffects=None,groups=datadock.scclabs.dev,resources=clusterdatasetpools,verbs=create;update,versions=v1alpha1,name=vclusterdatasetpool-v1alpha1.datadock.scclabs.dev,admissionReviewVersions=v1

// ClusterDatasetPoolValidator covers the checks CEL cannot express.
type ClusterDatasetPoolValidator struct {
	Client client.Reader
}

// ValidateCreate implements admission.Validator.
func (v *ClusterDatasetPoolValidator) ValidateCreate(_ context.Context, obj *datadockv1alpha1.ClusterDatasetPool) (admission.Warnings, error) {
	return nil, validatePool(obj)
}

// ValidateUpdate implements admission.Validator.
func (v *ClusterDatasetPoolValidator) ValidateUpdate(ctx context.Context, oldObj, newObj *datadockv1alpha1.ClusterDatasetPool) (admission.Warnings, error) {
	if !newObj.DeletionTimestamp.IsZero() {
		// Let finalizer removal through even if the spec became invalid.
		return nil, nil
	}
	if err := validatePool(newObj); err != nil {
		return nil, err
	}
	if v.Client != nil && !oldObj.EffectiveAllowWholePoolMount() && newObj.EffectiveAllowWholePoolMount() {
		if err := v.checkNoRestrictedDatasets(ctx, newObj.Name); err != nil {
			return nil, err
		}
	}
	return nil, nil
}

func (v *ClusterDatasetPoolValidator) checkNoRestrictedDatasets(ctx context.Context, poolName string) error {
	list := &datadockv1alpha1.ClusterDatasetList{}
	if err := v.Client.List(ctx, list, client.MatchingFields{poolRefFieldIndex: poolName}); err != nil {
		// Fall back to unfiltered list in unit tests without field indexers.
		if fallbackErr := v.Client.List(ctx, list); fallbackErr != nil {
			return err
		}
	}
	for i := range list.Items {
		ds := &list.Items[i]
		if ds.Spec.PoolRef == poolName && ds.Spec.NamespaceSelector != nil {
			return fmt.Errorf(
				"spec.allowWholePoolMount cannot be enabled while restricted ClusterDataset %q has spec.namespaceSelector set",
				ds.Name,
			)
		}
	}
	return nil
}

// ValidateDelete implements admission.Validator. Deletion is guarded by the
// pool-protection finalizer instead of the webhook.
func (v *ClusterDatasetPoolValidator) ValidateDelete(_ context.Context, _ *datadockv1alpha1.ClusterDatasetPool) (admission.Warnings, error) {
	return nil, nil
}

func validatePool(p *datadockv1alpha1.ClusterDatasetPool) error {
	purpose := p.EffectivePurpose()
	if purpose != datadockv1alpha1.PoolPurposePublic && purpose != datadockv1alpha1.PoolPurposeTenantManaged {
		return fmt.Errorf("spec.purpose %q is not supported; must be Public or TenantManaged", p.Spec.Purpose)
	}
	if purpose == datadockv1alpha1.PoolPurposeTenantManaged && p.Spec.AllowWholePoolMount != nil && *p.Spec.AllowWholePoolMount {
		return fmt.Errorf("spec.allowWholePoolMount cannot be true on a TenantManaged pool")
	}
	if p.Spec.NamespaceSelector != nil {
		if _, err := metav1.LabelSelectorAsSelector(p.Spec.NamespaceSelector); err != nil {
			return fmt.Errorf("spec.namespaceSelector: %w", err)
		}
	}
	if err := validateVolumeMetadata(p.Spec.VolumeMetadata); err != nil {
		return err
	}
	if c := p.Spec.Source.CSI; c != nil {
		if err := validateCSISource(c, purpose); err != nil {
			return err
		}
	}
	if n := p.Spec.Source.NFS; n != nil {
		if strings.ContainsAny(n.Server, " \t\r\n\x00") {
			return fmt.Errorf("spec.source.nfs.server %q contains invalid characters", n.Server)
		}
		if strings.ContainsAny(n.Path, " \t\r\n\x00\\") || path.Clean(n.Path) != n.Path {
			return fmt.Errorf("spec.source.nfs.path %q must be a clean absolute path", n.Path)
		}
	}
	for _, opt := range p.Spec.MountOptions {
		for tok := range strings.SplitSeq(opt, ",") {
			if strings.TrimSpace(tok) == "rw" {
				return fmt.Errorf("spec.mountOptions must not contain %q on a read-only pool", "rw")
			}
		}
	}
	if p.Spec.Capacity.Sign() <= 0 {
		return fmt.Errorf("spec.capacity must be positive")
	}
	return nil
}

func validateVolumeMetadata(vm *datadockv1alpha1.VolumeMetadata) error {
	if vm == nil {
		return nil
	}
	for k := range vm.Labels {
		if strings.HasPrefix(k, reservedMetadataPrefix) {
			return fmt.Errorf("spec.volumeMetadata.labels: key %q uses reserved prefix %q", k, reservedMetadataPrefix)
		}
	}
	for k := range vm.Annotations {
		if strings.HasPrefix(k, reservedMetadataPrefix) {
			return fmt.Errorf("spec.volumeMetadata.annotations: key %q uses reserved prefix %q", k, reservedMetadataPrefix)
		}
	}
	return nil
}

func validateCSISource(c *datadockv1alpha1.CSIPoolSource, purpose datadockv1alpha1.PoolPurpose) error {
	if naming.UnknownPlaceholder(c.VolumeHandleTemplate) {
		return fmt.Errorf("spec.source.csi.volumeHandleTemplate %q: only {pool} and {namespace} are supported", c.VolumeHandleTemplate)
	}
	if strings.ContainsAny(c.Driver, " \t\r\n/") {
		return fmt.Errorf("spec.source.csi.driver %q contains invalid characters", c.Driver)
	}
	if purpose == datadockv1alpha1.PoolPurposeTenantManaged {
		hasNSAttr := false
		for _, val := range c.VolumeAttributes {
			if strings.Contains(val, "{namespace}") {
				hasNSAttr = true
				break
			}
		}
		if !hasNSAttr {
			return fmt.Errorf("spec.source.csi.volumeAttributes on a TenantManaged pool must include at least one {namespace} placeholder for per-tenant isolation")
		}
	}
	if c.NodePublishSecretRef != nil && (c.NodePublishSecretRef.Name == "" || c.NodePublishSecretRef.Namespace == "") {
		return fmt.Errorf("spec.source.csi.nodePublishSecretRef must specify both name and namespace")
	}
	if c.NodeStageSecretRef != nil && (c.NodeStageSecretRef.Name == "" || c.NodeStageSecretRef.Namespace == "") {
		return fmt.Errorf("spec.source.csi.nodeStageSecretRef must specify both name and namespace")
	}
	return nil
}
