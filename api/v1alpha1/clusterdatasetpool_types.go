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
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// PoolPurpose describes who owns the data behind a pool.
// +kubebuilder:validation:Enum=Public;TenantManaged
type PoolPurpose string

const (
	// PoolPurposePublic pools hold data every selected namespace may read.
	PoolPurposePublic PoolPurpose = "Public"
	// PoolPurposeTenantManaged is reserved for tenant-managed datasets (phase 2).
	PoolPurposeTenantManaged PoolPurpose = "TenantManaged"
)

// DefaultStorageClassName isolates shadow volumes from dynamic provisioners.
// No StorageClass object with this name needs to exist.
const DefaultStorageClassName = "datadock-static"

// DefaultVolumeHandleTemplate renders a per-namespace CSI volume handle.
const DefaultVolumeHandleTemplate = "datadock-{pool}-{namespace}"

// ClusterDatasetPoolSpec defines a shared read-only storage root that is
// projected into tenant namespaces as one shadow PV/PVC pair per namespace.
type ClusterDatasetPoolSpec struct {
	// purpose of the pool. Public pools serve ClusterDatasets; TenantManaged
	// pools serve namespace-scoped Datasets with per-namespace isolation.
	// +kubebuilder:default=Public
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="purpose is immutable"
	// +optional
	Purpose PoolPurpose `json:"purpose,omitempty"`

	// displayName is a human readable name.
	// +kubebuilder:validation:MaxLength=256
	// +optional
	DisplayName string `json:"displayName,omitempty"`

	// paused stops the controller from projecting or cleaning up shadow volumes
	// for this pool.
	// +optional
	Paused bool `json:"paused,omitempty"`

	// allowWholePoolMount controls whether pods may mount the entire pool root
	// (either by pool name or "*"). Defaults to true for Public pools; always
	// false for TenantManaged pools.
	// +optional
	AllowWholePoolMount *bool `json:"allowWholePoolMount,omitempty"`

	// namespaceSelector selects the namespaces the pool is projected into.
	// An empty selector ({}) selects every namespace; the controller's
	// excluded namespaces are always skipped.
	// +required
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector"`

	// capacity is the nominal size written to the shadow PV and PVC. It does
	// not allocate storage.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="capacity is immutable"
	// +required
	Capacity resource.Quantity `json:"capacity"`

	// storageClassName written to the shadow PV and PVC. It only needs to keep
	// default dynamic provisioners away; the StorageClass need not exist.
	// +kubebuilder:default=datadock-static
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="storageClassName is immutable"
	// +optional
	StorageClassName *string `json:"storageClassName,omitempty"`

	// mountOptions are added to the shadow PV. "ro" is always appended unless
	// disableROMountOption is set. Changes apply to new mounts only.
	// +kubebuilder:validation:MaxItems=32
	// +listType=atomic
	// +optional
	MountOptions []string `json:"mountOptions,omitempty"`

	// disableROMountOption stops the controller from appending "ro" for
	// drivers that reject it.
	// +optional
	DisableROMountOption bool `json:"disableROMountOption,omitempty"`

	// nodeAffinity constrains which nodes can mount shadow PVs from this pool.
	// Immutable because PersistentVolume.spec.nodeAffinity cannot change.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="nodeAffinity is immutable"
	// +optional
	NodeAffinity *corev1.VolumeNodeAffinity `json:"nodeAffinity,omitempty"`

	// volumeMetadata adds extra labels and annotations to projected shadow PVs
	// and PVCs. Reserved datadock.scclabs.dev/* keys are rejected.
	// +optional
	VolumeMetadata *VolumeMetadata `json:"volumeMetadata,omitempty"`

	// source is the storage backend. It is immutable because the source of a
	// PersistentVolume cannot change; create a new pool to migrate.
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="source is immutable"
	// +required
	Source PoolVolumeSource `json:"source"`
}

// VolumeMetadata holds extra labels and annotations propagated to shadow PVs and PVCs.
type VolumeMetadata struct {
	// labels added to shadow PVs and PVCs.
	// +optional
	Labels map[string]string `json:"labels,omitempty"`

	// annotations added to shadow PVs and PVCs.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`
}

// PoolVolumeSource holds exactly one backend.
// +kubebuilder:validation:XValidation:rule="has(self.csi) != has(self.nfs)",message="exactly one of csi or nfs must be set"
type PoolVolumeSource struct {
	// csi backend.
	// +optional
	CSI *CSIPoolSource `json:"csi,omitempty"`

	// nfs backend (in-tree NFS volume).
	// +optional
	NFS *NFSPoolSource `json:"nfs,omitempty"`
}

// CSIPoolSource is the template for CSI shadow volumes.
type CSIPoolSource struct {
	// driver is the CSI driver name, e.g. csi.juicefs.com or nfs.csi.k8s.io.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	// +required
	Driver string `json:"driver"`

	// volumeHandleTemplate renders the PV volumeHandle. It supports {pool} and
	// {namespace} and must contain {namespace} so every namespace gets a
	// unique handle (kubelet keys global mounts by handle).
	// +kubebuilder:default="datadock-{pool}-{namespace}"
	// +kubebuilder:validation:MaxLength=128
	// +kubebuilder:validation:XValidation:rule="self.contains('{namespace}')",message="volumeHandleTemplate must contain {namespace}"
	// +optional
	VolumeHandleTemplate string `json:"volumeHandleTemplate,omitempty"`

	// fsType passed to the driver.
	// +optional
	FSType string `json:"fsType,omitempty"`

	// volumeAttributes are copied verbatim to the PV.
	// +optional
	VolumeAttributes map[string]string `json:"volumeAttributes,omitempty"`

	// nodePublishSecretRef must point to read-only credentials in an
	// operator namespace. kubelet reads it; tenants need no access.
	// +optional
	NodePublishSecretRef *corev1.SecretReference `json:"nodePublishSecretRef,omitempty"`

	// nodeStageSecretRef must point to read-only credentials.
	// +optional
	NodeStageSecretRef *corev1.SecretReference `json:"nodeStageSecretRef,omitempty"`
}

// NFSPoolSource is an in-tree NFS export.
type NFSPoolSource struct {
	// server hostname or IP.
	// +kubebuilder:validation:MinLength=1
	// +required
	Server string `json:"server"`

	// path of the published/ directory on the export.
	// +kubebuilder:validation:Pattern=`^/`
	// +required
	Path string `json:"path"`
}

// Condition types reported on ClusterDatasetPool.
const (
	PoolConditionReady           = "Ready"
	PoolConditionDegraded        = "Degraded"
	PoolConditionPaused          = "Paused"
	PoolConditionDeletionBlocked = "DeletionBlocked"
)

// ClusterDatasetPoolStatus is the observed state of ClusterDatasetPool.
type ClusterDatasetPoolStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// projectedNamespaces counts namespaces whose shadow PVC is Bound.
	// +optional
	ProjectedNamespaces int32 `json:"projectedNamespaces"`

	// failedNamespaces lists up to 20 namespaces the pool could not be
	// projected into. Events carry the reasons.
	// +listType=atomic
	// +optional
	FailedNamespaces []string `json:"failedNamespaces,omitempty"`

	// conditions: Ready, Degraded, DeletionBlocked.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=cdspool
// +kubebuilder:printcolumn:name="Purpose",type=string,JSONPath=`.spec.purpose`
// +kubebuilder:printcolumn:name="Projected",type=integer,JSONPath=`.status.projectedNamespaces`
// +kubebuilder:printcolumn:name="Ready",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 49",message="pool name must be a DNS label of at most 49 characters"

// ClusterDatasetPool declares a shared read-only storage root for datasets.
type ClusterDatasetPool struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ClusterDatasetPoolSpec `json:"spec"`

	// +optional
	Status ClusterDatasetPoolStatus `json:"status,omitzero"`
}

// EffectivePurpose returns the purpose, defaulting to Public.
func (p *ClusterDatasetPool) EffectivePurpose() PoolPurpose {
	if p.Spec.Purpose == "" {
		return PoolPurposePublic
	}
	return p.Spec.Purpose
}

// EffectiveStorageClassName returns the storage class, defaulting to datadock-static.
func (p *ClusterDatasetPool) EffectiveStorageClassName() string {
	if p.Spec.StorageClassName == nil {
		return DefaultStorageClassName
	}
	return *p.Spec.StorageClassName
}

// EffectiveAllowWholePoolMount reports whether whole-pool mounts are allowed.
// TenantManaged pools never allow whole-pool mounts; Public pools default to true.
func (p *ClusterDatasetPool) EffectiveAllowWholePoolMount() bool {
	if p.EffectivePurpose() != PoolPurposePublic {
		return false
	}
	if p.Spec.AllowWholePoolMount == nil {
		return true
	}
	return *p.Spec.AllowWholePoolMount
}

// +kubebuilder:object:root=true

// ClusterDatasetPoolList contains a list of ClusterDatasetPool.
type ClusterDatasetPoolList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterDatasetPool `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ClusterDatasetPool{}, &ClusterDatasetPoolList{})
		return nil
	})
}
