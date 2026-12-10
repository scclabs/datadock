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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// ReservedVersionCurrent names the symlink to the default version and
// cannot be used as a version.
const ReservedVersionCurrent = "current"

// ClusterDatasetSpec describes a public dataset and its immutable versions.
// The directory of a version is always <metadata.name>/<version> under the
// pool root.
// +kubebuilder:validation:XValidation:rule="!has(self.defaultVersion) || size(self.defaultVersion) == 0 || self.versions.exists(v, v.version == self.defaultVersion && (has(v.state) ? v.state : 'Preparing') != 'Preparing')",message="defaultVersion must reference a version that is not Preparing"
type ClusterDatasetSpec struct {
	// displayName shown in consoles.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=256
	// +required
	DisplayName string `json:"displayName"`

	// description of the source, license and format.
	// +kubebuilder:validation:MaxLength=4096
	// +optional
	Description string `json:"description,omitempty"`

	// category, e.g. LLM-Pretrain, SFT, Multimodal, Benchmark.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	Category string `json:"category,omitempty"`

	// tags for search.
	// +kubebuilder:validation:MaxItems=32
	// +kubebuilder:validation:items:MaxLength=63
	// +listType=set
	// +optional
	Tags []string `json:"tags,omitempty"`

	// poolRef names the ClusterDatasetPool holding the data. Immutable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=49
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolRef is immutable"
	// +required
	PoolRef string `json:"poolRef"`

	// namespaceSelector optionally restricts which namespaces (within the
	// pool's selected namespaces) may mount this dataset. When set, the
	// referenced pool must have allowWholePoolMount set to false.
	// +optional
	NamespaceSelector *metav1.LabelSelector `json:"namespaceSelector,omitempty"`

	// defaultVersion is used when a mount request omits the version.
	// +kubebuilder:validation:MaxLength=63
	// +optional
	DefaultVersion string `json:"defaultVersion,omitempty"`

	// versions of the dataset, keyed by version.
	// +listType=map
	// +listMapKey=version
	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=128
	// +required
	Versions []DatasetVersion `json:"versions"`
}

// DatasetVersionState is the lifecycle state of a version.
// +kubebuilder:validation:Enum=Preparing;Ready;Deprecated
type DatasetVersionState string

const (
	// VersionStatePreparing is registered but not published; mounts are refused.
	VersionStatePreparing DatasetVersionState = "Preparing"
	// VersionStateReady is published and mountable.
	VersionStateReady DatasetVersionState = "Ready"
	// VersionStateDeprecated is still mountable with a warning.
	VersionStateDeprecated DatasetVersionState = "Deprecated"
)

// DatasetVersion is one immutable directory of a dataset.
type DatasetVersion struct {
	// version, e.g. v1 or 2026Q4. "current" is reserved.
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`
	// +kubebuilder:validation:MaxLength=63
	// +kubebuilder:validation:XValidation:rule="self != 'current'",message="'current' is reserved"
	// +required
	Version string `json:"version"`

	// state of the version. Set to Ready by datadock-publish after the
	// directory is published.
	// +kubebuilder:default=Preparing
	// +optional
	State DatasetVersionState `json:"state,omitempty"`

	// size for display, e.g. 1.2TiB.
	// +kubebuilder:validation:MaxLength=32
	// +optional
	Size string `json:"size,omitempty"`

	// fileCount for display.
	// +kubebuilder:validation:Minimum=0
	// +optional
	FileCount int64 `json:"fileCount,omitempty"`

	// publishedAt records when this version was published.
	// +optional
	PublishedAt *metav1.Time `json:"publishedAt,omitempty"`

	// digest is an optional integrity digest (e.g. sha256:...) recorded at publish time.
	// +kubebuilder:validation:MaxLength=128
	// +optional
	Digest string `json:"digest,omitempty"`
}

// Mountable reports whether pods may mount the version.
func (v DatasetVersion) Mountable() bool {
	return v.State == VersionStateReady || v.State == VersionStateDeprecated
}

// Condition types reported on ClusterDataset.
const (
	DatasetConditionPoolResolved = "PoolResolved"
	DatasetConditionReady        = "Ready"
)

// ClusterDatasetStatus is the observed state of ClusterDataset.
type ClusterDatasetStatus struct {
	// observedGeneration is the generation last reconciled.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// readyVersions counts Ready and Deprecated versions.
	// +optional
	ReadyVersions int32 `json:"readyVersions"`

	// conditions: PoolResolved, Ready.
	// +listType=map
	// +listMapKey=type
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Cluster,shortName=cds
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Default-Version",type=string,JSONPath=`.spec.defaultVersion`
// +kubebuilder:printcolumn:name="Ready-Versions",type=integer,JSONPath=`.status.readyVersions`
// +kubebuilder:printcolumn:name="Category",type=string,JSONPath=`.spec.category`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="dataset name must be a DNS label"

// ClusterDataset registers a public dataset stored in a ClusterDatasetPool.
type ClusterDataset struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec ClusterDatasetSpec `json:"spec"`

	// +optional
	Status ClusterDatasetStatus `json:"status,omitzero"`
}

// FindVersion returns the named version.
func (d *ClusterDataset) FindVersion(version string) (DatasetVersion, bool) {
	for _, v := range d.Spec.Versions {
		if v.Version == version {
			return v, true
		}
	}
	return DatasetVersion{}, false
}

// SubPath returns the directory of a version relative to the pool root.
func (d *ClusterDataset) SubPath(version string) string {
	return d.Name + "/" + version
}

// +kubebuilder:object:root=true

// ClusterDatasetList contains a list of ClusterDataset.
type ClusterDatasetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []ClusterDataset `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &ClusterDataset{}, &ClusterDatasetList{})
		return nil
	})
}
