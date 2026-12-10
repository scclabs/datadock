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

// DatasetSpec describes a namespace-scoped, tenant-managed dataset and its
// immutable versions. The directory of a version is always
// <metadata.name>/<version> under the namespace's isolated root on the pool.
// +kubebuilder:validation:XValidation:rule="!has(self.defaultVersion) || size(self.defaultVersion) == 0 || self.versions.exists(v, v.version == self.defaultVersion && (has(v.state) ? v.state : 'Preparing') != 'Preparing')",message="defaultVersion must reference a version that is not Preparing"
type DatasetSpec struct {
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

	// poolRef names the TenantManaged ClusterDatasetPool holding the data. Immutable.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=49
	// +kubebuilder:validation:XValidation:rule="self == oldSelf",message="poolRef is immutable"
	// +required
	PoolRef string `json:"poolRef"`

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

// DatasetStatus is the observed state of Dataset.
type DatasetStatus struct {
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
// +kubebuilder:resource:scope=Namespaced,shortName=dds
// +kubebuilder:printcolumn:name="Pool",type=string,JSONPath=`.spec.poolRef`
// +kubebuilder:printcolumn:name="Default-Version",type=string,JSONPath=`.spec.defaultVersion`
// +kubebuilder:printcolumn:name="Ready-Versions",type=integer,JSONPath=`.status.readyVersions`
// +kubebuilder:printcolumn:name="Category",type=string,JSONPath=`.spec.category`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`
// +kubebuilder:validation:XValidation:rule="self.metadata.name.matches('^[a-z0-9]([-a-z0-9]*[a-z0-9])?$') && size(self.metadata.name) <= 63",message="dataset name must be a DNS label"

// Dataset registers a namespace-scoped tenant dataset stored in a
// TenantManaged ClusterDatasetPool.
type Dataset struct {
	metav1.TypeMeta `json:",inline"`

	// +optional
	metav1.ObjectMeta `json:"metadata,omitzero"`

	// +required
	Spec DatasetSpec `json:"spec"`

	// +optional
	Status DatasetStatus `json:"status,omitzero"`
}

// FindVersion returns the named version.
func (d *Dataset) FindVersion(version string) (DatasetVersion, bool) {
	for _, v := range d.Spec.Versions {
		if v.Version == version {
			return v, true
		}
	}
	return DatasetVersion{}, false
}

// SubPath returns the directory of a version relative to the namespace's pool root.
func (d *Dataset) SubPath(version string) string {
	return d.Name + "/" + version
}

// +kubebuilder:object:root=true

// DatasetList contains a list of Dataset.
type DatasetList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitzero"`
	Items           []Dataset `json:"items"`
}

func init() {
	SchemeBuilder.Register(func(s *runtime.Scheme) error {
		s.AddKnownTypes(SchemeGroupVersion, &Dataset{}, &DatasetList{})
		return nil
	})
}
