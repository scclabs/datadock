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

// Pod annotation contract. Workloads only need these strings and the JSON
// shape of MountRequest; they do not have to import this module.
const (
	// AnnotationMounts holds a JSON array of MountRequest.
	AnnotationMounts = "datadock.scclabs.dev/mounts"
	// AnnotationInjected is set to "true" once the webhook has mutated a pod.
	AnnotationInjected = "datadock.scclabs.dev/injected"
	// AnnotationResolved records the resolved mounts (JSON array of ResolvedMount).
	AnnotationResolved = "datadock.scclabs.dev/resolved"
)

// Labels on managed shadow PVs and PVCs.
const (
	LabelManaged  = "datadock.scclabs.dev/managed"
	LabelPool     = "datadock.scclabs.dev/pool"
	LabelTargetNS = "datadock.scclabs.dev/namespace"

	// LabelManagedValue is the value of LabelManaged.
	LabelManagedValue = "true"
)

// FinalizerPoolProtection holds a pool until its shadow volumes are removed.
const FinalizerPoolProtection = "datadock.scclabs.dev/pool-protection"

// MountKind selects what a MountRequest refers to.
type MountKind string

const (
	// MountKindClusterDataset is the default kind.
	MountKindClusterDataset MountKind = "ClusterDataset"
	// MountKindDataset is reserved for namespaced, tenant-managed datasets.
	MountKindDataset MountKind = "Dataset"
)

// PoolWildcard mounts every public pool available in the namespace.
const PoolWildcard = "*"

// MountRequest is one entry of the AnnotationMounts array. Exactly one of
// Name and Pool must be set.
type MountRequest struct {
	// Kind defaults to ClusterDataset. Lookups never fall back between kinds.
	Kind MountKind `json:"kind,omitempty"`

	// Name of the dataset.
	Name string `json:"name,omitempty"`
	// Version of the dataset; empty uses spec.defaultVersion.
	Version string `json:"version,omitempty"`

	// Pool mounts a whole pool root. "*" mounts every available public pool
	// at <mountPath>/<pool>.
	Pool string `json:"pool,omitempty"`

	// SubPath mounts a relative subdirectory inside a dataset version.
	// Only valid for dataset mounts (not whole-pool mounts).
	SubPath string `json:"subPath,omitempty"`

	// MountPath is the absolute path inside the containers.
	MountPath string `json:"mountPath"`

	// EnvName overrides the generated environment variable name.
	// Mutually exclusive with DisableEnv and wildcard pool mounts.
	EnvName string `json:"envName,omitempty"`

	// DisableEnv skips environment variable injection for this mount.
	DisableEnv bool `json:"disableEnv,omitempty"`

	// ContainerNames limits injection. Empty means every entry of
	// spec.containers; init containers are only injected when listed.
	ContainerNames []string `json:"containerNames,omitempty"`
}

// ResolvedMount is one entry of the AnnotationResolved array.
type ResolvedMount struct {
	// Kind is Pool, ClusterDataset, or Dataset.
	Kind      string `json:"kind"`
	Name      string `json:"name,omitempty"`
	Version   string `json:"version,omitempty"`
	Pool      string `json:"pool"`
	SubPath   string `json:"subPath,omitempty"`
	MountPath string `json:"mountPath"`
}
