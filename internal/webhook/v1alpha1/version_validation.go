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
	"fmt"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

const poolRefFieldIndex = "spec.poolRef"

// validateVersionTransitions ensures Ready versions cannot be deleted directly
// and Ready/Deprecated versions cannot transition back to Preparing.
func validateVersionTransitions(
	oldVersions, newVersions []datadockv1alpha1.DatasetVersion,
) error {
	newByName := make(map[string]datadockv1alpha1.DatasetVersion, len(newVersions))
	for _, v := range newVersions {
		newByName[v.Version] = v
	}
	for _, old := range oldVersions {
		if old.State != datadockv1alpha1.VersionStateReady && old.State != datadockv1alpha1.VersionStateDeprecated {
			continue
		}
		cur, ok := newByName[old.Version]
		if !ok {
			if old.State == datadockv1alpha1.VersionStateReady {
				return fmt.Errorf("version %q is Ready and cannot be removed; set it to Deprecated first", old.Version)
			}
			continue
		}
		if cur.State == datadockv1alpha1.VersionStatePreparing {
			return fmt.Errorf("version %q is %s and cannot go back to Preparing; published versions are immutable",
				old.Version, old.State)
		}
	}
	return nil
}
