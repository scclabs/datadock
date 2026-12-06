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
	"testing"

	corev1 "k8s.io/api/core/v1"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

func TestInjectEntryRejectsOverlapWithUncleanPreExistingMountPath(t *testing.T) {
	for _, existingPath := range []string{"/data/", "/a/../data", "/data//"} {
		pod := &corev1.Pod{
			Spec: corev1.PodSpec{
				Containers: []corev1.Container{{
					Name:  "trainer",
					Image: "busybox",
					VolumeMounts: []corev1.VolumeMount{{
						Name:      "existing",
						MountPath: existingPath,
					}},
				}},
			},
		}
		idx, err := indexPodContainers(pod, map[string]string{})
		if err != nil {
			t.Fatalf("indexContainers(%q): %v", existingPath, err)
		}
		err = injectEntry(idx, entry{
			resolved: datadockv1alpha1.ResolvedMount{
				Kind:      "ClusterDataset",
				Name:      "ds",
				Pool:      "pub",
				MountPath: "/data/sub",
			},
			env: "DATADOCK_DS_DIR",
		})
		if err == nil {
			t.Fatalf("expected overlap rejection between existing %q and /data/sub", existingPath)
		}
	}
}
