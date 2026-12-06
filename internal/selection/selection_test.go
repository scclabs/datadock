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

package selection

import (
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

func TestSelectorCache(t *testing.T) {
	var cache SelectorCache

	pool := &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "pub",
			UID:             "uid-1",
			Generation:      1,
			ResourceVersion: "10",
		},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{
				MatchLabels: map[string]string{"env": "prod"},
			},
		},
	}

	sel1, err := cache.Get(pool)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sel1.Matches(labels.Set{"env": "prod"}) {
		t.Fatal("expected selector to match env=prod")
	}

	// DeepCopy produces a distinct NamespaceSelector pointer; cache must still hit
	// and return the exact cached selector instance without re-compiling.
	cloned := pool.DeepCopy()
	cloned.Spec.NamespaceSelector.MatchLabels["env"] = "mutated-without-gen-change"
	sel2, err := cache.Get(cloned)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sel2.Matches(labels.Set{"env": "prod"}) || sel2.Matches(labels.Set{"env": "mutated-without-gen-change"}) {
		t.Fatal("expected cache hit across DeepCopy preserving compiled selector")
	}

	// Generation change invalidates the cached selector.
	cloned.Generation = 2
	sel3, err := cache.Get(cloned)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sel3.Matches(labels.Set{"env": "mutated-without-gen-change"}) {
		t.Fatal("expected cache invalidation on Generation change")
	}

	// ResourceVersion change invalidates the cached selector.
	cloned.ResourceVersion = "11"
	cloned.Spec.NamespaceSelector.MatchLabels["env"] = "rv-updated"
	sel4, err := cache.Get(cloned)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sel4.Matches(labels.Set{"env": "rv-updated"}) {
		t.Fatal("expected cache invalidation on ResourceVersion change")
	}

	// UID change (e.g. deleted and recreated pool with same name/gen/rv) invalidates.
	recreated := cloned.DeepCopy()
	recreated.UID = "uid-2"
	recreated.Spec.NamespaceSelector.MatchLabels["env"] = "uid-updated"
	sel5, err := cache.Get(recreated)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !sel5.Matches(labels.Set{"env": "uid-updated"}) {
		t.Fatal("expected cache invalidation on UID change")
	}

	// Synthetic pool without UID or Generation/ResourceVersion must bypass caching.
	synthetic := &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{Name: "synth"},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"team": "a"}},
		},
	}
	s1, err := cache.Get(synthetic)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	synthetic.Spec.NamespaceSelector.MatchLabels["team"] = "b"
	s2, err := cache.Get(synthetic)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !s1.Matches(labels.Set{"team": "a"}) || !s2.Matches(labels.Set{"team": "b"}) || s2.Matches(labels.Set{"team": "a"}) {
		t.Fatal("expected synthetic pool without UID/Gen/RV to bypass cache")
	}
}
