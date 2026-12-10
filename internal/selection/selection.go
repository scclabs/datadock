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

// Package selection decides which namespaces a pool is projected into.
package selection

import (
	"fmt"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

// Excluded is a set of namespaces that are never selected.
type Excluded map[string]struct{}

// NewExcluded builds an Excluded set.
func NewExcluded(names []string) Excluded {
	e := Excluded{}
	for _, n := range names {
		if n != "" {
			e[n] = struct{}{}
		}
	}
	return e
}

// Has reports whether name is excluded.
func (e Excluded) Has(name string) bool {
	_, ok := e[name]
	return ok
}

// PoolSelector parses the namespace selector of a pool. A nil selector
// selects nothing.
func PoolSelector(pool *datadockv1alpha1.ClusterDatasetPool) (labels.Selector, error) {
	if pool.Spec.NamespaceSelector == nil {
		return labels.Nothing(), nil
	}
	sel, err := metav1.LabelSelectorAsSelector(pool.Spec.NamespaceSelector)
	if err != nil {
		return nil, fmt.Errorf("invalid namespaceSelector: %w", err)
	}
	return sel, nil
}

// Selects reports whether a public pool should be projected into ns.
// Terminating namespaces are never selected.
func Selects(pool *datadockv1alpha1.ClusterDatasetPool, ns *corev1.Namespace, excluded Excluded) (bool, error) {
	if !PoolAndNamespaceEligible(pool, ns, excluded) {
		return false, nil
	}
	sel, err := PoolSelector(pool)
	if err != nil {
		return false, err
	}
	return sel.Matches(labels.Set(ns.Labels)), nil
}

// PoolAndNamespaceEligible checks non-selector constraints on pool and ns.
// Both Public and TenantManaged pools are projected into selected namespaces.
func PoolAndNamespaceEligible(pool *datadockv1alpha1.ClusterDatasetPool, ns *corev1.Namespace, excluded Excluded) bool {
	purpose := pool.EffectivePurpose()
	if purpose != datadockv1alpha1.PoolPurposePublic && purpose != datadockv1alpha1.PoolPurposeTenantManaged {
		return false
	}
	return !excluded.Has(ns.Name) && ns.DeletionTimestamp == nil
}

// MatchesNamespaceSelector checks whether ns matches an optional dataset-level
// namespaceSelector. A nil selector matches all namespaces.
func MatchesNamespaceSelector(sel *metav1.LabelSelector, ns *corev1.Namespace) (bool, error) {
	if sel == nil {
		return true, nil
	}
	compiled, err := metav1.LabelSelectorAsSelector(sel)
	if err != nil {
		return false, fmt.Errorf("invalid namespaceSelector: %w", err)
	}
	return compiled.Matches(labels.Set(ns.Labels)), nil
}

// SelectsCompiled checks whether pool (with pre-compiled selector sel) selects ns.
func SelectsCompiled(pool *datadockv1alpha1.ClusterDatasetPool, sel labels.Selector, ns *corev1.Namespace, excluded Excluded) bool {
	if !PoolAndNamespaceEligible(pool, ns, excluded) {
		return false
	}
	return sel.Matches(labels.Set(ns.Labels))
}

type cachedSelector struct {
	generation int64
	rv         string
	compiled   labels.Selector
}

// SelectorCache caches compiled label selectors per pool UID to avoid repeated
// metav1.LabelSelectorAsSelector allocations on hot paths.
type SelectorCache struct {
	mu    sync.RWMutex
	items map[types.UID]cachedSelector
}

const maxSelectorCacheEntries = 4096

// Get returns the compiled selector for pool, compiling and caching it on miss.
// Synthetic pools without a UID and Generation/ResourceVersion bypass the cache.
func (c *SelectorCache) Get(pool *datadockv1alpha1.ClusterDatasetPool) (labels.Selector, error) {
	if c == nil || pool.UID == "" || (pool.Generation <= 0 && pool.ResourceVersion == "") {
		return PoolSelector(pool)
	}
	c.mu.RLock()
	entry, ok := c.items[pool.UID]
	c.mu.RUnlock()
	if ok && entry.generation == pool.Generation && entry.rv == pool.ResourceVersion {
		return entry.compiled, nil
	}

	sel, err := PoolSelector(pool)
	if err != nil {
		return nil, err
	}

	c.mu.Lock()
	if c.items == nil {
		c.items = make(map[types.UID]cachedSelector)
	} else if len(c.items) >= maxSelectorCacheEntries {
		clear(c.items)
	}
	c.items[pool.UID] = cachedSelector{
		generation: pool.Generation,
		rv:         pool.ResourceVersion,
		compiled:   sel,
	}
	c.mu.Unlock()
	return sel, nil
}
