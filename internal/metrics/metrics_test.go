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

package metrics

import (
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestPoolMetricsLifecycle(t *testing.T) {
	ObservePoolStatus("test-pool", 5, 1, false)
	if got := testutil.ToFloat64(PoolProjectedNamespaces.WithLabelValues("test-pool")); got != 5 {
		t.Fatalf("projected = %v, want 5", got)
	}
	if got := testutil.ToFloat64(PoolFailedNamespaces.WithLabelValues("test-pool")); got != 1 {
		t.Fatalf("failed = %v, want 1", got)
	}
	if got := testutil.ToFloat64(PoolReady.WithLabelValues("test-pool")); got != 0 {
		t.Fatalf("ready = %v, want 0", got)
	}

	ObservePoolStatus("test-pool", 6, 0, true)
	if got := testutil.ToFloat64(PoolReady.WithLabelValues("test-pool")); got != 1 {
		t.Fatalf("ready = %v, want 1", got)
	}

	DeletePoolMetrics("test-pool")
	if got := testutil.ToFloat64(PoolProjectedNamespaces.WithLabelValues("test-pool")); got != 0 {
		t.Fatalf("after delete projected = %v, want 0", got)
	}
	DeletePoolMetrics("test-pool")
}

func TestDatasetVersionsAggregation(t *testing.T) {
	ObserveDatasetVersions("ClusterDataset/a", "pool-a", map[string]int{"Ready": 2, "Preparing": 1})
	ObserveDatasetVersions("ClusterDataset/b", "pool-a", map[string]int{"Ready": 1, "Deprecated": 1})

	if got := testutil.ToFloat64(DatasetVersions.WithLabelValues("pool-a", "Ready")); got != 3 {
		t.Fatalf("Ready = %v, want 3", got)
	}
	if got := testutil.ToFloat64(DatasetVersions.WithLabelValues("pool-a", "Deprecated")); got != 1 {
		t.Fatalf("Deprecated = %v, want 1", got)
	}

	DeleteDatasetVersions("ClusterDataset/a")
	if got := testutil.ToFloat64(DatasetVersions.WithLabelValues("pool-a", "Ready")); got != 1 {
		t.Fatalf("Ready after delete = %v, want 1", got)
	}
	DeleteDatasetVersions("ClusterDataset/b")
	if got := testutil.ToFloat64(DatasetVersions.WithLabelValues("pool-a", "Ready")); got != 0 {
		t.Fatalf("Ready after all deleted = %v, want 0", got)
	}
}

func TestObserveDeprecatedMount(t *testing.T) {
	before := testutil.ToFloat64(WebhookDeprecatedMounts.WithLabelValues("ds-old", "v1"))
	ObserveDeprecatedMount("ds-old", "v1")
	after := testutil.ToFloat64(WebhookDeprecatedMounts.WithLabelValues("ds-old", "v1"))
	if after != before+1 {
		t.Fatalf("deprecated mount counter = %v, want %v", after, before+1)
	}
}

func BenchmarkObserveDatasetVersions(b *testing.B) {
	for i := range 1000 {
		key := "ClusterDataset/bench-" + string(rune('a'+i%26)) + "-" + string(rune('0'+i%10))
		ObserveDatasetVersions(key, "bench-pool", map[string]int{"Ready": 2, "Preparing": 1})
	}
	b.ResetTimer()
	for b.Loop() {
		ObserveDatasetVersions("ClusterDataset/hot", "bench-pool", map[string]int{"Ready": 3, "Deprecated": 1})
	}
	b.StopTimer()
	DeleteDatasetVersions("ClusterDataset/hot")
}
