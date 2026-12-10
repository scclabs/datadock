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

// Package metrics defines Prometheus metrics for datadock controllers and webhooks.
package metrics

import (
	"maps"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	ctrlmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

const (
	metricNamespace = "datadock"
	labelPool       = "pool"

	// maxDeprecatedMetricSeries caps distinct (dataset, version) series to
	// protect Prometheus memory on large clusters.
	maxDeprecatedMetricSeries = 1024
	overflowLabelValue        = "_other"
)

// Webhook result labels.
const (
	ResultAllowed = "allowed"
	ResultMutated = "mutated"
	ResultDenied  = "denied"
	ResultErrored = "errored"
)

// Webhook denial reason labels.
const (
	ReasonNone                = "none"
	ReasonForgedAnnotation    = "forged_annotation"
	ReasonInvalidAnnotation   = "invalid_annotation"
	ReasonDatasetNotFound     = "dataset_not_found"
	ReasonVersionNotReady     = "version_not_ready"
	ReasonPoolNotFound        = "pool_not_found"
	ReasonPoolNotSelected     = "pool_not_selected"
	ReasonWholePoolDisallowed = "whole_pool_disallowed"
	ReasonDatasetAccessDenied = "dataset_access_denied"
	ReasonPathConflict        = "path_conflict"
	ReasonVolumeConflict      = "volume_conflict"
	ReasonOther               = "other"
)

var (
	// PoolProjectedNamespaces reports the number of bound shadow PVCs per pool.
	PoolProjectedNamespaces = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricNamespace,
		Name:      "pool_projected_namespaces",
		Help:      "Number of namespaces with a bound shadow PVC for the pool.",
	}, []string{labelPool})

	// PoolFailedNamespaces reports the number of namespaces where projection failed.
	PoolFailedNamespaces = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricNamespace,
		Name:      "pool_failed_namespaces",
		Help:      "Number of namespaces where pool projection failed.",
	}, []string{labelPool})

	// PoolReady reports whether a pool is Ready (1) or not (0).
	PoolReady = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricNamespace,
		Name:      "pool_ready",
		Help:      "Whether the ClusterDatasetPool is Ready (1) or not (0).",
	}, []string{labelPool})

	// DatasetVersions reports aggregated dataset version counts per pool and state.
	DatasetVersions = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: metricNamespace,
		Name:      "dataset_versions",
		Help:      "Total number of dataset versions by pool and lifecycle state.",
	}, []string{labelPool, "state"})

	// WebhookPodMutations counts pod admission outcomes by result and reason.
	WebhookPodMutations = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricNamespace,
		Name:      "webhook_pod_mutations_total",
		Help:      "Total number of pod mutation webhook requests by result and reason.",
	}, []string{"result", "reason"})

	// WebhookDeprecatedMounts counts mounts of Deprecated dataset versions.
	WebhookDeprecatedMounts = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: metricNamespace,
		Name:      "webhook_deprecated_mounts_total",
		Help:      "Total number of pod mounts targeting Deprecated dataset versions.",
	}, []string{"dataset", "version"})

	// WebhookDurationSeconds observes webhook handler latency.
	WebhookDurationSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Namespace: metricNamespace,
		Name:      "webhook_duration_seconds",
		Help:      "Duration of datadock admission webhook handling in seconds.",
		Buckets:   prometheus.DefBuckets,
	}, []string{"webhook"})
)

func init() {
	ctrlmetrics.Registry.MustRegister(
		PoolProjectedNamespaces,
		PoolFailedNamespaces,
		PoolReady,
		DatasetVersions,
		WebhookPodMutations,
		WebhookDeprecatedMounts,
		WebhookDurationSeconds,
	)
}

// ObservePoolStatus updates the pool status gauges.
func ObservePoolStatus(pool string, projected, failed int, ready bool) {
	PoolProjectedNamespaces.WithLabelValues(pool).Set(float64(projected))
	PoolFailedNamespaces.WithLabelValues(pool).Set(float64(failed))
	if ready {
		PoolReady.WithLabelValues(pool).Set(1)
	} else {
		PoolReady.WithLabelValues(pool).Set(0)
	}
}

// DeletePoolMetrics removes all per-pool gauge series when a pool is deleted.
func DeletePoolMetrics(pool string) {
	PoolProjectedNamespaces.DeleteLabelValues(pool)
	PoolFailedNamespaces.DeleteLabelValues(pool)
	PoolReady.DeleteLabelValues(pool)
}

var (
	depMu     sync.Mutex
	depSeries = map[[2]string]struct{}{}
)

// ObserveDeprecatedMount increments WebhookDeprecatedMounts with cardinality
// protection so huge dataset catalogs cannot cause unbounded series growth.
func ObserveDeprecatedMount(dataset, version string) {
	k := [2]string{dataset, version}
	depMu.Lock()
	if _, ok := depSeries[k]; !ok {
		if len(depSeries) >= maxDeprecatedMetricSeries {
			depMu.Unlock()
			WebhookDeprecatedMounts.WithLabelValues(overflowLabelValue, overflowLabelValue).Inc()
			return
		}
		depSeries[k] = struct{}{}
	}
	depMu.Unlock()
	WebhookDeprecatedMounts.WithLabelValues(dataset, version).Inc()
}

type datasetEntry struct {
	pool   string
	counts map[string]int
}

var (
	dsMu            sync.Mutex
	dsEntries       = map[string]datasetEntry{}
	poolStateTotals = map[[2]string]int{}
)

// ObserveDatasetVersions records the version-state counts for a single dataset
// (identified by a unique key such as "ClusterDataset/foo" or "Dataset/ns/foo")
// and incrementally updates the aggregated pool/state gauges in O(states) time
// without resetting existing series.
func ObserveDatasetVersions(key, pool string, counts map[string]int) {
	dsMu.Lock()
	defer dsMu.Unlock()

	if old, existed := dsEntries[key]; existed {
		for state, n := range old.counts {
			applyDeltaLocked(old.pool, state, -n)
		}
	}

	if len(counts) == 0 {
		delete(dsEntries, key)
		return
	}

	cp := make(map[string]int, len(counts))
	maps.Copy(cp, counts)
	dsEntries[key] = datasetEntry{pool: pool, counts: cp}
	for state, n := range cp {
		applyDeltaLocked(pool, state, n)
	}
}

// DeleteDatasetVersions removes a deleted dataset from the aggregated counts.
func DeleteDatasetVersions(key string) {
	ObserveDatasetVersions(key, "", nil)
}

func applyDeltaLocked(pool, state string, delta int) {
	if delta == 0 {
		return
	}
	k := [2]string{pool, state}
	next := poolStateTotals[k] + delta
	if next <= 0 {
		delete(poolStateTotals, k)
		DatasetVersions.DeleteLabelValues(pool, state)
		return
	}
	poolStateTotals[k] = next
	DatasetVersions.WithLabelValues(pool, state).Set(float64(next))
}
