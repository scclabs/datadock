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

package controller

import (
	"context"
	"fmt"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/metrics"
)

func summarizeDatasetVersions(metricKey, poolRef string, versions []datadockv1alpha1.DatasetVersion) int32 {
	var ready int32
	stateCounts := make(map[string]int, 3)
	for _, v := range versions {
		state := string(v.State)
		if state == "" {
			state = string(datadockv1alpha1.VersionStatePreparing)
		}
		stateCounts[state]++
		if v.Mountable() {
			ready++
		}
	}
	metrics.ObserveDatasetVersions(metricKey, poolRef, stateCounts)
	return ready
}

func evaluateDatasetConditions(
	ctx context.Context,
	reader client.Reader,
	poolRef string,
	wantPurpose datadockv1alpha1.PoolPurpose,
	wrongPurposeReason string,
	generation int64,
	ready int32,
) (metav1.Condition, metav1.Condition, error) {
	poolCond := metav1.Condition{Type: datadockv1alpha1.DatasetConditionPoolResolved, ObservedGeneration: generation}
	pool := &datadockv1alpha1.ClusterDatasetPool{}
	err := reader.Get(ctx, types.NamespacedName{Name: poolRef}, pool)
	switch {
	case apierrors.IsNotFound(err):
		poolCond.Status, poolCond.Reason = metav1.ConditionFalse, "PoolNotFound"
		poolCond.Message = fmt.Sprintf("ClusterDatasetPool %q not found", poolRef)
	case err != nil:
		return metav1.Condition{}, metav1.Condition{}, err
	case pool.EffectivePurpose() != wantPurpose:
		poolCond.Status, poolCond.Reason = metav1.ConditionFalse, wrongPurposeReason
		poolCond.Message = fmt.Sprintf("ClusterDatasetPool %q has purpose %s", pool.Name, pool.EffectivePurpose())
	case !pool.DeletionTimestamp.IsZero():
		poolCond.Status, poolCond.Reason = metav1.ConditionFalse, "PoolDeleting"
		poolCond.Message = fmt.Sprintf("ClusterDatasetPool %q is being deleted", pool.Name)
	default:
		poolCond.Status, poolCond.Reason, poolCond.Message = metav1.ConditionTrue, "Resolved", ""
	}

	readyCond := metav1.Condition{Type: datadockv1alpha1.DatasetConditionReady, ObservedGeneration: generation}
	switch {
	case poolCond.Status != metav1.ConditionTrue:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, poolCond.Reason, poolCond.Message
	case ready == 0:
		readyCond.Status, readyCond.Reason, readyCond.Message = metav1.ConditionFalse, "NoReadyVersion", "no version is Ready or Deprecated"
	default:
		readyCond.Status, readyCond.Reason = metav1.ConditionTrue, "Ready"
		readyCond.Message = fmt.Sprintf("%d mountable version(s)", ready)
	}
	return poolCond, readyCond, nil
}
