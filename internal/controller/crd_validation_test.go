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
	"strings"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

var _ = Describe("CRD validation rules", func() {
	expectInvalid := func(err error, msg string) {
		ExpectWithOffset(1, err).To(HaveOccurred())
		ExpectWithOffset(1, err.Error()).To(ContainSubstring(msg))
	}

	// update retries on conflicts caused by the running controllers.
	update := func(obj client.Object, mutate func()) error {
		var err error
		for range 20 {
			if err = k8sClient.Get(ctx, client.ObjectKeyFromObject(obj), obj); err != nil {
				return err
			}
			mutate()
			if err = k8sClient.Update(ctx, obj); !apierrors.IsConflict(err) {
				return err
			}
		}
		return err
	}

	It("limits pool names to 49 characters", func() {
		p := newPool(strings.Repeat("a", 50), "x")
		expectInvalid(k8sClient.Create(ctx, p), "at most 49 characters")
	})

	It("requires exactly one backend", func() {
		p := newPool(uniq("pool"), "x")
		p.Spec.Source.NFS = &datadockv1alpha1.NFSPoolSource{Server: "s", Path: "/p"}
		expectInvalid(k8sClient.Create(ctx, p), "exactly one of csi or nfs")
	})

	It("requires {namespace} in the volume handle template", func() {
		p := newPool(uniq("pool"), "x")
		p.Spec.Source.CSI.VolumeHandleTemplate = "fixed-handle"
		expectInvalid(k8sClient.Create(ctx, p), "must contain {namespace}")
	})

	It("keeps the source, capacity and storage class immutable", func() {
		p := newPool(uniq("pool"), "x")
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(*p.Spec.StorageClassName).To(Equal("datadock-static"))
		Expect(p.Spec.Source.CSI.VolumeHandleTemplate).To(Equal("datadock-{pool}-{namespace}"))

		cur := &datadockv1alpha1.ClusterDatasetPool{ObjectMeta: metav1.ObjectMeta{Name: p.Name}}
		expectInvalid(update(cur, func() { cur.Spec.Source.CSI.Driver = "other.csi" }), "source is immutable")
		expectInvalid(update(cur, func() { cur.Spec.Capacity = resource.MustParse("1Ti") }), "capacity is immutable")
		Expect(update(cur, func() { cur.Spec.MountOptions = []string{"nconnect=8"} })).To(Succeed())
	})

	newDataset := func(name string, versions ...datadockv1alpha1.DatasetVersion) *datadockv1alpha1.ClusterDataset {
		return &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Spec: datadockv1alpha1.ClusterDatasetSpec{
				DisplayName: "d", PoolRef: "some-pool", Versions: versions,
			},
		}
	}

	It("validates dataset names and versions", func() {
		expectInvalid(k8sClient.Create(ctx, newDataset("Bad.Name", datadockv1alpha1.DatasetVersion{Version: "v1"})), "DNS label")
		expectInvalid(k8sClient.Create(ctx, newDataset(uniq("ds"), datadockv1alpha1.DatasetVersion{Version: "current"})), "reserved")
		expectInvalid(k8sClient.Create(ctx, newDataset(uniq("ds"), datadockv1alpha1.DatasetVersion{Version: "../x"})), "should match")
		expectInvalid(k8sClient.Create(ctx, newDataset(uniq("ds"),
			datadockv1alpha1.DatasetVersion{Version: "v1"}, datadockv1alpha1.DatasetVersion{Version: "v1"})), "Duplicate value")
	})

	It("rejects a defaultVersion that is missing or Preparing", func() {
		d := newDataset(uniq("ds"), datadockv1alpha1.DatasetVersion{Version: "v1"})
		d.Spec.DefaultVersion = "v1"
		expectInvalid(k8sClient.Create(ctx, d), "defaultVersion")
		d.Spec.DefaultVersion = "v2"
		expectInvalid(k8sClient.Create(ctx, d), "defaultVersion")
		d.Spec.Versions[0].State = datadockv1alpha1.VersionStateReady
		d.Spec.DefaultVersion = "v1"
		Expect(k8sClient.Create(ctx, d)).To(Succeed())
		Expect(d.Spec.Versions[0].State).To(Equal(datadockv1alpha1.VersionStateReady))

		cur := &datadockv1alpha1.ClusterDataset{ObjectMeta: metav1.ObjectMeta{Name: d.Name}}
		expectInvalid(update(cur, func() { cur.Spec.PoolRef = "another" }), "poolRef is immutable")
	})
})
