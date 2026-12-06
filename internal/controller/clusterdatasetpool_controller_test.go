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
	"fmt"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

const (
	timeout  = 20 * time.Second
	interval = 200 * time.Millisecond
)

var seq int

func uniq(prefix string) string {
	seq++
	return fmt.Sprintf("%s-%d", prefix, seq)
}

func newPool(name, label string) *datadockv1alpha1.ClusterDatasetPool {
	return &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{label: "true"}},
			Capacity:          resource.MustParse("100Ti"),
			MountOptions:      []string{"vers=3"},
			Source: datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
				Driver:           "nfs.csi.k8s.io",
				VolumeAttributes: map[string]string{"server": "nfs", "share": "/pub"},
			}},
		},
	}
}

func newNamespace(name string, labels map[string]string) *corev1.Namespace {
	return &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels}}
}

func getPVC(ns, pool string) func() (*corev1.PersistentVolumeClaim, error) {
	return func() (*corev1.PersistentVolumeClaim, error) {
		pvc := &corev1.PersistentVolumeClaim{}
		err := k8sClient.Get(ctx, types.NamespacedName{Namespace: ns, Name: "datadock-pool-" + pool}, pvc)
		return pvc, err
	}
}

func getPV(pool, ns string) func() (*corev1.PersistentVolume, error) {
	return func() (*corev1.PersistentVolume, error) {
		pv := &corev1.PersistentVolume{}
		err := k8sClient.Get(ctx, types.NamespacedName{Name: "pv-datadock-" + pool + "-" + ns}, pv)
		return pv, err
	}
}

var _ = Describe("ClusterDatasetPool controller", func() {
	It("projects a pool into selected namespaces only", func() {
		label := "datadock.test/" + uniq("sel")
		pool := newPool(uniq("pool"), label)
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())

		selected := newNamespace(uniq("ws"), map[string]string{label: "true"})
		other := newNamespace(uniq("other"), nil)
		excluded := newNamespace("excluded-ns", map[string]string{label: "true"})
		Expect(k8sClient.Create(ctx, selected)).To(Succeed())
		Expect(k8sClient.Create(ctx, other)).To(Succeed())
		Expect(k8sClient.Create(ctx, excluded)).To(Succeed())

		By("creating the shadow PV and PVC")
		var pv *corev1.PersistentVolume
		Eventually(func(g Gomega) {
			var err error
			pv, err = getPV(pool.Name, selected.Name)()
			g.Expect(err).NotTo(HaveOccurred())
		}, timeout, interval).Should(Succeed())
		Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
		Expect(pv.Spec.AccessModes).To(ConsistOf(corev1.ReadOnlyMany))
		Expect(pv.Spec.MountOptions).To(Equal([]string{"vers=3", "ro"}))
		Expect(pv.Spec.CSI.ReadOnly).To(BeTrue())
		Expect(pv.Spec.CSI.VolumeHandle).To(Equal(fmt.Sprintf("datadock-%s-%s", pool.Name, selected.Name)))
		Expect(pv.Spec.ClaimRef.Namespace).To(Equal(selected.Name))
		Expect(pv.Spec.StorageClassName).To(Equal("datadock-static"))

		Eventually(getPVC(selected.Name, pool.Name), timeout, interval).Should(
			WithTransform(func(p *corev1.PersistentVolumeClaim) string { return p.Spec.VolumeName }, Equal(pv.Name)))

		By("skipping unselected and excluded namespaces")
		Consistently(func() bool {
			_, e1 := getPVC(other.Name, pool.Name)()
			_, e2 := getPVC(excluded.Name, pool.Name)()
			return apierrors.IsNotFound(e1) && apierrors.IsNotFound(e2)
		}, 2*time.Second, interval).Should(BeTrue())

		By("adding the finalizer and reporting status")
		Eventually(func(g Gomega) {
			p := &datadockv1alpha1.ClusterDatasetPool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), p)).To(Succeed())
			g.Expect(p.Finalizers).To(ContainElement(datadockv1alpha1.FinalizerPoolProtection))
			g.Expect(meta.IsStatusConditionTrue(p.Status.Conditions, datadockv1alpha1.PoolConditionReady)).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		By("removing the projection when the namespace stops matching")
		ns := &corev1.Namespace{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(selected), ns)).To(Succeed())
		delete(ns.Labels, label)
		Expect(k8sClient.Update(ctx, ns)).To(Succeed())
		Eventually(func() bool {
			pvc, err := getPVC(selected.Name, pool.Name)()
			return apierrors.IsNotFound(err) || (err == nil && !pvc.DeletionTimestamp.IsZero())
		}, timeout, interval).Should(BeTrue())

		// envtest has no pvc-protection controller; release the finalizer by hand.
		pvc, err := getPVC(selected.Name, pool.Name)()
		if err == nil {
			pvc.Finalizers = nil
			Expect(k8sClient.Update(ctx, pvc)).To(Succeed())
		}
		Eventually(func() bool {
			pv, err := getPV(pool.Name, selected.Name)()
			return apierrors.IsNotFound(err) || (err == nil && !pv.DeletionTimestamp.IsZero())
		}, timeout, interval).Should(BeTrue())
	})

	It("re-arms a Released volume when its claim is recreated", func() {
		label := "datadock.test/" + uniq("rel")
		pool := newPool(uniq("pool"), label)
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		ns := newNamespace(uniq("ws"), map[string]string{label: "true"})
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		Eventually(getPV(pool.Name, ns.Name), timeout, interval).ShouldNot(BeNil())
		Eventually(getPVC(ns.Name, pool.Name), timeout, interval).ShouldNot(BeNil())

		By("simulating a binder that bound the PV to an old claim UID")
		Eventually(func(g Gomega) {
			pv, err := getPV(pool.Name, ns.Name)()
			g.Expect(err).NotTo(HaveOccurred())
			pv.Status.Phase = corev1.VolumeReleased
			g.Expect(k8sClient.Status().Update(ctx, pv)).To(Succeed())
		}, timeout, interval).Should(Succeed())
		Eventually(func(g Gomega) {
			pv, err := getPV(pool.Name, ns.Name)()
			g.Expect(err).NotTo(HaveOccurred())
			pv.Spec.ClaimRef.UID = "stale-uid"
			g.Expect(k8sClient.Update(ctx, pv)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			pv, err := getPV(pool.Name, ns.Name)()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pv.Spec.ClaimRef).NotTo(BeNil())
			g.Expect(string(pv.Spec.ClaimRef.UID)).To(BeEmpty())
			g.Expect(pv.Spec.ClaimRef.Name).To(Equal("datadock-pool-" + pool.Name))
		}, timeout, interval).Should(Succeed())
	})

	It("reports unmanaged claims instead of adopting them", func() {
		label := "datadock.test/" + uniq("conf")
		pool := newPool(uniq("pool"), label)
		ns := newNamespace(uniq("ws"), map[string]string{label: "true"})
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())
		squatter := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{Namespace: ns.Name, Name: "datadock-pool-" + pool.Name},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				}},
			},
		}
		Expect(k8sClient.Create(ctx, squatter)).To(Succeed())
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())

		Eventually(func(g Gomega) {
			p := &datadockv1alpha1.ClusterDatasetPool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), p)).To(Succeed())
			g.Expect(p.Status.FailedNamespaces).To(ContainElement(ns.Name))
			g.Expect(meta.IsStatusConditionTrue(p.Status.Conditions, datadockv1alpha1.PoolConditionDegraded)).To(BeTrue())
		}, timeout, interval).Should(Succeed())
		got := &corev1.PersistentVolumeClaim{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(squatter), got)).To(Succeed())
		Expect(got.Labels).NotTo(HaveKey(datadockv1alpha1.LabelManaged))
	})

	It("blocks pool deletion while datasets reference it", func() {
		label := "datadock.test/" + uniq("del")
		pool := newPool(uniq("pool"), label)
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		ds := &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: uniq("ds")},
			Spec: datadockv1alpha1.ClusterDatasetSpec{
				DisplayName: "d", PoolRef: pool.Name,
				Versions: []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
			},
		}
		Expect(k8sClient.Create(ctx, ds)).To(Succeed())

		Eventually(func(g Gomega) {
			d := &datadockv1alpha1.ClusterDataset{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(ds), d)).To(Succeed())
			g.Expect(d.Status.ReadyVersions).To(Equal(int32(1)))
			g.Expect(meta.IsStatusConditionTrue(d.Status.Conditions, datadockv1alpha1.DatasetConditionReady)).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		Eventually(func() []string {
			p := &datadockv1alpha1.ClusterDatasetPool{}
			_ = k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), p)
			return p.Finalizers
		}, timeout, interval).Should(ContainElement(datadockv1alpha1.FinalizerPoolProtection))
		Expect(k8sClient.Delete(ctx, pool)).To(Succeed())

		Eventually(func(g Gomega) {
			p := &datadockv1alpha1.ClusterDatasetPool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), p)).To(Succeed())
			g.Expect(meta.IsStatusConditionTrue(p.Status.Conditions, datadockv1alpha1.PoolConditionDeletionBlocked)).To(BeTrue())
		}, timeout, interval).Should(Succeed())

		Expect(k8sClient.Delete(ctx, ds)).To(Succeed())
		Eventually(func() bool {
			err := k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), &datadockv1alpha1.ClusterDatasetPool{})
			return apierrors.IsNotFound(err)
		}, timeout, interval).Should(BeTrue())
	})

	It("repairs drifted ReadOnlyMany accessModes, Retain policy, and MountOptions on shadow PV", func() {
		label := "datadock.test/" + uniq("drift")
		pool := newPool(uniq("pool"), label)
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())
		ns := newNamespace(uniq("ws"), map[string]string{label: "true"})
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		Eventually(getPV(pool.Name, ns.Name), timeout, interval).ShouldNot(BeNil())

		By("tampering with PV accessModes, reclaim policy, and mountOptions")
		Eventually(func(g Gomega) {
			pv, err := getPV(pool.Name, ns.Name)()
			g.Expect(err).NotTo(HaveOccurred())
			pv.Spec.AccessModes = []corev1.PersistentVolumeAccessMode{corev1.ReadWriteMany}
			pv.Spec.PersistentVolumeReclaimPolicy = corev1.PersistentVolumeReclaimDelete
			pv.Spec.MountOptions = []string{"rw"}
			g.Expect(k8sClient.Update(ctx, pv)).To(Succeed())
		}, timeout, interval).Should(Succeed())

		Eventually(func(g Gomega) {
			pv, err := getPV(pool.Name, ns.Name)()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pv.Spec.AccessModes).To(Equal([]corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}))
			g.Expect(pv.Spec.PersistentVolumeReclaimPolicy).To(Equal(corev1.PersistentVolumeReclaimRetain))
			g.Expect(pv.Spec.MountOptions).To(Equal([]string{"vers=3", "ro"}))
		}, timeout, interval).Should(Succeed())
	})

	It("ignores decoy PVCs carrying managed/pool labels in the same namespace", func() {
		label := "datadock.test/" + uniq("decoy")
		pool := newPool(uniq("pool"), label)
		ns := newNamespace(uniq("ws"), map[string]string{label: "true"})
		Expect(k8sClient.Create(ctx, ns)).To(Succeed())

		decoy := &corev1.PersistentVolumeClaim{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: ns.Name,
				Name:      "decoy",
				Labels: map[string]string{
					datadockv1alpha1.LabelManaged:  datadockv1alpha1.LabelManagedValue,
					datadockv1alpha1.LabelPool:     pool.Name,
					datadockv1alpha1.LabelTargetNS: ns.Name,
				},
			},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources: corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse("1Gi"),
				}},
			},
		}
		Expect(k8sClient.Create(ctx, decoy)).To(Succeed())
		Expect(k8sClient.Create(ctx, pool)).To(Succeed())

		Eventually(func(g Gomega) {
			pvc, err := getPVC(ns.Name, pool.Name)()
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pvc.Spec.VolumeName).To(Equal("pv-datadock-" + pool.Name + "-" + ns.Name))

			p := &datadockv1alpha1.ClusterDatasetPool{}
			g.Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(pool), p)).To(Succeed())
			g.Expect(p.Status.FailedNamespaces).To(BeEmpty())
			g.Expect(meta.IsStatusConditionTrue(p.Status.Conditions, datadockv1alpha1.PoolConditionReady)).To(BeTrue())
		}, timeout, interval).Should(Succeed())
	})
})
