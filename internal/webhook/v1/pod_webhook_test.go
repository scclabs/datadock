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
	"encoding/json"
	"fmt"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

const selLabel = "datadock.test/enabled"

var podSeq int

func pool(name string) *datadockv1alpha1.ClusterDatasetPool {
	return &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{selLabel: "true"}},
			Capacity:          resource.MustParse("10Ti"),
			Source: datadockv1alpha1.PoolVolumeSource{NFS: &datadockv1alpha1.NFSPoolSource{
				Server: "nfs.example", Path: "/public/published",
			}},
		},
	}
}

func dataset(name, poolName string, versions ...datadockv1alpha1.DatasetVersion) *datadockv1alpha1.ClusterDataset {
	return &datadockv1alpha1.ClusterDataset{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       datadockv1alpha1.ClusterDatasetSpec{DisplayName: name, PoolRef: poolName, Versions: versions},
	}
}

func ver(v string, s datadockv1alpha1.DatasetVersionState) datadockv1alpha1.DatasetVersion {
	return datadockv1alpha1.DatasetVersion{Version: v, State: s}
}

func podWith(ns, mountsJSON string, containers ...string) *corev1.Pod {
	podSeq++
	if len(containers) == 0 {
		containers = []string{"main"}
	}
	p := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: fmt.Sprintf("pod-%d", podSeq), Namespace: ns,
	}}
	if mountsJSON != "" {
		p.Annotations = map[string]string{datadockv1alpha1.AnnotationMounts: mountsJSON}
	}
	for _, c := range containers {
		p.Spec.Containers = append(p.Spec.Containers, corev1.Container{Name: c, Image: "busybox"})
	}
	return p
}

func envOf(c corev1.Container) map[string]string {
	m := map[string]string{}
	for _, e := range c.Env {
		m[e.Name] = e.Value
	}
	return m
}

var _ = Describe("Pod mutator", Ordered, func() {
	const tenant = "ws-tenant"
	const outsider = "ws-outsider"

	BeforeAll(func() {
		Expect(k8sClient.Create(ctx, pool("pub"))).To(Succeed())
		Expect(k8sClient.Create(ctx, pool("pub2"))).To(Succeed())
		Expect(k8sClient.Create(ctx, dataset("fineweb-edu", "pub",
			ver("v1", datadockv1alpha1.VersionStateReady),
			ver("v0", datadockv1alpha1.VersionStateDeprecated),
			ver("v2", datadockv1alpha1.VersionStatePreparing)))).To(Succeed())
		ds := dataset("llama3-eval", "pub", ver("2026Q4", datadockv1alpha1.VersionStateReady))
		ds.Spec.DefaultVersion = "2026Q4"
		Expect(k8sClient.Create(ctx, ds)).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{
			Name: tenant, Labels: map[string]string{selLabel: "true"}}})).To(Succeed())
		Expect(k8sClient.Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: outsider}})).To(Succeed())
	})

	It("leaves pods without the annotation alone", func() {
		p := podWith(tenant, "")
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Volumes).To(BeEmpty())
		Expect(p.Annotations).NotTo(HaveKey(datadockv1alpha1.AnnotationInjected))
	})

	It("merges datasets of one pool into a single read-only volume", func() {
		p := podWith(tenant, `[
			{"name":"fineweb-edu","version":"v1","mountPath":"/dataset/fineweb"},
			{"name":"llama3-eval","mountPath":"/dataset/eval"}
		]`, "trainer", "sidecar")
		p.Spec.InitContainers = []corev1.Container{{Name: "init", Image: "busybox"}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())

		Expect(p.Spec.Volumes).To(HaveLen(1))
		v := p.Spec.Volumes[0]
		Expect(v.Name).To(Equal("datadock-pool-pub"))
		Expect(v.PersistentVolumeClaim.ClaimName).To(Equal("datadock-pool-pub"))
		Expect(v.PersistentVolumeClaim.ReadOnly).To(BeTrue())

		for _, c := range p.Spec.Containers {
			Expect(c.VolumeMounts).To(ConsistOf(
				corev1.VolumeMount{Name: "datadock-pool-pub", MountPath: "/dataset/fineweb", SubPath: "fineweb-edu/v1", ReadOnly: true},
				corev1.VolumeMount{Name: "datadock-pool-pub", MountPath: "/dataset/eval", SubPath: "llama3-eval/2026Q4", ReadOnly: true},
			))
			Expect(envOf(c)).To(Equal(map[string]string{
				"DATASET_FINEWEB_EDU_DIR": "/dataset/fineweb",
				"DATASET_LLAMA3_EVAL_DIR": "/dataset/eval",
			}))
		}
		Expect(p.Spec.InitContainers[0].VolumeMounts).To(BeEmpty())

		Expect(p.Annotations[datadockv1alpha1.AnnotationInjected]).To(Equal("true"))
		var resolved []datadockv1alpha1.ResolvedMount
		Expect(json.Unmarshal([]byte(p.Annotations[datadockv1alpha1.AnnotationResolved]), &resolved)).To(Succeed())
		Expect(resolved).To(HaveLen(2))
		Expect(resolved[1].Version).To(Equal("2026Q4"))
	})

	It("mounts a whole pool without a subPath", func() {
		p := podWith(tenant, `[{"pool":"pub","mountPath":"/datasets"}]`)
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Containers[0].VolumeMounts).To(ConsistOf(
			corev1.VolumeMount{Name: "datadock-pool-pub", MountPath: "/datasets", ReadOnly: true}))
		Expect(envOf(p.Spec.Containers[0])).To(HaveKeyWithValue("DATADOCK_POOL_PUB_DIR", "/datasets"))
	})

	It("mounts every available pool for the wildcard", func() {
		p := podWith(tenant, `[{"pool":"*","mountPath":"/datasets","containerNames":["dev"]}]`, "dev", "other")
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.Volumes).To(HaveLen(2))
		Expect(p.Spec.Containers[0].VolumeMounts).To(ConsistOf(
			corev1.VolumeMount{Name: "datadock-pool-pub", MountPath: "/datasets/pub", ReadOnly: true},
			corev1.VolumeMount{Name: "datadock-pool-pub2", MountPath: "/datasets/pub2", ReadOnly: true}))
		Expect(envOf(p.Spec.Containers[0])).To(HaveKeyWithValue("DATADOCK_DATASETS_DIR", "/datasets"))
		Expect(p.Spec.Containers[1].VolumeMounts).To(BeEmpty())
	})

	It("injects listed init containers and keeps user env", func() {
		p := podWith(tenant, `[{"name":"fineweb-edu","version":"v0","mountPath":"/d","containerNames":["init"]}]`)
		p.Spec.InitContainers = []corev1.Container{{Name: "init", Image: "busybox",
			Env: []corev1.EnvVar{{Name: "DATASET_FINEWEB_EDU_DIR", Value: "/custom"}}}}
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		Expect(p.Spec.InitContainers[0].VolumeMounts).To(HaveLen(1))
		Expect(envOf(p.Spec.InitContainers[0])).To(HaveKeyWithValue("DATASET_FINEWEB_EDU_DIR", "/custom"))
		Expect(p.Spec.Containers[0].VolumeMounts).To(BeEmpty())
	})

	DescribeTable("rejects invalid requests",
		func(ns, mountsJSON, msg string, mutate func(*corev1.Pod)) {
			p := podWith(ns, mountsJSON)
			if mutate != nil {
				mutate(p)
			}
			err := k8sClient.Create(ctx, p)
			Expect(err).To(HaveOccurred())
			Expect(err.Error()).To(ContainSubstring(msg))
		},
		Entry("preparing version", tenant, `[{"name":"fineweb-edu","version":"v2","mountPath":"/d"}]`, "is Preparing", nil),
		Entry("missing dataset", tenant, `[{"name":"nope","mountPath":"/d"}]`, `ClusterDataset "nope" not found`, nil),
		Entry("missing version", tenant, `[{"name":"fineweb-edu","version":"v9","mountPath":"/d"}]`, "has no version", nil),
		Entry("no default version", tenant, `[{"name":"fineweb-edu","mountPath":"/d"}]`, "no defaultVersion", nil),
		Entry("unselected namespace", outsider, `[{"name":"llama3-eval","mountPath":"/d"}]`, "not available in namespace", nil),
		Entry("wildcard without pools", outsider, `[{"pool":"*","mountPath":"/d"}]`, "no ClusterDatasetPool is available", nil),
		Entry("system path", tenant, `[{"pool":"pub","mountPath":"/etc"}]`, "system directory", nil),
		Entry("nested mounts", tenant, `[{"pool":"pub","mountPath":"/d"},{"name":"llama3-eval","mountPath":"/d/eval"}]`, "overlaps", nil),
		Entry("duplicate dataset", tenant, `[{"name":"llama3-eval","mountPath":"/a"},{"name":"llama3-eval","mountPath":"/b"}]`, "more than once", nil),
		Entry("bad json", tenant, `{"name":"x"}`, "JSON array", nil),
		Entry("unknown container", tenant, `[{"pool":"pub","mountPath":"/d","containerNames":["ghost"]}]`, `"ghost" not found`, nil),
		Entry("existing mount overlap", tenant, `[{"pool":"pub","mountPath":"/data"}]`, "overlaps", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "scratch", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{Name: "scratch", MountPath: "/data/tmp"}}
		}),
		Entry("conflicting volume name", tenant, `[{"pool":"pub","mountPath":"/data"}]`, "reserved datadock volume", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{Name: "datadock-pool-pub", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
		}),
		Entry("forged injected annotation bypass", tenant, `[{"name":"fineweb-edu","version":"v2","mountPath":"/d"}]`, "must not be set", func(p *corev1.Pod) {
			p.Annotations[datadockv1alpha1.AnnotationInjected] = "true"
		}),
		Entry("forged resolved annotation", tenant, `[{"name":"llama3-eval","mountPath":"/d"}]`, "must not be set", func(p *corev1.Pod) {
			p.Annotations[datadockv1alpha1.AnnotationResolved] = "[]"
		}),
		Entry("sneaky writable volume referencing shadow claim", tenant, `[{"name":"llama3-eval","mountPath":"/d"}]`, "referencing datadock claim", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{
				Name: "sneaky",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: "datadock-pool-pub", ReadOnly: false,
				}},
			}}
		}),
		Entry("sneaky volumeMount referencing reserved volume name", tenant, `[{"name":"llama3-eval","mountPath":"/d"}]`, "reserved datadock volume", func(p *corev1.Pod) {
			p.Spec.Volumes = []corev1.Volume{{
				Name: "datadock-pool-pub",
				VolumeSource: corev1.VolumeSource{PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
					ClaimName: "datadock-pool-pub", ReadOnly: false,
				}},
			}}
			p.Spec.Containers[0].VolumeMounts = []corev1.VolumeMount{{
				Name: "datadock-pool-pub", MountPath: "/evil", ReadOnly: false,
			}}
		}),
		Entry("system subdirectory mountPath", tenant, `[{"pool":"pub","mountPath":"/etc/passwd"}]`, "system directory", nil),
		Entry("path traversal dataset name", tenant, `[{"name":"../secret","mountPath":"/d"}]`, "valid DNS label", nil),
	)
})

var _ = Describe("CRD validating webhooks", func() {
	It("validates tenant-managed pools and CSI isolation placeholders", func() {
		p := pool("tenant-nfs-pool")
		p.Spec.Purpose = datadockv1alpha1.PoolPurposeTenantManaged
		Expect(k8sClient.Create(ctx, p)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, p) })

		badCSI := pool("tenant-csi-no-ns")
		badCSI.Spec.Purpose = datadockv1alpha1.PoolPurposeTenantManaged
		badCSI.Spec.Source = datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
			Driver:           "cephfs.csi.ceph.com",
			VolumeAttributes: map[string]string{"rootPath": "/shared"},
		}}
		err := k8sClient.Create(ctx, badCSI)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("{namespace}"))
	})

	It("enforces subPath, custom envName, disableEnv, restricted dataset access, and tenant Dataset mounts", func() {
		testNS := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "feat-tenant", Labels: map[string]string{selLabel: "true"}}}
		Expect(k8sClient.Create(ctx, testNS)).To(Succeed())

		openPool := pool("feat-open-pub")
		Expect(k8sClient.Create(ctx, openPool)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, openPool) })

		openDS := &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: "feat-open-ds"},
			Spec: datadockv1alpha1.ClusterDatasetSpec{
				DisplayName:    "Open DS",
				PoolRef:        "feat-open-pub",
				DefaultVersion: "v1",
				Versions:       []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
			},
		}
		Expect(k8sClient.Create(ctx, openDS)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, openDS) })

		restrictedPool := pool("restricted-pub")
		allowWhole := false
		restrictedPool.Spec.AllowWholePoolMount = &allowWhole
		Expect(k8sClient.Create(ctx, restrictedPool)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, restrictedPool) })

		// Whole-pool mount on restrictedPool is denied.
		wp := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "wp-", Namespace: "feat-tenant",
				Annotations: map[string]string{datadockv1alpha1.AnnotationMounts: `[{"pool":"restricted-pub","mountPath":"/all"}]`},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
		}
		err := k8sClient.Create(ctx, wp)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("does not allow whole-pool mounts"))

		// Dataset with namespaceSelector on a pool with allowWholePoolMount=true is rejected.
		badDS := &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: "restricted-on-open"},
			Spec: datadockv1alpha1.ClusterDatasetSpec{
				DisplayName:       "Restricted",
				PoolRef:           "feat-open-pub",
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "gold"}},
				Versions:          []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
			},
		}
		err = k8sClient.Create(ctx, badDS)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("allowWholePoolMount=false"))

		// Dataset with namespaceSelector on restrictedPool succeeds; non-matching ns is denied.
		goodDS := &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: "restricted-ds"},
			Spec: datadockv1alpha1.ClusterDatasetSpec{
				DisplayName:       "Restricted",
				PoolRef:           "restricted-pub",
				DefaultVersion:    "v1",
				NamespaceSelector: &metav1.LabelSelector{MatchLabels: map[string]string{"tier": "gold"}},
				Versions:          []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
			},
		}
		Expect(k8sClient.Create(ctx, goodDS)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, goodDS) })

		deniedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "denied-", Namespace: "feat-tenant",
				Annotations: map[string]string{datadockv1alpha1.AnnotationMounts: `[{"name":"restricted-ds","mountPath":"/d"}]`},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
		}
		err = k8sClient.Create(ctx, deniedPod)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("not accessible"))

		// SubPath + custom envName + disableEnv on standard public dataset.
		subPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "sub-", Namespace: "feat-tenant",
				Annotations: map[string]string{
					datadockv1alpha1.AnnotationMounts: `[{"name":"feat-open-ds","version":"v1","subPath":"train/en","mountPath":"/data/train","envName":"MY_TRAIN"},{"name":"feat-open-ds","version":"v1","subPath":"val/en","mountPath":"/data/val","disableEnv":true}]`,
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
		}
		Expect(k8sClient.Create(ctx, subPod)).To(Succeed())
		Expect(subPod.Spec.Containers[0].VolumeMounts).To(HaveLen(2))
		Expect(subPod.Spec.Containers[0].VolumeMounts[0].SubPath).To(Equal("feat-open-ds/v1/train/en"))
		Expect(subPod.Spec.Containers[0].VolumeMounts[1].SubPath).To(Equal("feat-open-ds/v1/val/en"))
		Expect(subPod.Spec.Containers[0].Env).To(Equal([]corev1.EnvVar{{Name: "MY_TRAIN", Value: "/data/train"}}))

		// Tenant-managed Dataset mount.
		tPool := pool("tenant-mount-pool")
		tPool.Spec.Purpose = datadockv1alpha1.PoolPurposeTenantManaged
		Expect(k8sClient.Create(ctx, tPool)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, tPool) })

		tDS := &datadockv1alpha1.Dataset{
			ObjectMeta: metav1.ObjectMeta{Name: "private-corpus", Namespace: "feat-tenant"},
			Spec: datadockv1alpha1.DatasetSpec{
				DisplayName:    "Private Corpus",
				PoolRef:        "tenant-mount-pool",
				DefaultVersion: "v1",
				Versions:       []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}},
			},
		}
		Expect(k8sClient.Create(ctx, tDS)).To(Succeed())
		DeferCleanup(func() { _ = k8sClient.Delete(ctx, tDS) })

		tPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				GenerateName: "tenant-", Namespace: "feat-tenant",
				Annotations: map[string]string{
					datadockv1alpha1.AnnotationMounts: `[{"kind":"Dataset","name":"private-corpus","mountPath":"/data/priv"}]`,
				},
			},
			Spec: corev1.PodSpec{Containers: []corev1.Container{{Name: "app", Image: "busybox"}}},
		}
		Expect(k8sClient.Create(ctx, tPod)).To(Succeed())
		Expect(tPod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName).To(Equal("datadock-pool-tenant-mount-pool"))
		Expect(tPod.Spec.Containers[0].VolumeMounts[0].SubPath).To(Equal("private-corpus/v1"))
	})

	It("rejects unknown volume handle placeholders", func() {
		p := pool("bad-template")
		p.Spec.Source = datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
			Driver: "x.csi", VolumeHandleTemplate: "{namespace}-{cluster}",
		}}
		err := k8sClient.Create(ctx, p)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("only {pool} and {namespace}"))
	})

	It("rejects rw mountOptions, unclean NFS paths, and incomplete CSI secret refs", func() {
		pRW := pool("rw-pool")
		pRW.Spec.MountOptions = []string{"vers=3,rw"}
		err := k8sClient.Create(ctx, pRW)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`must not contain "rw"`))

		pNFS := pool("bad-nfs-path")
		pNFS.Spec.Source.NFS.Path = "/public/../secret"
		err = k8sClient.Create(ctx, pNFS)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("clean absolute path"))

		pCSI := pool("bad-csi-secret")
		pCSI.Spec.Source = datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
			Driver:               "csi.juicefs.com",
			NodePublishSecretRef: &corev1.SecretReference{Name: "secret-only"},
		}}
		err = k8sClient.Create(ctx, pCSI)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("must specify both name and namespace"))
	})

	It("requires an existing pool", func() {
		err := k8sClient.Create(ctx, dataset("orphan", "missing-pool", ver("v1", datadockv1alpha1.VersionStateReady)))
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring(`"missing-pool" not found`))
	})

	It("protects published versions", func() {
		p3 := pool("pub3")
		// Select no tenant so the wildcard spec does not see this pool.
		p3.Spec.NamespaceSelector = &metav1.LabelSelector{MatchLabels: map[string]string{"none": "none"}}
		Expect(k8sClient.Create(ctx, p3)).To(Succeed())
		d := dataset("immutable", "pub3", ver("v1", datadockv1alpha1.VersionStateReady), ver("v2", datadockv1alpha1.VersionStatePreparing))
		Expect(k8sClient.Create(ctx, d)).To(Succeed())

		cur := &datadockv1alpha1.ClusterDataset{}
		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions = cur.Spec.Versions[1:]
		err := k8sClient.Update(ctx, cur)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cannot be removed"))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions[0].State = datadockv1alpha1.VersionStatePreparing
		err = k8sClient.Update(ctx, cur)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cannot go back to Preparing"))

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions[0].State = datadockv1alpha1.VersionStateDeprecated
		cur.Spec.Versions = cur.Spec.Versions[:1]
		Expect(k8sClient.Update(ctx, cur)).To(Succeed())

		Expect(k8sClient.Get(ctx, client.ObjectKeyFromObject(d), cur)).To(Succeed())
		cur.Spec.Versions[0].State = datadockv1alpha1.VersionStatePreparing
		err = k8sClient.Update(ctx, cur)
		Expect(err).To(HaveOccurred())
		Expect(err.Error()).To(ContainSubstring("cannot go back to Preparing"))
	})
})
