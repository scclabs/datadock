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

package projector

import (
	"slices"
	"testing"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

func pool(src datadockv1alpha1.PoolVolumeSource, opts ...string) *datadockv1alpha1.ClusterDatasetPool {
	return &datadockv1alpha1.ClusterDatasetPool{
		ObjectMeta: metav1.ObjectMeta{Name: "public-main", UID: "uid-1"},
		Spec: datadockv1alpha1.ClusterDatasetPoolSpec{
			NamespaceSelector: &metav1.LabelSelector{},
			Capacity:          resource.MustParse("100Ti"),
			MountOptions:      opts,
			Source:            src,
		},
	}
}

func TestCSIProjection(t *testing.T) {
	secret := &corev1.SecretReference{Name: "ro", Namespace: "datadock-system"}
	p := ForPool(pool(datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
		Driver:               "csi.juicefs.com",
		VolumeAttributes:     map[string]string{"subdir": "/public/published"},
		NodePublishSecretRef: secret,
	}}, "vers=3", "rw", "vers=3"), "ws-alpha")

	pv := p.PersistentVolume()
	if pv.Name != "pv-datadock-public-main-ws-alpha" {
		t.Fatalf("pv name %q", pv.Name)
	}
	if pv.Spec.PersistentVolumeReclaimPolicy != corev1.PersistentVolumeReclaimRetain {
		t.Fatal("reclaim policy must be Retain")
	}
	if !slices.Equal(pv.Spec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadOnlyMany}) {
		t.Fatalf("access modes %v", pv.Spec.AccessModes)
	}
	if !slices.Equal(pv.Spec.MountOptions, []string{"vers=3", "ro"}) {
		t.Fatalf("mount options %v", pv.Spec.MountOptions)
	}
	if pv.Spec.StorageClassName != datadockv1alpha1.DefaultStorageClassName {
		t.Fatalf("storage class %q", pv.Spec.StorageClassName)
	}
	csi := pv.Spec.CSI
	if csi == nil || !csi.ReadOnly || csi.VolumeHandle != "datadock-public-main-ws-alpha" {
		t.Fatalf("csi %+v", csi)
	}
	if csi.NodePublishSecretRef == nil || csi.NodePublishSecretRef.Name != "ro" || csi.VolumeAttributes["subdir"] != "/public/published" {
		t.Fatalf("csi attributes not copied: %+v", csi)
	}
	ref := pv.Spec.ClaimRef
	if ref == nil || ref.Namespace != "ws-alpha" || ref.Name != "datadock-pool-public-main" || ref.UID != "" {
		t.Fatalf("claimRef %+v", ref)
	}

	pvc := p.PersistentVolumeClaim()
	if pvc.Spec.VolumeName != pv.Name || pvc.Spec.StorageClassName == nil ||
		*pvc.Spec.StorageClassName != datadockv1alpha1.DefaultStorageClassName {
		t.Fatalf("pvc spec %+v", pvc.Spec)
	}
	if pvc.Labels[datadockv1alpha1.LabelManaged] != "true" || pvc.Labels[datadockv1alpha1.LabelTargetNS] != "ws-alpha" {
		t.Fatalf("labels %v", pvc.Labels)
	}
	if len(pvc.OwnerReferences) != 1 || pvc.OwnerReferences[0].Kind != "ClusterDatasetPool" {
		t.Fatalf("owner refs %v", pvc.OwnerReferences)
	}
}

func TestCSIProjectionUniquePerNamespace(t *testing.T) {
	src := datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
		Driver: "nfs.csi.k8s.io", VolumeHandleTemplate: "srv#share#{pool}#{namespace}",
	}}
	a := ForPool(pool(src), "a").PersistentVolume().Spec.CSI.VolumeHandle
	b := ForPool(pool(src), "b").PersistentVolume().Spec.CSI.VolumeHandle
	if a == b || a != "srv#share#public-main#a" {
		t.Fatalf("handles %q %q", a, b)
	}
}

func TestNFSProjection(t *testing.T) {
	p := pool(datadockv1alpha1.PoolVolumeSource{NFS: &datadockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/pub"}})
	p.Spec.DisableROMountOption = true
	pv := ForPool(p, "ns").PersistentVolume()
	if pv.Spec.NFS == nil || !pv.Spec.NFS.ReadOnly || pv.Spec.NFS.Path != "/pub" {
		t.Fatalf("nfs %+v", pv.Spec.NFS)
	}
	if len(pv.Spec.MountOptions) != 0 {
		t.Fatalf("ro must not be added when disabled: %v", pv.Spec.MountOptions)
	}
}

func TestMountOptionsStripsRWVariants(t *testing.T) {
	got := MountOptions([]string{"vers=3,rw", " rw ", "rw", "nconnect=8"}, true)
	want := []string{"vers=3", "nconnect=8", "ro"}
	if !slices.Equal(got, want) {
		t.Fatalf("MountOptions=%v, want %v", got, want)
	}
}

func TestNodeAffinityAndVolumeMetadata(t *testing.T) {
	p := pool(datadockv1alpha1.PoolVolumeSource{NFS: &datadockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/pub"}})
	p.Spec.NodeAffinity = &corev1.VolumeNodeAffinity{
		Required: &corev1.NodeSelector{
			NodeSelectorTerms: []corev1.NodeSelectorTerm{{
				MatchExpressions: []corev1.NodeSelectorRequirement{{
					Key:      "topology.kubernetes.io/zone",
					Operator: corev1.NodeSelectorOpIn,
					Values:   []string{"zone-a"},
				}},
			}},
		},
	}
	p.Spec.VolumeMetadata = &datadockv1alpha1.VolumeMetadata{
		Labels:      map[string]string{"team": "infra", datadockv1alpha1.LabelManaged: "false"},
		Annotations: map[string]string{"backup.velero.io/exclude": "true"},
	}

	proj := ForPool(p, "ns-a")
	pv := proj.PersistentVolume()
	pvc := proj.PersistentVolumeClaim()

	if pv.Spec.NodeAffinity == nil || pv.Spec.NodeAffinity.Required.NodeSelectorTerms[0].MatchExpressions[0].Values[0] != "zone-a" {
		t.Fatalf("nodeAffinity not projected: %+v", pv.Spec.NodeAffinity)
	}
	if pv.Labels["team"] != "infra" || pv.Labels[datadockv1alpha1.LabelManaged] != "true" {
		t.Fatalf("pv labels: %v", pv.Labels)
	}
	if pvc.Annotations["backup.velero.io/exclude"] != "true" {
		t.Fatalf("pvc annotations: %v", pvc.Annotations)
	}
}

func TestTenantManagedIsolation(t *testing.T) {
	nfsPool := pool(datadockv1alpha1.PoolVolumeSource{NFS: &datadockv1alpha1.NFSPoolSource{Server: "10.0.0.1", Path: "/tenants"}})
	nfsPool.Spec.Purpose = datadockv1alpha1.PoolPurposeTenantManaged
	pv := ForPool(nfsPool, "team-x").PersistentVolume()
	if pv.Spec.NFS.Path != "/tenants/team-x" {
		t.Fatalf("tenant NFS path = %q, want /tenants/team-x", pv.Spec.NFS.Path)
	}

	csiPool := pool(datadockv1alpha1.PoolVolumeSource{CSI: &datadockv1alpha1.CSIPoolSource{
		Driver:           "cephfs.csi.ceph.com",
		VolumeAttributes: map[string]string{"rootPath": "/tenants/{namespace}", "pool": "{pool}"},
	}})
	csiPool.Spec.Purpose = datadockv1alpha1.PoolPurposeTenantManaged
	csiPV := ForPool(csiPool, "team-y").PersistentVolume()
	if csiPV.Spec.CSI.VolumeAttributes["rootPath"] != "/tenants/team-y" || csiPV.Spec.CSI.VolumeAttributes["pool"] != "public-main" {
		t.Fatalf("tenant CSI volumeAttributes = %v", csiPV.Spec.CSI.VolumeAttributes)
	}
}
