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

// Command kubectl-datadock is a kubectl plugin for listing datasets, auditing
// active pod mounts, diagnosing projection issues, pre-validating manifests,
// and checking cross-pool migrations.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"text/tabwriter"

	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/mounts"
	"github.com/scclabs/datadock/internal/naming"
	"github.com/scclabs/datadock/internal/selection"
)

const cliUsage = `Usage:
  kubectl datadock list          [--pool POOL] [--category CAT] [--tag TAG] [--namespace NS]
  kubectl datadock usage         <dataset> [version] [--namespace NS] [--kind ClusterDataset|Dataset]
  kubectl datadock doctor        [--namespace NS] [--pod POD] [--pool POOL]
  kubectl datadock validate      -f FILE [--namespace NS]
  kubectl datadock migrate-check <old-pool> <new-pool>
`

const (
	defaultExcludedFlag = "kube-system,kube-public,kube-node-lease,datadock-system"
	podListPageSize     = 500
)

func parseExcluded(raw string) selection.Excluded {
	var out []string
	for p := range strings.SplitSeq(raw, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return selection.NewExcluded(out)
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, cliUsage)
		os.Exit(2)
	}
	c, err := newClient()
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	if err := run(context.Background(), c, os.Stdout, os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func newClient() (client.Client, error) {
	scheme := runtime.NewScheme()
	utilruntime.Must(clientgoscheme.AddToScheme(scheme))
	utilruntime.Must(datadockv1alpha1.AddToScheme(scheme))
	cfg, err := ctrl.GetConfig()
	if err != nil {
		return nil, err
	}
	return client.New(cfg, client.Options{Scheme: scheme})
}

func run(ctx context.Context, c client.Client, out io.Writer, cmd string, args []string) error {
	switch cmd {
	case "list":
		return runList(ctx, c, out, args)
	case "usage":
		return runUsage(ctx, c, out, args)
	case "doctor":
		return runDoctor(ctx, c, out, args)
	case "validate":
		return runValidate(ctx, c, out, args)
	case "migrate-check":
		return runMigrateCheck(ctx, c, out, args)
	default:
		_, _ = fmt.Fprint(out, cliUsage)
		return fmt.Errorf("unknown command %q", cmd)
	}
}

func runList(ctx context.Context, c client.Client, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("list", flag.ContinueOnError)
	pool := fs.String("pool", "", "filter by poolRef")
	category := fs.String("category", "", "filter by category")
	tag := fs.String("tag", "", "filter by tag")
	namespace := fs.String("namespace", "", "list tenant Datasets in namespace instead of ClusterDatasets")
	if err := fs.Parse(args); err != nil {
		return err
	}

	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	if *namespace != "" {
		list := &datadockv1alpha1.DatasetList{}
		if err := c.List(ctx, list, client.InNamespace(*namespace)); err != nil {
			return err
		}
		_, _ = fmt.Fprintln(tw, "NAME\tPOOL\tDEFAULT\tREADY_VERSIONS\tCATEGORY")
		for _, d := range list.Items {
			if !matchesFilter(d.Spec.PoolRef, d.Spec.Category, d.Spec.Tags, *pool, *category, *tag) {
				continue
			}
			_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n",
				d.Name, d.Spec.PoolRef, d.Spec.DefaultVersion, readyVersionNames(d.Spec.Versions), d.Spec.Category)
		}
		return tw.Flush()
	}

	list := &datadockv1alpha1.ClusterDatasetList{}
	if err := c.List(ctx, list); err != nil {
		return err
	}
	slices.SortFunc(list.Items, func(a, b datadockv1alpha1.ClusterDataset) int { return strings.Compare(a.Name, b.Name) })
	_, _ = fmt.Fprintln(tw, "NAME\tPOOL\tDEFAULT\tREADY_VERSIONS\tCATEGORY\tRESTRICTED")
	for _, d := range list.Items {
		if !matchesFilter(d.Spec.PoolRef, d.Spec.Category, d.Spec.Tags, *pool, *category, *tag) {
			continue
		}
		restricted := "no"
		if d.Spec.NamespaceSelector != nil {
			restricted = "yes"
		}
		_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
			d.Name, d.Spec.PoolRef, d.Spec.DefaultVersion,
			readyVersionNames(d.Spec.Versions), d.Spec.Category, restricted)
	}
	return tw.Flush()
}

func matchesFilter(poolRef, cat string, tags []string, wantPool, wantCat, wantTag string) bool {
	if wantPool != "" && poolRef != wantPool {
		return false
	}
	if wantCat != "" && cat != wantCat {
		return false
	}
	if wantTag != "" && !slices.Contains(tags, wantTag) {
		return false
	}
	return true
}

func readyVersionNames(vers []datadockv1alpha1.DatasetVersion) string {
	var names []string
	for _, v := range vers {
		if v.Mountable() {
			names = append(names, v.Version)
		}
	}
	if len(names) == 0 {
		return "<none>"
	}
	return strings.Join(names, ",")
}

func runUsage(ctx context.Context, c client.Client, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("usage", flag.ContinueOnError)
	namespace := fs.String("namespace", "", "limit search to namespace")
	kind := fs.String("kind", string(datadockv1alpha1.MountKindClusterDataset), "mount kind: ClusterDataset or Dataset")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return fmt.Errorf("dataset name is required")
	}
	dataset := fs.Arg(0)
	version := ""
	if fs.NArg() >= 2 {
		version = fs.Arg(1)
	}

	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	_, _ = fmt.Fprintln(tw, "NAMESPACE\tPOD\tPHASE\tVERSION\tMOUNT_PATH\tNODE")
	count := 0
	var continueToken string
	for {
		pods := &corev1.PodList{}
		opts := []client.ListOption{client.Limit(podListPageSize)}
		if *namespace != "" {
			opts = append(opts, client.InNamespace(*namespace))
		}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := c.List(ctx, pods, opts...); err != nil {
			return err
		}
		for i := range pods.Items {
			p := &pods.Items[i]
			raw := p.Annotations[datadockv1alpha1.AnnotationResolved]
			if raw == "" {
				continue
			}
			var resolved []datadockv1alpha1.ResolvedMount
			if err := json.Unmarshal([]byte(raw), &resolved); err != nil {
				continue
			}
			for _, r := range resolved {
				if r.Kind == *kind && r.Name == dataset && (version == "" || r.Version == version) {
					_, _ = fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\n",
						p.Namespace, p.Name, p.Status.Phase, r.Version, r.MountPath, p.Spec.NodeName)
					count++
				}
			}
		}
		if pods.Continue == "" {
			break
		}
		continueToken = pods.Continue
	}
	if err := tw.Flush(); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(out, "\nTotal matching mounts: %d\n", count)
	return nil
}

func runDoctor(ctx context.Context, c client.Client, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("doctor", flag.ContinueOnError)
	namespace := fs.String("namespace", "", "namespace to inspect")
	podName := fs.String("pod", "", "pod name to inspect (requires --namespace)")
	poolName := fs.String("pool", "", "pool name to inspect")
	excludedRaw := fs.String("excluded-namespaces", defaultExcludedFlag, "comma separated excluded namespaces")
	if err := fs.Parse(args); err != nil {
		return err
	}

	issues := 0
	pools := &datadockv1alpha1.ClusterDatasetPoolList{}
	if err := c.List(ctx, pools); err != nil {
		return err
	}
	for i := range pools.Items {
		p := &pools.Items[i]
		if *poolName != "" && p.Name != *poolName {
			continue
		}
		if p.Spec.Paused {
			_, _ = fmt.Fprintf(out, "[WARN] Pool %q is paused (spec.paused=true)\n", p.Name)
		}
		if len(p.Status.FailedNamespaces) > 0 {
			_, _ = fmt.Fprintf(out, "[FAIL] Pool %q has failed namespaces: %v\n", p.Name, p.Status.FailedNamespaces)
			issues++
		} else {
			_, _ = fmt.Fprintf(out, "[OK]   Pool %q (purpose=%s, projected=%d)\n",
				p.Name, p.EffectivePurpose(), p.Status.ProjectedNamespaces)
		}
	}

	if *namespace != "" {
		nsIssues, err := doctorNamespace(
			ctx, c, out, pools.Items, *namespace, *poolName, *podName, parseExcluded(*excludedRaw),
		)
		if err != nil {
			return err
		}
		issues += nsIssues
	}

	if issues > 0 {
		return fmt.Errorf("doctor found %d issue(s)", issues)
	}
	return nil
}

func doctorNamespace(
	ctx context.Context, c client.Client, out io.Writer,
	pools []datadockv1alpha1.ClusterDatasetPool, namespace, poolName, podName string,
	excluded selection.Excluded,
) (int, error) {
	ns := &corev1.Namespace{}
	if err := c.Get(ctx, types.NamespacedName{Name: namespace}, ns); err != nil {
		return 0, fmt.Errorf("get namespace %q: %w", namespace, err)
	}
	issues := 0
	for i := range pools {
		p := &pools[i]
		if poolName != "" && p.Name != poolName {
			continue
		}
		sel, err := selection.Selects(p, ns, excluded)
		if err != nil {
			_, _ = fmt.Fprintf(out, "[FAIL] Pool %q selector error: %v\n", p.Name, err)
			issues++
			continue
		}
		if !sel {
			_, _ = fmt.Fprintf(out, "[INFO] Pool %q does not select namespace %q\n", p.Name, ns.Name)
			continue
		}
		pvc := &corev1.PersistentVolumeClaim{}
		claimName := naming.ClaimName(p.Name)
		if err := c.Get(ctx, types.NamespacedName{Namespace: ns.Name, Name: claimName}, pvc); err != nil {
			_, _ = fmt.Fprintf(out, "[FAIL] Namespace %q is missing shadow PVC %q\n", ns.Name, claimName)
			issues++
			continue
		}
		if pvc.Status.Phase != corev1.ClaimBound {
			_, _ = fmt.Fprintf(out, "[WARN] Shadow PVC %s/%s phase is %s (expected Bound)\n",
				ns.Name, claimName, pvc.Status.Phase)
			issues++
		} else {
			_, _ = fmt.Fprintf(out, "[OK]   Shadow PVC %s/%s is Bound\n", ns.Name, claimName)
		}
	}

	if podName != "" {
		pod := &corev1.Pod{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: podName}, pod); err != nil {
			return 0, fmt.Errorf("get pod %s/%s: %w", namespace, podName, err)
		}
		raw := pod.Annotations[datadockv1alpha1.AnnotationMounts]
		switch {
		case raw == "":
			_, _ = fmt.Fprintf(out, "[INFO] Pod %s/%s has no %s annotation\n",
				namespace, podName, datadockv1alpha1.AnnotationMounts)
		case func() bool { _, err := mounts.Parse(raw); return err != nil }():
			_, err := mounts.Parse(raw)
			_, _ = fmt.Fprintf(out, "[FAIL] Pod %s/%s invalid mounts annotation: %v\n", namespace, podName, err)
			issues++
		case pod.Annotations[datadockv1alpha1.AnnotationInjected] != "true":
			_, _ = fmt.Fprintf(out, "[FAIL] Pod %s/%s has mounts annotation but was not injected\n",
				namespace, podName)
			issues++
		default:
			_, _ = fmt.Fprintf(out, "[OK]   Pod %s/%s was injected (%s)\n",
				namespace, podName, pod.Annotations[datadockv1alpha1.AnnotationResolved])
		}
	}
	return issues, nil
}

func runValidate(ctx context.Context, c client.Client, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("validate", flag.ContinueOnError)
	file := fs.String("f", "", "YAML/JSON manifest file (Pod, Deployment, StatefulSet, DaemonSet, Job, CronJob)")
	namespace := fs.String("namespace", "default", "target namespace when manifest omits metadata.namespace")
	excludedRaw := fs.String("excluded-namespaces", defaultExcludedFlag, "comma separated excluded namespaces")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *file == "" {
		return fmt.Errorf("-f FILE is required")
	}
	data, err := os.ReadFile(*file)
	if err != nil {
		return err
	}

	kind, name, nsName, rawMounts, err := extractMountsFromManifest(data, *namespace)
	if err != nil {
		return err
	}
	if rawMounts == "" {
		_, _ = fmt.Fprintf(out, "validate OK: %s %q has no datadock mounts annotation\n", kind, name)
		return nil
	}
	reqs, err := mounts.Parse(rawMounts)
	if err != nil {
		return fmt.Errorf("invalid mounts annotation: %w", err)
	}

	ns := &corev1.Namespace{}
	nsExists := true
	if err := c.Get(ctx, types.NamespacedName{Name: nsName}, ns); err != nil {
		if apierrors.IsNotFound(err) {
			nsExists = false
		} else {
			return err
		}
	}
	excluded := parseExcluded(*excludedRaw)
	for _, r := range reqs {
		if err := validateMountRequest(ctx, c, out, r, nsName, ns, nsExists, excluded); err != nil {
			return err
		}
	}
	_, _ = fmt.Fprintf(out, "validate OK: %s %q (%d mount request(s))\n", kind, name, len(reqs))
	return nil
}

func extractMountsFromManifest(data []byte, defaultNS string) (string, string, string, string, error) {
	var meta struct {
		Kind     string `json:"kind"`
		Metadata struct {
			Name      string `json:"name"`
			Namespace string `json:"namespace"`
		} `json:"metadata"`
	}
	if err := yaml.Unmarshal(data, &meta); err != nil {
		return "", "", "", "", fmt.Errorf("parse manifest: %w", err)
	}
	nsName := meta.Metadata.Namespace
	if nsName == "" {
		nsName = defaultNS
	}

	var rawMounts string
	switch meta.Kind {
	case "Pod":
		obj := &corev1.Pod{}
		if err := yaml.Unmarshal(data, obj); err != nil {
			return "", "", "", "", err
		}
		rawMounts = obj.Annotations[datadockv1alpha1.AnnotationMounts]
	case "Deployment":
		obj := &appsv1.Deployment{}
		if err := yaml.Unmarshal(data, obj); err != nil {
			return "", "", "", "", err
		}
		rawMounts = obj.Spec.Template.Annotations[datadockv1alpha1.AnnotationMounts]
	case "StatefulSet":
		obj := &appsv1.StatefulSet{}
		if err := yaml.Unmarshal(data, obj); err != nil {
			return "", "", "", "", err
		}
		rawMounts = obj.Spec.Template.Annotations[datadockv1alpha1.AnnotationMounts]
	case "DaemonSet":
		obj := &appsv1.DaemonSet{}
		if err := yaml.Unmarshal(data, obj); err != nil {
			return "", "", "", "", err
		}
		rawMounts = obj.Spec.Template.Annotations[datadockv1alpha1.AnnotationMounts]
	case "Job":
		obj := &batchv1.Job{}
		if err := yaml.Unmarshal(data, obj); err != nil {
			return "", "", "", "", err
		}
		rawMounts = obj.Spec.Template.Annotations[datadockv1alpha1.AnnotationMounts]
	case "CronJob":
		obj := &batchv1.CronJob{}
		if err := yaml.Unmarshal(data, obj); err != nil {
			return "", "", "", "", err
		}
		rawMounts = obj.Spec.JobTemplate.Spec.Template.Annotations[datadockv1alpha1.AnnotationMounts]
	default:
		return "", "", "", "", fmt.Errorf("unsupported kind %q", meta.Kind)
	}
	return meta.Kind, meta.Metadata.Name, nsName, rawMounts, nil
}

func validateMountRequest(
	ctx context.Context, c client.Client, out io.Writer,
	r datadockv1alpha1.MountRequest, nsName string, ns *corev1.Namespace,
	nsExists bool, excluded selection.Excluded,
) error {
	if r.Name != "" {
		if r.Kind == datadockv1alpha1.MountKindDataset {
			return validateTenantDatasetMount(ctx, c, out, r, nsName)
		}
		return validateClusterDatasetMount(ctx, c, out, r, nsName, ns, nsExists, excluded)
	}
	if r.Pool != datadockv1alpha1.PoolWildcard {
		pool := &datadockv1alpha1.ClusterDatasetPool{}
		if err := c.Get(ctx, types.NamespacedName{Name: r.Pool}, pool); err != nil {
			return fmt.Errorf("pool %q: %w", r.Pool, err)
		}
		if !pool.EffectiveAllowWholePoolMount() {
			return fmt.Errorf("pool %q does not allow whole-pool mounts", pool.Name)
		}
	}
	return nil
}

func validateTenantDatasetMount(
	ctx context.Context, c client.Client, out io.Writer, r datadockv1alpha1.MountRequest, nsName string,
) error {
	ds := &datadockv1alpha1.Dataset{}
	if err := c.Get(ctx, types.NamespacedName{Namespace: nsName, Name: r.Name}, ds); err != nil {
		return fmt.Errorf("dataset %s/%s: %w", nsName, r.Name, err)
	}
	ver := r.Version
	if ver == "" {
		ver = ds.Spec.DefaultVersion
	}
	v, ok := ds.FindVersion(ver)
	if !ok || !v.Mountable() {
		return fmt.Errorf("dataset %s/%s version %q is not mountable", nsName, r.Name, ver)
	}
	if v.State == datadockv1alpha1.VersionStateDeprecated {
		_, _ = fmt.Fprintf(out, "[WARN] Dataset %s/%s version %q is Deprecated\n", nsName, r.Name, ver)
	}
	return nil
}

func validateClusterDatasetMount(
	ctx context.Context, c client.Client, out io.Writer,
	r datadockv1alpha1.MountRequest, nsName string, ns *corev1.Namespace,
	nsExists bool, excluded selection.Excluded,
) error {
	ds := &datadockv1alpha1.ClusterDataset{}
	if err := c.Get(ctx, types.NamespacedName{Name: r.Name}, ds); err != nil {
		return fmt.Errorf("cluster dataset %q: %w", r.Name, err)
	}
	ver := r.Version
	if ver == "" {
		ver = ds.Spec.DefaultVersion
	}
	v, ok := ds.FindVersion(ver)
	if !ok || !v.Mountable() {
		return fmt.Errorf("cluster dataset %q version %q is not mountable", r.Name, ver)
	}
	if v.State == datadockv1alpha1.VersionStateDeprecated {
		_, _ = fmt.Fprintf(out, "[WARN] ClusterDataset %q version %q is Deprecated\n", r.Name, ver)
	}
	if !nsExists {
		return nil
	}
	if ds.Spec.NamespaceSelector != nil {
		ok, err := selection.MatchesNamespaceSelector(ds.Spec.NamespaceSelector, ns)
		if err != nil || !ok {
			return fmt.Errorf("cluster dataset %q is not accessible in namespace %q", r.Name, nsName)
		}
	}
	pool := &datadockv1alpha1.ClusterDatasetPool{}
	if err := c.Get(ctx, types.NamespacedName{Name: ds.Spec.PoolRef}, pool); err != nil {
		return fmt.Errorf("pool %q: %w", ds.Spec.PoolRef, err)
	}
	ok, err := selection.Selects(pool, ns, excluded)
	if err != nil || !ok {
		return fmt.Errorf("pool %q does not select namespace %q", pool.Name, nsName)
	}
	return nil
}

func runMigrateCheck(ctx context.Context, c client.Client, out io.Writer, args []string) error {
	fs := flag.NewFlagSet("migrate-check", flag.ContinueOnError)
	excludedRaw := fs.String("excluded-namespaces", defaultExcludedFlag, "comma separated excluded namespaces")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() != 2 {
		return fmt.Errorf("usage: migrate-check <old-pool> <new-pool>")
	}
	oldName, newName := fs.Arg(0), fs.Arg(1)
	oldPool := &datadockv1alpha1.ClusterDatasetPool{}
	if err := c.Get(ctx, types.NamespacedName{Name: oldName}, oldPool); err != nil {
		return fmt.Errorf("get old pool %q: %w", oldName, err)
	}
	newPool := &datadockv1alpha1.ClusterDatasetPool{}
	if err := c.Get(ctx, types.NamespacedName{Name: newName}, newPool); err != nil {
		return fmt.Errorf("get new pool %q: %w", newName, err)
	}

	issues := 0
	if oldPool.EffectivePurpose() != newPool.EffectivePurpose() {
		_, _ = fmt.Fprintf(out, "[FAIL] Purpose mismatch: %s=%s vs %s=%s\n",
			oldName, oldPool.EffectivePurpose(), newName, newPool.EffectivePurpose())
		issues++
	} else {
		_, _ = fmt.Fprintf(out, "[OK]   Purpose matches (%s)\n", oldPool.EffectivePurpose())
	}

	nsList := &corev1.NamespaceList{}
	if err := c.List(ctx, nsList); err != nil {
		return err
	}
	excluded := parseExcluded(*excludedRaw)
	var missingNS []string
	for i := range nsList.Items {
		ns := &nsList.Items[i]
		inOld, _ := selection.Selects(oldPool, ns, excluded)
		inNew, _ := selection.Selects(newPool, ns, excluded)
		if inOld && !inNew {
			missingNS = append(missingNS, ns.Name)
		}
	}
	if len(missingNS) > 0 {
		_, _ = fmt.Fprintf(out, "[FAIL] New pool %q misses namespaces from %q: %v\n",
			newName, oldName, missingNS)
		issues++
	} else {
		_, _ = fmt.Fprintf(out, "[OK]   New pool %q covers all namespaces selected by %q\n", newName, oldName)
	}

	dsList := &datadockv1alpha1.ClusterDatasetList{}
	if err := c.List(ctx, dsList); err != nil {
		return err
	}
	oldDS := 0
	for i := range dsList.Items {
		if dsList.Items[i].Spec.PoolRef == oldName {
			oldDS++
		}
	}
	_, _ = fmt.Fprintf(out, "[INFO] ClusterDatasets still referencing %q: %d\n", oldName, oldDS)

	activePods := 0
	var continueToken string
	for {
		pods := &corev1.PodList{}
		opts := []client.ListOption{client.Limit(podListPageSize)}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := c.List(ctx, pods, opts...); err != nil {
			return err
		}
		for i := range pods.Items {
			p := &pods.Items[i]
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			for _, v := range p.Spec.Volumes {
				if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == naming.ClaimName(oldName) {
					activePods++
					break
				}
			}
		}
		if pods.Continue == "" {
			break
		}
		continueToken = pods.Continue
	}
	if activePods > 0 {
		_, _ = fmt.Fprintf(out, "[WARN] %d active pod(s) still mount shadow PVC of %q\n", activePods, oldName)
	} else {
		_, _ = fmt.Fprintf(out, "[OK]   No active pods mounting %q\n", oldName)
	}

	if issues > 0 {
		return fmt.Errorf("migrate-check found %d blocking issue(s)", issues)
	}
	return nil
}
