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

// Command datadock-publish publishes, verifies, syncs and unpublishes dataset
// versions. It runs where the pool storage is mounted read-write.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"slices"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/publish"
)

const (
	cmdPublish    = "publish"
	cmdSetDefault = "set-default"
	cmdDeprecate  = "deprecate"
	cmdUnpublish  = "unpublish"
	cmdVerify     = "verify"
	cmdSync       = "sync"

	outputText = "text"
	outputJSON = "json"
)

const usage = `Usage:
  datadock-publish publish     --root DIR --dataset NAME --version V [flags]
  datadock-publish set-default --root DIR --dataset NAME --version V [--namespace NS]
  datadock-publish deprecate   --dataset NAME --version V [--namespace NS]
  datadock-publish unpublish   --root DIR --dataset NAME --version V [--namespace NS] [--force]
  datadock-publish verify      --root DIR [--dataset NAME] [--namespace NS] [--pool POOL]
  datadock-publish sync        --root DIR --pool POOL [--namespace NS] [--dry-run]

--root is the pool storage root that contains staging/ and published/.
When --namespace is set, datadock-publish targets namespaced Dataset CRs and
staging/<ns>/ + published/<ns>/ directories.
`

type cliOpts struct {
	root, name, version, namespace, poolName string
	register, setDefault, skipAPI            bool
	computeStats, allowExtSym, writeManifest bool
	resume, dryRun, force                    bool
	output, digestMode                       string
}

type actionResult struct {
	Action     string         `json:"action"`
	Dataset    string         `json:"dataset"`
	Namespace  string         `json:"namespace,omitempty"`
	Version    string         `json:"version"`
	SetDefault bool           `json:"setDefault,omitempty"`
	DryRun     bool           `json:"dryRun"`
	Stats      *publish.Stats `json:"stats,omitempty"`
}

type syncAction struct {
	Dataset string `json:"dataset"`
	Version string `json:"version"`
	Action  string `json:"action"`
}

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2:]); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run(cmd string, args []string) error {
	var o cliOpts
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	fs.StringVar(&o.root, "root", "", "pool storage root containing staging/ and published/")
	fs.StringVar(&o.name, "dataset", "", "ClusterDataset or Dataset name")
	fs.StringVar(&o.version, "version", "", "dataset version")
	fs.StringVar(&o.namespace, "namespace", "", "namespace for tenant-managed Dataset")
	fs.StringVar(&o.poolName, "pool", "", "ClusterDatasetPool name (used by verify/sync)")
	fs.BoolVar(&o.register, "register", false, "add the version to the dataset CR if missing")
	fs.BoolVar(&o.setDefault, "set-default", false, "also make this version the default")
	fs.BoolVar(&o.skipAPI, "skip-api", false, "only touch the filesystem, skip Kubernetes API")
	fs.BoolVar(&o.computeStats, "compute-stats", true, "compute fileCount and size before publishing")
	fs.BoolVar(&o.allowExtSym, "allow-external-symlinks", false, "allow symlinks outside version dir")
	fs.BoolVar(&o.writeManifest, "write-manifest", false, "write .datadock-manifest.json and digest")
	fs.BoolVar(&o.resume, "resume", false, "resume CR update if directory was already moved")
	fs.BoolVar(&o.dryRun, "dry-run", false, "validate and report without modifying state")
	fs.BoolVar(&o.force, "force", false, "skip active pod check during unpublish")
	fs.StringVar(&o.output, "output", outputText, "output format: text or json")
	fs.StringVar(&o.digestMode, "digest-mode", publish.DigestModeFull, "digest mode: full or fast")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if o.output != outputText && o.output != outputJSON {
		return fmt.Errorf("--output must be %s or %s", outputText, outputJSON)
	}

	layout := publish.Layout{Root: o.root, Namespace: o.namespace}
	needRoot := cmd == cmdPublish || cmd == cmdSetDefault || cmd == cmdVerify ||
		cmd == cmdSync || cmd == cmdUnpublish
	if needRoot && o.root == "" {
		return fmt.Errorf("--root is required")
	}

	var c client.Client
	if !o.skipAPI {
		var err error
		if c, err = newClient(); err != nil {
			return err
		}
	}
	ctx := context.Background()

	switch cmd {
	case cmdPublish:
		return runPublish(ctx, c, layout, o)
	case cmdSetDefault:
		return runSetDefault(ctx, c, layout, o)
	case cmdDeprecate:
		return runDeprecate(ctx, c, o)
	case cmdUnpublish:
		return runUnpublish(ctx, c, layout, o)
	case cmdVerify:
		return runVerify(ctx, c, layout, o)
	case cmdSync:
		return runSync(ctx, c, layout, o)
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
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

func emitResult(output string, payload any, textLine string) error {
	if output == outputJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(payload)
	}
	if textLine != "" {
		fmt.Println(textLine)
	}
	return nil
}

func runPublish(ctx context.Context, c client.Client, layout publish.Layout, o cliOpts) error {
	if err := publish.Validate(o.name, o.version); err != nil {
		return err
	}
	stats, err := layout.PublishWithOptions(o.name, o.version, publish.PublishOptions{
		ComputeStats:          o.computeStats,
		AllowExternalSymlinks: o.allowExtSym,
		WriteManifest:         o.writeManifest,
		DigestMode:            o.digestMode,
		Resume:                o.resume,
		DryRun:                o.dryRun,
	})
	if err != nil {
		return err
	}
	if !o.dryRun && o.setDefault {
		if err := layout.SetCurrent(o.name, o.version); err != nil {
			return err
		}
	}
	now := metav1.NewTime(time.Now().UTC())
	var statsPtr *publish.Stats
	if o.computeStats || o.writeManifest {
		statsPtr = &stats
	}
	if !o.dryRun && c != nil {
		mutate := func(versions *[]datadockv1alpha1.DatasetVersion, defaultVer *string, label string) error {
			err := publish.SetVersionWithStats(
				versions, label, o.version, datadockv1alpha1.VersionStateReady, o.register, statsPtr, &now,
			)
			if err != nil {
				return err
			}
			if o.setDefault {
				*defaultVer = o.version
			}
			return nil
		}
		if err := updateVersions(ctx, c, o.namespace, o.name, mutate); err != nil {
			return err
		}
	}

	res := actionResult{
		Action:     cmdPublish,
		Dataset:    o.name,
		Namespace:  o.namespace,
		Version:    o.version,
		SetDefault: o.setDefault,
		DryRun:     o.dryRun,
		Stats:      statsPtr,
	}
	line := fmt.Sprintf("published %s/%s", o.name, o.version)
	if stats.Size != "" {
		line = fmt.Sprintf("published %s/%s (%d files, %s)", o.name, o.version, stats.FileCount, stats.Size)
	}
	if o.dryRun {
		line = "[dry-run] " + line
	}
	return emitResult(o.output, res, line)
}

func runSetDefault(ctx context.Context, c client.Client, layout publish.Layout, o cliOpts) error {
	if err := publish.Validate(o.name, o.version); err != nil {
		return err
	}
	if !o.dryRun {
		if err := layout.SetCurrent(o.name, o.version); err != nil {
			return err
		}
		if c != nil {
			mutate := func(_ *[]datadockv1alpha1.DatasetVersion, defaultVer *string, _ string) error {
				*defaultVer = o.version
				return nil
			}
			if err := updateVersions(ctx, c, o.namespace, o.name, mutate); err != nil {
				return err
			}
		}
	}
	res := actionResult{
		Action: cmdSetDefault, Dataset: o.name, Namespace: o.namespace, Version: o.version, DryRun: o.dryRun,
	}
	line := fmt.Sprintf("set default %s -> %s", o.name, o.version)
	if o.dryRun {
		line = "[dry-run] " + line
	}
	return emitResult(o.output, res, line)
}

func runDeprecate(ctx context.Context, c client.Client, o cliOpts) error {
	if err := publish.Validate(o.name, o.version); err != nil {
		return err
	}
	if !o.dryRun && c != nil {
		mutate := func(versions *[]datadockv1alpha1.DatasetVersion, _ *string, label string) error {
			return publish.SetVersionWithStats(
				versions, label, o.version, datadockv1alpha1.VersionStateDeprecated, false, nil, nil,
			)
		}
		if err := updateVersions(ctx, c, o.namespace, o.name, mutate); err != nil {
			return err
		}
	}
	res := actionResult{
		Action: cmdDeprecate, Dataset: o.name, Namespace: o.namespace, Version: o.version, DryRun: o.dryRun,
	}
	line := fmt.Sprintf("deprecated %s/%s", o.name, o.version)
	if o.dryRun {
		line = "[dry-run] " + line
	}
	return emitResult(o.output, res, line)
}

func runUnpublish(ctx context.Context, c client.Client, layout publish.Layout, o cliOpts) error {
	if err := publish.Validate(o.name, o.version); err != nil {
		return err
	}
	if c == nil && !o.force {
		return fmt.Errorf("unpublish with --skip-api requires --force to prevent deleting Ready versions")
	}
	kind := datadockv1alpha1.MountKindClusterDataset
	if o.namespace != "" {
		kind = datadockv1alpha1.MountKindDataset
	}
	if c != nil && !o.force {
		pods, err := publish.FindActivePodsUsing(ctx, c, kind, o.namespace, o.name, o.version)
		if err != nil {
			return err
		}
		if len(pods) > 0 {
			return fmt.Errorf("cannot unpublish %s/%s: %d active pod(s) mounting it: %v (use --force)",
				o.name, o.version, len(pods), pods)
		}
	}
	if !o.dryRun {
		if c != nil {
			mutate := func(versions *[]datadockv1alpha1.DatasetVersion, defaultVer *string, label string) error {
				return publish.RemoveVersion(versions, *defaultVer, label, o.version)
			}
			if err := updateVersions(ctx, c, o.namespace, o.name, mutate); err != nil {
				return err
			}
		}
		if err := layout.RemovePublished(o.name, o.version); err != nil {
			return err
		}
	}
	res := actionResult{
		Action: cmdUnpublish, Dataset: o.name, Namespace: o.namespace, Version: o.version, DryRun: o.dryRun,
	}
	line := fmt.Sprintf("unpublished %s/%s", o.name, o.version)
	if o.dryRun {
		line = "[dry-run] " + line
	}
	return emitResult(o.output, res, line)
}

func runVerify(ctx context.Context, c client.Client, layout publish.Layout, o cliOpts) error {
	if c == nil {
		return fmt.Errorf("verify requires Kubernetes API access (omit --skip-api)")
	}
	scanned, err := layout.ScanPublished()
	if err != nil {
		return err
	}
	var issues []publish.VerifyIssue
	if o.namespace != "" {
		list := &datadockv1alpha1.DatasetList{}
		if err := c.List(ctx, list, client.InNamespace(o.namespace)); err != nil {
			return err
		}
		for i := range list.Items {
			d := &list.Items[i]
			if (o.name != "" && d.Name != o.name) || (o.poolName != "" && d.Spec.PoolRef != o.poolName) {
				continue
			}
			dsIssues, err := layout.VerifyDatasetWithScanned(d.Name, d.Spec.DefaultVersion, d.Spec.Versions, scanned[d.Name])
			if err != nil {
				return err
			}
			issues = append(issues, dsIssues...)
		}
	} else {
		list := &datadockv1alpha1.ClusterDatasetList{}
		if err := c.List(ctx, list); err != nil {
			return err
		}
		for i := range list.Items {
			d := &list.Items[i]
			if (o.name != "" && d.Name != o.name) || (o.poolName != "" && d.Spec.PoolRef != o.poolName) {
				continue
			}
			dsIssues, err := layout.VerifyDatasetWithScanned(d.Name, d.Spec.DefaultVersion, d.Spec.Versions, scanned[d.Name])
			if err != nil {
				return err
			}
			issues = append(issues, dsIssues...)
		}
	}

	if o.output == outputJSON {
		if err := emitResult(o.output, map[string]any{"issues": issues, "ok": len(issues) == 0}, ""); err != nil {
			return err
		}
	} else if len(issues) == 0 {
		fmt.Println("verify OK: no discrepancies found")
	} else {
		for _, is := range issues {
			fmt.Printf("[%s] %s/%s: %s\n", is.Code, is.Dataset, is.Version, is.Message)
		}
	}
	if len(issues) > 0 {
		return fmt.Errorf("found %d discrepancy(ies)", len(issues))
	}
	return nil
}

func runSync(ctx context.Context, c client.Client, layout publish.Layout, o cliOpts) error {
	if o.poolName == "" {
		return fmt.Errorf("--pool is required for sync")
	}
	if c == nil {
		return fmt.Errorf("sync requires Kubernetes API access (omit --skip-api)")
	}
	scanned, err := layout.ScanPublished()
	if err != nil {
		return err
	}
	names := make([]string, 0, len(scanned))
	for n := range scanned {
		names = append(names, n)
	}
	slices.Sort(names)

	var actions []syncAction
	now := metav1.NewTime(time.Now().UTC())
	for _, dsName := range names {
		vers := scanned[dsName]
		if len(vers) == 0 {
			continue
		}
		var dsActions []syncAction
		if o.namespace != "" {
			dsActions, err = syncTenantDataset(ctx, c, o.namespace, dsName, o.poolName, vers, now, o.dryRun)
		} else {
			dsActions, err = syncClusterDataset(ctx, c, dsName, o.poolName, vers, now, o.dryRun)
		}
		if err != nil {
			return err
		}
		actions = append(actions, dsActions...)
	}

	if o.output == outputJSON {
		return emitResult(o.output, map[string]any{"dryRun": o.dryRun, "actions": actions}, "")
	}
	if len(actions) == 0 {
		fmt.Println("sync OK: cluster CRs match published/ directory")
		return nil
	}
	prefix := ""
	if o.dryRun {
		prefix = "[dry-run] "
	}
	for _, a := range actions {
		fmt.Printf("%s%s %s/%s\n", prefix, a.Action, a.Dataset, a.Version)
	}
	return nil
}

func syncTenantDataset(
	ctx context.Context, c client.Client, namespace, dsName, poolName string,
	vers []string, now metav1.Time, dryRun bool,
) ([]syncAction, error) {
	ds := &datadockv1alpha1.Dataset{}
	err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: dsName}, ds)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	var actions []syncAction
	if err != nil {
		newDS := &datadockv1alpha1.Dataset{
			ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: dsName},
			Spec:       datadockv1alpha1.DatasetSpec{DisplayName: dsName, PoolRef: poolName},
		}
		for _, v := range vers {
			newDS.Spec.Versions = append(newDS.Spec.Versions, datadockv1alpha1.DatasetVersion{
				Version: v, State: datadockv1alpha1.VersionStateReady, PublishedAt: &now,
			})
			actions = append(actions, syncAction{Dataset: dsName, Version: v, Action: "create"})
		}
		if !dryRun {
			if err := c.Create(ctx, newDS); err != nil {
				return nil, err
			}
		}
		return actions, nil
	}
	if ds.Spec.PoolRef != poolName {
		return nil, nil
	}
	var missing []string
	for _, v := range vers {
		if cur, ok := ds.FindVersion(v); !ok || cur.State == datadockv1alpha1.VersionStatePreparing {
			missing = append(missing, v)
			actions = append(actions, syncAction{Dataset: dsName, Version: v, Action: "register-ready"})
		}
	}
	if len(missing) > 0 && !dryRun {
		err := publish.UpdateTenantDataset(ctx, c, namespace, dsName, func(d *datadockv1alpha1.Dataset) error {
			label := "Dataset " + d.Namespace + "/" + d.Name
			for _, v := range missing {
				if err := publish.SetVersionWithStats(
					&d.Spec.Versions, label, v, datadockv1alpha1.VersionStateReady, true, nil, &now,
				); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return actions, nil
}

func syncClusterDataset(
	ctx context.Context, c client.Client, dsName, poolName string,
	vers []string, now metav1.Time, dryRun bool,
) ([]syncAction, error) {
	ds := &datadockv1alpha1.ClusterDataset{}
	err := c.Get(ctx, types.NamespacedName{Name: dsName}, ds)
	if client.IgnoreNotFound(err) != nil {
		return nil, err
	}
	var actions []syncAction
	if err != nil {
		newDS := &datadockv1alpha1.ClusterDataset{
			ObjectMeta: metav1.ObjectMeta{Name: dsName},
			Spec:       datadockv1alpha1.ClusterDatasetSpec{DisplayName: dsName, PoolRef: poolName},
		}
		for _, v := range vers {
			newDS.Spec.Versions = append(newDS.Spec.Versions, datadockv1alpha1.DatasetVersion{
				Version: v, State: datadockv1alpha1.VersionStateReady, PublishedAt: &now,
			})
			actions = append(actions, syncAction{Dataset: dsName, Version: v, Action: "create"})
		}
		if !dryRun {
			if err := c.Create(ctx, newDS); err != nil {
				return nil, err
			}
		}
		return actions, nil
	}
	if ds.Spec.PoolRef != poolName {
		return nil, nil
	}
	var missing []string
	for _, v := range vers {
		if cur, ok := ds.FindVersion(v); !ok || cur.State == datadockv1alpha1.VersionStatePreparing {
			missing = append(missing, v)
			actions = append(actions, syncAction{Dataset: dsName, Version: v, Action: "register-ready"})
		}
	}
	if len(missing) > 0 && !dryRun {
		err := publish.UpdateDataset(ctx, c, dsName, func(d *datadockv1alpha1.ClusterDataset) error {
			label := "ClusterDataset " + d.Name
			for _, v := range missing {
				if err := publish.SetVersionWithStats(
					&d.Spec.Versions, label, v, datadockv1alpha1.VersionStateReady, true, nil, &now,
				); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return actions, nil
}

func updateVersions(
	ctx context.Context,
	c client.Client,
	namespace, name string,
	mutate func(versions *[]datadockv1alpha1.DatasetVersion, defaultVer *string, label string) error,
) error {
	if namespace != "" {
		return publish.UpdateTenantDataset(ctx, c, namespace, name, func(ds *datadockv1alpha1.Dataset) error {
			return mutate(&ds.Spec.Versions, &ds.Spec.DefaultVersion, "Dataset "+ds.Namespace+"/"+ds.Name)
		})
	}
	return publish.UpdateDataset(ctx, c, name, func(ds *datadockv1alpha1.ClusterDataset) error {
		return mutate(&ds.Spec.Versions, &ds.Spec.DefaultVersion, "ClusterDataset "+ds.Name)
	})
}
