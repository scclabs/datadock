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

// Command datadock-publish publishes dataset versions. It runs where the
// pool storage is mounted read-write, moves staging/<name>/<version> to
// published/<name>/<version>, maintains the current symlink and updates the
// ClusterDataset.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"

	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
	"github.com/scclabs/datadock/internal/publish"
)

const usage = `Usage:
  datadock-publish publish     --root DIR --dataset NAME --version V [--register] [--set-default]
  datadock-publish set-default --root DIR --dataset NAME --version V
  datadock-publish deprecate   --dataset NAME --version V

--root is the pool storage root that contains staging/ and published/.
The kube context comes from KUBECONFIG or the in-cluster service account.
`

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
	fs := flag.NewFlagSet(cmd, flag.ContinueOnError)
	root := fs.String("root", "", "pool storage root containing staging/ and published/")
	name := fs.String("dataset", "", "ClusterDataset name")
	version := fs.String("version", "", "dataset version")
	register := fs.Bool("register", false, "add the version to the ClusterDataset if it is missing")
	setDefault := fs.Bool("set-default", false, "also make this version the default")
	skipAPI := fs.Bool("skip-api", false, "only touch the filesystem, do not update the ClusterDataset")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if err := publish.Validate(*name, *version); err != nil {
		return err
	}
	layout := publish.Layout{Root: *root}
	needRoot := cmd == "publish" || cmd == "set-default"
	if needRoot && *root == "" {
		return fmt.Errorf("--root is required")
	}

	var c client.Client
	if !*skipAPI {
		scheme := runtime.NewScheme()
		utilruntime.Must(datadockv1alpha1.AddToScheme(scheme))
		cfg, err := ctrl.GetConfig()
		if err != nil {
			return err
		}
		if c, err = client.New(cfg, client.Options{Scheme: scheme}); err != nil {
			return err
		}
	}
	ctx := context.Background()
	update := func(mutate func(*datadockv1alpha1.ClusterDataset) error) error {
		if c == nil {
			return nil
		}
		return publish.UpdateDataset(ctx, c, *name, mutate)
	}

	switch cmd {
	case "publish":
		if err := layout.Publish(*name, *version); err != nil {
			return err
		}
		fmt.Printf("published %s/%s\n", *name, *version)
		if *setDefault {
			if err := layout.SetCurrent(*name, *version); err != nil {
				return err
			}
		}
		return update(func(ds *datadockv1alpha1.ClusterDataset) error {
			if err := publish.SetState(*version, datadockv1alpha1.VersionStateReady, *register)(ds); err != nil {
				return err
			}
			if *setDefault {
				ds.Spec.DefaultVersion = *version
			}
			return nil
		})
	case "set-default":
		if err := layout.SetCurrent(*name, *version); err != nil {
			return err
		}
		return update(func(ds *datadockv1alpha1.ClusterDataset) error {
			ds.Spec.DefaultVersion = *version
			return nil
		})
	case "deprecate":
		return update(publish.SetState(*version, datadockv1alpha1.VersionStateDeprecated, false))
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", cmd)
	}
}
