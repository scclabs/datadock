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

// Package publish implements the filesystem and API steps of datadock-publish.
package publish

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

var (
	nameRe    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	versionRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`)
)

// Layout is a pool storage root with staging/ and published/ below it.
type Layout struct {
	Root string
}

func (l Layout) staging(name, version string) string {
	return filepath.Join(l.Root, "staging", name, version)
}

func (l Layout) published(name, version string) string {
	return filepath.Join(l.Root, "published", name, version)
}

// Validate rejects names that could escape the layout.
func Validate(name, version string) error {
	if !nameRe.MatchString(name) || len(name) > 63 {
		return fmt.Errorf("dataset name %q must be a DNS label", name)
	}
	if !versionRe.MatchString(version) || version == datadockv1alpha1.ReservedVersionCurrent {
		return fmt.Errorf("version %q is invalid", version)
	}
	return nil
}

// Publish atomically moves staging/<name>/<version> to published/<name>/<version>.
func (l Layout) Publish(name, version string) error {
	if err := Validate(name, version); err != nil {
		return err
	}
	src, dst := l.staging(name, version), l.published(name, version)
	if fi, err := os.Lstat(src); err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("staging directory %s must be a real directory: %w", src, err)
	}
	if _, err := os.Lstat(dst); err == nil {
		return fmt.Errorf("%s already exists; published versions are immutable", dst)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return err
	}
	// rename(2) is atomic within one filesystem, so readers never see a
	// half-published version.
	return os.Rename(src, dst)
}

// SetCurrent points published/<name>/current at version atomically.
func (l Layout) SetCurrent(name, version string) error {
	if err := Validate(name, version); err != nil {
		return err
	}
	if fi, err := os.Lstat(l.published(name, version)); err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("version %s/%s is not published: %w", name, version, err)
	}
	dir := filepath.Join(l.Root, "published", name)
	tmp := filepath.Join(dir, fmt.Sprintf(".current.tmp.%d", os.Getpid()))
	_ = os.Remove(tmp)
	// Relative target so the link resolves inside any mount of the pool.
	if err := os.Symlink(version, tmp); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, datadockv1alpha1.ReservedVersionCurrent)); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

// UpdateDataset applies mutate to a ClusterDataset, retrying on conflicts.
func UpdateDataset(ctx context.Context, c client.Client, name string, mutate func(*datadockv1alpha1.ClusterDataset) error) error {
	for range 5 {
		ds := &datadockv1alpha1.ClusterDataset{}
		if err := c.Get(ctx, types.NamespacedName{Name: name}, ds); err != nil {
			return err
		}
		if err := mutate(ds); err != nil {
			return err
		}
		err := c.Update(ctx, ds)
		if !apierrors.IsConflict(err) {
			return err
		}
	}
	return fmt.Errorf("ClusterDataset %s: too many conflicts", name)
}

// SetState sets the state of a version, adding the version when register is true.
func SetState(version string, state datadockv1alpha1.DatasetVersionState, register bool) func(*datadockv1alpha1.ClusterDataset) error {
	return func(ds *datadockv1alpha1.ClusterDataset) error {
		for i := range ds.Spec.Versions {
			if ds.Spec.Versions[i].Version == version {
				ds.Spec.Versions[i].State = state
				return nil
			}
		}
		if !register {
			return fmt.Errorf("ClusterDataset %s has no version %q (use --register)", ds.Name, version)
		}
		ds.Spec.Versions = append(ds.Spec.Versions, datadockv1alpha1.DatasetVersion{Version: version, State: state})
		return nil
	}
}
