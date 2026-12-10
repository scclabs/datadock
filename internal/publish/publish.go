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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

// ManifestFileName is written inside a published version directory when
// manifest generation is enabled.
const ManifestFileName = ".datadock-manifest.json"

// DigestMode controls how content digests are calculated during publish.
const (
	DigestModeFull = "full"
	DigestModeFast = "fast"

	podListPageSize = 500
)

var (
	nameRe    = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	versionRe = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,62}$`)
)

// Layout is a pool storage root with staging/ and published/ below it.
// When Namespace is non-empty, datasets live under staging/<namespace>/ and
// published/<namespace>/ (TenantManaged pools).
type Layout struct {
	Root      string
	Namespace string
}

// Stats summarizes the contents of a dataset version directory.
type Stats struct {
	FileCount int64  `json:"fileCount"`
	SizeBytes int64  `json:"sizeBytes"`
	Size      string `json:"size"`
	Digest    string `json:"digest,omitempty"`
}

// Manifest is the JSON file optionally written to a published version directory.
type Manifest struct {
	Dataset     string    `json:"dataset"`
	Namespace   string    `json:"namespace,omitempty"`
	Version     string    `json:"version"`
	PublishedAt time.Time `json:"publishedAt"`
	FileCount   int64     `json:"fileCount"`
	SizeBytes   int64     `json:"sizeBytes"`
	Size        string    `json:"size"`
	Digest      string    `json:"digest,omitempty"`
}

// PublishOptions controls validation, stats and manifest creation during PublishWithOptions.
type PublishOptions struct {
	ComputeStats          bool
	AllowExternalSymlinks bool
	WriteManifest         bool
	DigestMode            string
	Resume                bool
	DryRun                bool
}

func (l Layout) stagingBase() string {
	if l.Namespace != "" {
		return filepath.Join(l.Root, "staging", l.Namespace)
	}
	return filepath.Join(l.Root, "staging")
}

func (l Layout) publishedBase() string {
	if l.Namespace != "" {
		return filepath.Join(l.Root, "published", l.Namespace)
	}
	return filepath.Join(l.Root, "published")
}

func (l Layout) staging(name, version string) string {
	return filepath.Join(l.stagingBase(), name, version)
}

func (l Layout) published(name, version string) string {
	return filepath.Join(l.publishedBase(), name, version)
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

// ValidateDatasetName validates only the dataset name.
func ValidateDatasetName(name string) error {
	if !nameRe.MatchString(name) || len(name) > 63 {
		return fmt.Errorf("dataset name %q must be a DNS label", name)
	}
	return nil
}

// Publish atomically moves staging/<name>/<version> to published/<name>/<version>.
func (l Layout) Publish(name, version string) error {
	_, err := l.PublishWithOptions(name, version, PublishOptions{AllowExternalSymlinks: true})
	return err
}

func (l Layout) withDatasetLock(name string, fn func() error) error {
	lockDir := filepath.Join(l.publishedBase(), name)
	if err := os.MkdirAll(lockDir, 0o755); err != nil {
		return err
	}
	lockPath := filepath.Join(lockDir, ".datadock.lock")
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return fmt.Errorf("open lock file %s: %w", lockPath, err)
	}
	defer func() { _ = f.Close() }()
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX); err != nil {
		return fmt.Errorf("acquire lock %s: %w", lockPath, err)
	}
	defer func() { _ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN) }()
	return fn()
}

// PublishWithOptions validates, optionally computes stats and writes a manifest,
// and atomically moves staging/<name>/<version> to published/<name>/<version>.
func (l Layout) PublishWithOptions(name, version string, opts PublishOptions) (Stats, error) {
	if err := Validate(name, version); err != nil {
		return Stats{}, err
	}
	if opts.DigestMode == "" {
		opts.DigestMode = DigestModeFull
	}
	if opts.DigestMode != DigestModeFull && opts.DigestMode != DigestModeFast {
		return Stats{}, fmt.Errorf("invalid digest mode %q: must be %s or %s", opts.DigestMode, DigestModeFull, DigestModeFast)
	}

	var (
		stats Stats
		runFn = func() error {
			src, dst := l.staging(name, version), l.published(name, version)

			// Resume mode: directory was already moved in a previous attempt.
			if opts.Resume {
				if _, srcErr := os.Lstat(src); errors.Is(srcErr, os.ErrNotExist) {
					if fi, dstErr := os.Lstat(dst); dstErr == nil && fi.IsDir() && fi.Mode()&os.ModeSymlink == 0 {
						if opts.ComputeStats || opts.WriteManifest {
							var err error
							stats, err = inspectDir(dst, opts.AllowExternalSymlinks, opts.WriteManifest, opts.DigestMode)
							return err
						}
						return nil
					}
				}
			}

			if fi, err := os.Lstat(src); err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				return fmt.Errorf("staging directory %s must be a real directory: %w", src, err)
			}
			if _, err := os.Lstat(dst); err == nil {
				return fmt.Errorf("%s already exists; published versions are immutable", dst)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}

			if opts.ComputeStats || !opts.AllowExternalSymlinks || opts.WriteManifest {
				var err error
				stats, err = inspectDir(src, opts.AllowExternalSymlinks, opts.WriteManifest, opts.DigestMode)
				if err != nil {
					return err
				}
			}
			if opts.DryRun {
				return nil
			}

			if opts.WriteManifest {
				m := Manifest{
					Dataset:     name,
					Namespace:   l.Namespace,
					Version:     version,
					PublishedAt: time.Now().UTC(),
					FileCount:   stats.FileCount,
					SizeBytes:   stats.SizeBytes,
					Size:        stats.Size,
					Digest:      stats.Digest,
				}
				data, err := json.MarshalIndent(m, "", "  ")
				if err != nil {
					return err
				}
				if err := os.WriteFile(filepath.Join(src, ManifestFileName), append(data, '\n'), 0o644); err != nil {
					return fmt.Errorf("write manifest: %w", err)
				}
			}

			if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
				return err
			}
			// rename(2) is atomic within one filesystem, so readers never see a
			// half-published version.
			return os.Rename(src, dst)
		}
	)

	if opts.DryRun {
		return stats, runFn()
	}
	return stats, l.withDatasetLock(name, runFn)
}

type fileMeta struct {
	rel   string
	size  int64
	mtime int64
}

// inspectDir walks dir, rejects external symlinks if disallowed, counts files
// and bytes, and optionally computes a deterministic SHA-256 digest.
func inspectDir(dir string, allowExternalSymlinks, computeDigest bool, digestMode string) (Stats, error) {
	absRoot, err := filepath.Abs(dir)
	if err != nil {
		return Stats{}, err
	}
	realRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return Stats{}, err
	}

	var (
		files  []fileMeta
		stats  Stats
		hasher = sha256.New()
	)
	err = filepath.WalkDir(absRoot, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Name() == ManifestFileName && filepath.Dir(p) == absRoot {
			return nil
		}
		typ := d.Type()
		if typ&os.ModeSymlink != 0 {
			if !allowExternalSymlinks {
				target, err := os.Readlink(p)
				if err != nil {
					return err
				}
				resolved := target
				if !filepath.IsAbs(resolved) {
					resolved = filepath.Join(filepath.Dir(p), target)
				}
				resolved = filepath.Clean(resolved)
				if realTarget, err := filepath.EvalSymlinks(resolved); err == nil {
					resolved = realTarget
				}
				rel, err := filepath.Rel(realRoot, resolved)
				if err != nil || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
					return fmt.Errorf("symlink %s points outside dataset version directory (%s)", p, target)
				}
			}
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		stats.FileCount++
		stats.SizeBytes += info.Size()
		if computeDigest {
			rel, err := filepath.Rel(absRoot, p)
			if err != nil {
				return err
			}
			files = append(files, fileMeta{
				rel:   filepath.ToSlash(rel),
				size:  info.Size(),
				mtime: info.ModTime().UnixNano(),
			})
		}
		return nil
	})
	if err != nil {
		return Stats{}, err
	}
	stats.Size = FormatIEC(stats.SizeBytes)

	if computeDigest {
		slices.SortFunc(files, func(a, b fileMeta) int { return strings.Compare(a.rel, b.rel) })
		for _, fm := range files {
			if digestMode == DigestModeFast {
				if _, err := fmt.Fprintf(hasher, "%s\x00%d\x00%d\n", fm.rel, fm.size, fm.mtime); err != nil {
					return Stats{}, err
				}
				continue
			}
			if _, err := fmt.Fprintf(hasher, "%s\x00", fm.rel); err != nil {
				return Stats{}, err
			}
			f, err := os.Open(filepath.Join(absRoot, filepath.FromSlash(fm.rel)))
			if err != nil {
				return Stats{}, err
			}
			_, copyErr := io.Copy(hasher, f)
			closeErr := f.Close()
			if copyErr != nil {
				return Stats{}, copyErr
			}
			if closeErr != nil {
				return Stats{}, closeErr
			}
			if _, err := hasher.Write([]byte{'\n'}); err != nil {
				return Stats{}, err
			}
		}
		prefix := "sha256:"
		if digestMode == DigestModeFast {
			prefix = "sha256-meta:"
		}
		stats.Digest = prefix + hex.EncodeToString(hasher.Sum(nil))
	}
	return stats, nil
}

// FormatIEC formats a byte count using binary (IEC) units.
func FormatIEC(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dB", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit && exp < 4; n /= unit {
		div *= unit
		exp++
	}
	suffixes := []string{"KiB", "MiB", "GiB", "TiB", "PiB"}
	return fmt.Sprintf("%.1f%s", float64(b)/float64(div), suffixes[exp])
}

// SetCurrent points published/<name>/current at version atomically.
func (l Layout) SetCurrent(name, version string) error {
	if err := Validate(name, version); err != nil {
		return err
	}
	if fi, err := os.Lstat(l.published(name, version)); err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("version %s/%s is not published: %w", name, version, err)
	}
	return l.withDatasetLock(name, func() error {
		dir := filepath.Join(l.publishedBase(), name)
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
	})
}

// RemovePublished deletes published/<name>/<version> from disk.
func (l Layout) RemovePublished(name, version string) error {
	if err := Validate(name, version); err != nil {
		return err
	}
	return l.withDatasetLock(name, func() error {
		dst := l.published(name, version)
		fi, err := os.Lstat(dst)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			return err
		}
		if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%s is not a real directory", dst)
		}
		return os.RemoveAll(dst)
	})
}

// ScanPublished returns a map of dataset -> sorted version names found under published/.
func (l Layout) ScanPublished() (map[string][]string, error) {
	base := l.publishedBase()
	entries, err := os.ReadDir(base)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return map[string][]string{}, nil
		}
		return nil, err
	}
	out := make(map[string][]string, len(entries))
	for _, dsEnt := range entries {
		if !dsEnt.IsDir() || !nameRe.MatchString(dsEnt.Name()) {
			continue
		}
		verEntries, err := os.ReadDir(filepath.Join(base, dsEnt.Name()))
		if err != nil {
			return nil, err
		}
		var vers []string
		for _, vEnt := range verEntries {
			vn := vEnt.Name()
			if vn == datadockv1alpha1.ReservedVersionCurrent || !versionRe.MatchString(vn) {
				continue
			}
			fi, err := os.Lstat(filepath.Join(base, dsEnt.Name(), vn))
			if err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				continue
			}
			vers = append(vers, vn)
		}
		slices.Sort(vers)
		out[dsEnt.Name()] = vers
	}
	return out, nil
}

// ReadCurrent returns the symlink target of published/<name>/current, or "".
func (l Layout) ReadCurrent(name string) (string, error) {
	target, err := os.Readlink(filepath.Join(l.publishedBase(), name, datadockv1alpha1.ReservedVersionCurrent))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", nil
		}
		return "", err
	}
	return target, nil
}

// VerifyIssue describes one discrepancy between filesystem and Kubernetes CRs.
type VerifyIssue struct {
	Dataset string `json:"dataset"`
	Version string `json:"version,omitempty"`
	Code    string `json:"code"`
	Message string `json:"message"`
}

// VerifyDataset compares one dataset's CR versions and defaultVersion against disk.
func (l Layout) VerifyDataset(name, defaultVersion string, versions []datadockv1alpha1.DatasetVersion) ([]VerifyIssue, error) {
	scanned, err := l.ScanPublished()
	if err != nil {
		return nil, err
	}
	return l.VerifyDatasetWithScanned(name, defaultVersion, versions, scanned[name])
}

// VerifyDatasetWithScanned compares one dataset against a pre-scanned list of
// on-disk versions, avoiding O(D^2) directory scans during bulk verification.
func (l Layout) VerifyDatasetWithScanned(
	name, defaultVersion string,
	versions []datadockv1alpha1.DatasetVersion,
	diskVersions []string,
) ([]VerifyIssue, error) {
	var issues []VerifyIssue
	crVersions := make(map[string]datadockv1alpha1.DatasetVersion, len(versions))
	for _, v := range versions {
		crVersions[v.Version] = v
		if v.Mountable() {
			dst := l.published(name, v.Version)
			if fi, err := os.Lstat(dst); err != nil || !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 {
				issues = append(issues, VerifyIssue{
					Dataset: name, Version: v.Version, Code: "MissingOnDisk",
					Message: fmt.Sprintf("version %s is %s in CR but directory %s does not exist", v.Version, v.State, dst),
				})
			}
		}
	}

	for _, diskVer := range diskVersions {
		v, ok := crVersions[diskVer]
		if !ok {
			issues = append(issues, VerifyIssue{
				Dataset: name, Version: diskVer, Code: "UnregisteredOnDisk",
				Message: fmt.Sprintf("directory published/%s/%s exists on disk but is not registered in CR", name, diskVer),
			})
		} else if !v.Mountable() {
			issues = append(issues, VerifyIssue{
				Dataset: name, Version: diskVer, Code: "NotReadyInCR",
				Message: fmt.Sprintf("directory published/%s/%s exists on disk but CR state is %s", name, diskVer, v.State),
			})
		}
	}

	cur, err := l.ReadCurrent(name)
	if err != nil {
		return nil, err
	}
	if defaultVersion != "" && cur != defaultVersion {
		issues = append(issues, VerifyIssue{
			Dataset: name, Version: defaultVersion, Code: "CurrentSymlinkMismatch",
			Message: fmt.Sprintf("CR defaultVersion is %q but current symlink points to %q", defaultVersion, cur),
		})
	}
	return issues, nil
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

// UpdateTenantDataset applies mutate to a namespaced Dataset, retrying on conflicts.
func UpdateTenantDataset(ctx context.Context, c client.Client, namespace, name string, mutate func(*datadockv1alpha1.Dataset) error) error {
	for range 5 {
		ds := &datadockv1alpha1.Dataset{}
		if err := c.Get(ctx, types.NamespacedName{Namespace: namespace, Name: name}, ds); err != nil {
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
	return fmt.Errorf("dataset %s/%s: too many conflicts", namespace, name)
}

// SetState sets the state of a version on a ClusterDataset, adding the version
// when register is true.
func SetState(version string, state datadockv1alpha1.DatasetVersionState, register bool) func(*datadockv1alpha1.ClusterDataset) error {
	return func(ds *datadockv1alpha1.ClusterDataset) error {
		return applyVersionUpdate(&ds.Spec.Versions, "ClusterDataset "+ds.Name, version, state, register, nil, nil)
	}
}

// SetVersionWithStats updates a version's state and optional stats/publishedAt on a slice.
func SetVersionWithStats(versions *[]datadockv1alpha1.DatasetVersion, label, version string, state datadockv1alpha1.DatasetVersionState, register bool, stats *Stats, publishedAt *metav1.Time) error {
	return applyVersionUpdate(versions, label, version, state, register, stats, publishedAt)
}

func applyVersionUpdate(
	versions *[]datadockv1alpha1.DatasetVersion,
	label, version string,
	state datadockv1alpha1.DatasetVersionState,
	register bool,
	stats *Stats,
	publishedAt *metav1.Time,
) error {
	for i := range *versions {
		if (*versions)[i].Version == version {
			(*versions)[i].State = state
			if stats != nil && stats.Size != "" {
				(*versions)[i].Size = stats.Size
				(*versions)[i].FileCount = stats.FileCount
				if stats.Digest != "" {
					(*versions)[i].Digest = stats.Digest
				}
			}
			if publishedAt != nil {
				(*versions)[i].PublishedAt = publishedAt
			}
			return nil
		}
	}
	if !register {
		return fmt.Errorf("%s has no version %q (use --register)", label, version)
	}
	v := datadockv1alpha1.DatasetVersion{Version: version, State: state, PublishedAt: publishedAt}
	if stats != nil && stats.Size != "" {
		v.Size = stats.Size
		v.FileCount = stats.FileCount
		v.Digest = stats.Digest
	}
	*versions = append(*versions, v)
	return nil
}

// RemoveVersion removes a Deprecated non-default version from versions.
func RemoveVersion(versions *[]datadockv1alpha1.DatasetVersion, defaultVersion, label, version string) error {
	if defaultVersion == version {
		return fmt.Errorf("%s: cannot unpublish defaultVersion %q; switch defaultVersion first", label, version)
	}
	for i := range *versions {
		if (*versions)[i].Version == version {
			if (*versions)[i].State != datadockv1alpha1.VersionStateDeprecated {
				return fmt.Errorf("%s: version %q has state %s; deprecate it before unpublishing", label, version, (*versions)[i].State)
			}
			*versions = append((*versions)[:i], (*versions)[i+1:]...)
			return nil
		}
	}
	return fmt.Errorf("%s has no version %q", label, version)
}

// FindActivePodsUsing lists non-terminal pods currently mounting dataset/version
// using paginated list calls to keep memory bounded on huge clusters.
func FindActivePodsUsing(ctx context.Context, c client.Reader, kind datadockv1alpha1.MountKind, namespace, dataset, version string) ([]string, error) {
	var (
		using         []string
		continueToken string
	)
	for {
		pods := &corev1.PodList{}
		opts := []client.ListOption{client.Limit(podListPageSize)}
		if namespace != "" {
			opts = append(opts, client.InNamespace(namespace))
		}
		if continueToken != "" {
			opts = append(opts, client.Continue(continueToken))
		}
		if err := c.List(ctx, pods, opts...); err != nil {
			return nil, err
		}
		for i := range pods.Items {
			p := &pods.Items[i]
			if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
				continue
			}
			raw := p.Annotations[datadockv1alpha1.AnnotationResolved]
			if raw == "" {
				continue
			}
			var resolved []datadockv1alpha1.ResolvedMount
			if err := json.Unmarshal([]byte(raw), &resolved); err != nil {
				continue
			}
			for _, r := range resolved {
				if r.Kind == string(kind) && r.Name == dataset && (version == "" || r.Version == version) {
					using = append(using, p.Namespace+"/"+p.Name)
					break
				}
			}
		}
		if pods.Continue == "" {
			break
		}
		continueToken = pods.Continue
	}
	slices.Sort(using)
	return using, nil
}
