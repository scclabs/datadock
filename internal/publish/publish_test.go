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

package publish

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

func TestPublishAndSetCurrent(t *testing.T) {
	root := t.TempDir()
	l := Layout{Root: root}
	staged := filepath.Join(root, "staging", "fineweb-edu", "v1")
	if err := os.MkdirAll(staged, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staged, "part-0"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := l.SetCurrent("fineweb-edu", "v1"); err == nil {
		t.Fatal("current must not point at an unpublished version")
	}
	if err := l.Publish("fineweb-edu", "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "published", "fineweb-edu", "v1", "part-0")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(staged); !os.IsNotExist(err) {
		t.Fatal("staging directory should be gone")
	}
	if err := os.MkdirAll(staged, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := l.Publish("fineweb-edu", "v1"); err == nil {
		t.Fatal("republishing must fail")
	}

	if err := l.SetCurrent("fineweb-edu", "v1"); err != nil {
		t.Fatal(err)
	}
	target, err := os.Readlink(filepath.Join(root, "published", "fineweb-edu", "current"))
	if err != nil || target != "v1" {
		t.Fatalf("current -> %q, %v", target, err)
	}
}

func TestValidate(t *testing.T) {
	for _, c := range [][2]string{{"../x", "v1"}, {"a", "../v1"}, {"a", "current"}, {"A", "v1"}, {"a", ""}} {
		if Validate(c[0], c[1]) == nil {
			t.Errorf("%v should be invalid", c)
		}
	}
}

func TestPublishRejectsSymlinkStaging(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	l := Layout{Root: root}
	parent := filepath.Join(root, "staging", "fineweb-edu")
	if err := os.MkdirAll(parent, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(parent, "v1")); err != nil {
		t.Fatal(err)
	}
	if err := l.Publish("fineweb-edu", "v1"); err == nil {
		t.Fatal("expected symlink staging directory to be rejected")
	}
}

func TestPublishWithOptionsStatsManifestAndVerify(t *testing.T) {
	root := t.TempDir()
	l := Layout{Root: root}
	staged := filepath.Join(root, "staging", "fineweb-edu", "v1")
	if err := os.MkdirAll(filepath.Join(staged, "train"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staged, "train", "a.bin"), make([]byte, 2048), 0o644); err != nil {
		t.Fatal(err)
	}

	// Dry run leaves staging untouched.
	stats, err := l.PublishWithOptions("fineweb-edu", "v1", PublishOptions{
		ComputeStats:  true,
		WriteManifest: true,
		DryRun:        true,
	})
	if err != nil {
		t.Fatalf("dry-run publish: %v", err)
	}
	if stats.FileCount != 1 || stats.Size != "2.0KiB" || !strings.HasPrefix(stats.Digest, "sha256:") {
		t.Fatalf("unexpected stats: %+v", stats)
	}
	if _, err := os.Stat(staged); err != nil {
		t.Fatal("dry-run should not move staging directory")
	}

	// Real publish with manifest.
	stats, err = l.PublishWithOptions("fineweb-edu", "v1", PublishOptions{
		ComputeStats:  true,
		WriteManifest: true,
	})
	if err != nil {
		t.Fatalf("publish: %v", err)
	}
	if _, err := os.Stat(filepath.Join(root, "published", "fineweb-edu", "v1", ManifestFileName)); err != nil {
		t.Fatalf("manifest not written: %v", err)
	}

	// Resume on already-published version succeeds.
	if _, err := l.PublishWithOptions("fineweb-edu", "v1", PublishOptions{ComputeStats: true, Resume: true}); err != nil {
		t.Fatalf("resume publish: %v", err)
	}

	// Verify detects current symlink mismatch, then passes after SetCurrent.
	versions := []datadockv1alpha1.DatasetVersion{{Version: "v1", State: datadockv1alpha1.VersionStateReady}}
	issues, err := l.VerifyDataset("fineweb-edu", "v1", versions)
	if err != nil {
		t.Fatal(err)
	}
	if len(issues) != 1 || issues[0].Code != "CurrentSymlinkMismatch" {
		t.Fatalf("unexpected verify issues: %+v", issues)
	}
	if err := l.SetCurrent("fineweb-edu", "v1"); err != nil {
		t.Fatal(err)
	}
	issues, err = l.VerifyDataset("fineweb-edu", "v1", versions)
	if err != nil || len(issues) != 0 {
		t.Fatalf("expected 0 verify issues, got %+v (err=%v)", issues, err)
	}

	// External symlink inside staging is rejected by default.
	outside := filepath.Join(t.TempDir(), "secret.txt")
	_ = os.WriteFile(outside, []byte("secret"), 0o600)
	v2Stage := filepath.Join(root, "staging", "fineweb-edu", "v2")
	_ = os.MkdirAll(v2Stage, 0o755)
	_ = os.Symlink(outside, filepath.Join(v2Stage, "escape"))
	if _, err := l.PublishWithOptions("fineweb-edu", "v2", PublishOptions{ComputeStats: true}); err == nil {
		t.Fatal("expected external symlink to be rejected")
	}

	// RemovePublished cleans disk directory.
	if err := l.RemovePublished("fineweb-edu", "v1"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "published", "fineweb-edu", "v1")); !os.IsNotExist(err) {
		t.Fatal("published dir should be removed")
	}
}

func TestTenantLayout(t *testing.T) {
	root := t.TempDir()
	l := Layout{Root: root, Namespace: "team-a"}
	staged := filepath.Join(root, "staging", "team-a", "priv", "v1")
	if err := os.MkdirAll(staged, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staged, "f.txt"), []byte("hi"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := l.PublishWithOptions("priv", "v1", PublishOptions{ComputeStats: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "published", "team-a", "priv", "v1", "f.txt")); err != nil {
		t.Fatalf("tenant published file missing: %v", err)
	}
}
