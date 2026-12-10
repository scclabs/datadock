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

package mounts

import (
	"strings"
	"testing"
)

func TestParse(t *testing.T) {
	ok := []string{
		`[{"name":"fineweb-edu","version":"v1","mountPath":"/dataset/fineweb"}]`,
		`[{"name":"fineweb-edu","version":"v1","subPath":"train/shard-0","mountPath":"/dataset/train","envName":"TRAIN_DIR"}]`,
		`[{"name":"fineweb-edu","version":"v1","mountPath":"/dataset/noenv","disableEnv":true}]`,
		`[{"pool":"public-main","mountPath":"/datasets"}]`,
		`[{"pool":"*","mountPath":"/datasets","containerNames":["dev"]}]`,
		`[{"kind":"ClusterDataset","name":"a","mountPath":"/a"}]`,
		`[{"kind":"Dataset","name":"private-ds","version":"v1","mountPath":"/data/private"}]`,
	}
	for _, raw := range ok {
		if _, err := Parse(raw); err != nil {
			t.Errorf("%s: %v", raw, err)
		}
	}

	bad := map[string]string{
		`{}`: "JSON array",
		`[]`: "empty",
		`[{"name":"a","pool":"p","mountPath":"/a"}]`:                         "mutually exclusive",
		`[{"mountPath":"/a"}]`:                                               "one of name or pool",
		`[{"pool":"p","version":"v1","mountPath":"/a"}]`:                     "version cannot",
		`[{"kind":"Unknown","name":"a","mountPath":"/a"}]`:                   "not supported",
		`[{"kind":"Dataset","pool":"p","mountPath":"/a"}]`:                   "pool mount is not supported",
		`[{"pool":"p","subPath":"sub","mountPath":"/a"}]`:                    "subPath cannot",
		`[{"name":"a","subPath":"/abs","mountPath":"/a"}]`:                   "must be relative",
		`[{"name":"a","subPath":"../escape","mountPath":"/a"}]`:              "traversal",
		`[{"name":"a","subPath":"ok/../escape","mountPath":"/a"}]`:           "traversal",
		`[{"name":"a","mountPath":"/a","envName":"1BAD"}]`:                   "POSIX",
		`[{"name":"a","mountPath":"/a","envName":"GOOD","disableEnv":true}]`: "mutually exclusive",
		`[{"pool":"*","mountPath":"/a","envName":"ALL"}]`:                    "wildcard pool",
		`[{"name":"a","version":"current","mountPath":"/a"}]`:                "reserved",
		`[{"name":"a","mountPath":"/a","extra":1}]`:                          "unknown field",
		`[{"name":"a","mountPath":"/a"}] {"extra":true}`:                     "trailing data",
		`[{"name":"../secret","mountPath":"/a"}]`:                            "valid DNS label",
		`[{"pool":"../secret","mountPath":"/a"}]`:                            "DNS label",
		`[{"name":"a","version":"../v1","mountPath":"/a"}]`:                  "invalid characters",
		`[{"name":"a","mountPath":"/a","containerNames":[""]}]`:              "empty names",
	}
	for raw, want := range bad {
		_, err := Parse(raw)
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: want error containing %q, got %v", raw, want, err)
		}
	}

	reqs, err := Parse(`[{"name":"fineweb-edu","mountPath":"/d","containerNames":["app","app"]}]`)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(reqs[0].ContainerNames) != 1 || reqs[0].ContainerNames[0] != "app" {
		t.Fatalf("expected deduplicated containerNames, got %v", reqs[0].ContainerNames)
	}
}

func TestValidateMountPath(t *testing.T) {
	for _, p := range []string{
		"", "data", "/data/", "/a/../b", "/a//b", "/", "/etc", "/etc/passwd",
		"/etc/kubernetes/admin.conf", "/bin/sh", "/usr/local/bin", "/proc", "/proc/1",
		"/sys/fs", "/dev/shm", "/run/secrets", "/var", "/var/run", "/var/run/secrets",
		`/a\b`, "/a:b", "/a\nb", "/a\x7fb",
	} {
		if ValidateMountPath(p) == nil {
			t.Errorf("%q should be rejected", p)
		}
	}
	for _, p := range []string{"/data", "/dataset/fineweb", "/etc-data", "/home/u/data"} {
		if err := ValidateMountPath(p); err != nil {
			t.Errorf("%q: %v", p, err)
		}
	}
}

func TestOverlap(t *testing.T) {
	cases := []struct {
		a, b string
		want bool
	}{
		{"/a", "/a", true},
		{"/a", "/a/b", true},
		{"/a/b", "/a", true},
		{"/a", "/ab", false},
		{"/data/x", "/data/y", false},
	}
	for _, c := range cases {
		if got := Overlap(c.a, c.b); got != c.want {
			t.Errorf("Overlap(%q,%q)=%v", c.a, c.b, got)
		}
	}
}
