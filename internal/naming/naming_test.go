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

package naming

import (
	"strings"
	"testing"
)

func TestPVNameFitsSubdomain(t *testing.T) {
	short := PVName("public-main", "ws-alpha")
	if short != "pv-datadock-public-main-ws-alpha" {
		t.Fatalf("unexpected name %q", short)
	}
	long := PVName(strings.Repeat("p", 49), strings.Repeat("n", 63)+strings.Repeat("x", 200))
	if len(long) > 253 {
		t.Fatalf("name too long: %d", len(long))
	}
	if long == PVName(strings.Repeat("p", 49), strings.Repeat("n", 63)+strings.Repeat("y", 200)) {
		t.Fatal("hash suffix does not disambiguate")
	}
}

func TestVolumeHandle(t *testing.T) {
	if got := VolumeHandle("datadock-{pool}-{namespace}", "p", "ns"); got != "datadock-p-ns" {
		t.Fatalf("got %q", got)
	}
	if !UnknownPlaceholder("x-{namespace}-{foo}") || UnknownPlaceholder("{pool}/{namespace}") {
		t.Fatal("placeholder detection is wrong")
	}
}

func TestEnvNames(t *testing.T) {
	if got := DatasetEnv("fineweb-edu"); got != "DATASET_FINEWEB_EDU_DIR" {
		t.Fatalf("got %q", got)
	}
	if got := PoolEnv("public-main"); got != "DATADOCK_POOL_PUBLIC_MAIN_DIR" {
		t.Fatalf("got %q", got)
	}
}
