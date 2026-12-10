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

// Package mounts parses and validates the pod mount annotation.
package mounts

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"

	datadockv1alpha1 "github.com/scclabs/datadock/api/v1alpha1"
)

// MaxRequests bounds the size of one annotation.
const MaxRequests = 64

// systemPaths may never be shadowed by a dataset mount.
var systemPaths = map[string]struct{}{
	"/": {}, "/bin": {}, "/sbin": {}, "/usr": {}, "/etc": {}, "/lib": {}, "/lib64": {},
	"/proc": {}, "/sys": {}, "/dev": {}, "/run": {}, "/var/run": {},
}

// Parse decodes and statically validates the annotation value.
func Parse(raw string) ([]datadockv1alpha1.MountRequest, error) {
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var reqs []datadockv1alpha1.MountRequest
	if err := dec.Decode(&reqs); err != nil {
		return nil, fmt.Errorf("%s must be a JSON array of mount requests: %w", datadockv1alpha1.AnnotationMounts, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, fmt.Errorf("%s must contain a single JSON array without trailing data", datadockv1alpha1.AnnotationMounts)
	}
	if len(reqs) == 0 {
		return nil, fmt.Errorf("%s is empty", datadockv1alpha1.AnnotationMounts)
	}
	if len(reqs) > MaxRequests {
		return nil, fmt.Errorf("%s has %d entries, at most %d are allowed", datadockv1alpha1.AnnotationMounts, len(reqs), MaxRequests)
	}
	for i := range reqs {
		if err := Validate(&reqs[i]); err != nil {
			return nil, fmt.Errorf("mount %d: %w", i, err)
		}
	}
	return reqs, nil
}

// Validate checks one request and defaults its kind.
func Validate(r *datadockv1alpha1.MountRequest) error {
	if r.Kind == "" {
		r.Kind = datadockv1alpha1.MountKindClusterDataset
	}
	if err := validateTarget(r); err != nil {
		return err
	}
	if err := validateEnvAndSubPath(r); err != nil {
		return err
	}
	if err := validateContainerNames(r); err != nil {
		return err
	}
	return ValidateMountPath(r.MountPath)
}

func validateTarget(r *datadockv1alpha1.MountRequest) error {
	switch {
	case r.Name != "" && r.Pool != "":
		return errors.New("name and pool are mutually exclusive")
	case r.Name == "" && r.Pool == "":
		return errors.New("one of name or pool is required")
	case r.Pool != "" && r.Version != "":
		return errors.New("version cannot be combined with pool")
	}
	if r.Kind != datadockv1alpha1.MountKindClusterDataset && r.Kind != datadockv1alpha1.MountKindDataset {
		return fmt.Errorf("kind %q is not supported; must be %s or %s",
			r.Kind, datadockv1alpha1.MountKindClusterDataset, datadockv1alpha1.MountKindDataset)
	}
	if r.Kind == datadockv1alpha1.MountKindDataset && r.Pool != "" {
		return fmt.Errorf("pool mount is not supported for kind %s", datadockv1alpha1.MountKindDataset)
	}
	if r.Name != "" && !isDNSLabel(r.Name, 63) {
		return fmt.Errorf("name %q must be a valid DNS label", r.Name)
	}
	if r.Pool != "" && r.Pool != datadockv1alpha1.PoolWildcard && !isDNSLabel(r.Pool, 49) {
		return fmt.Errorf("pool %q must be %q or a DNS label of at most 49 characters", r.Pool, datadockv1alpha1.PoolWildcard)
	}
	if r.Version != "" {
		if r.Version == datadockv1alpha1.ReservedVersionCurrent {
			return fmt.Errorf("version %q is reserved; pin an explicit version", r.Version)
		}
		if !isValidVersion(r.Version) {
			return fmt.Errorf("version %q contains invalid characters", r.Version)
		}
	}
	return nil
}

func validateEnvAndSubPath(r *datadockv1alpha1.MountRequest) error {
	if r.Pool != "" && r.SubPath != "" {
		return errors.New("subPath cannot be combined with pool")
	}
	if r.EnvName != "" && r.DisableEnv {
		return errors.New("envName and disableEnv are mutually exclusive")
	}
	if r.Pool == datadockv1alpha1.PoolWildcard && r.EnvName != "" {
		return errors.New("envName cannot be combined with wildcard pool")
	}
	if r.EnvName != "" && !isValidEnvName(r.EnvName) {
		return fmt.Errorf("envName %q must be a valid POSIX environment variable name", r.EnvName)
	}
	if r.SubPath != "" {
		cleanSub, err := ValidateSubPath(r.SubPath)
		if err != nil {
			return err
		}
		r.SubPath = cleanSub
	}
	return nil
}

func validateContainerNames(r *datadockv1alpha1.MountRequest) error {
	if len(r.ContainerNames) == 0 {
		return nil
	}
	seen := make([]string, 0, len(r.ContainerNames))
	for _, cn := range r.ContainerNames {
		if cn == "" {
			return errors.New("containerNames must not contain empty names")
		}
		if !slices.Contains(seen, cn) {
			seen = append(seen, cn)
		}
	}
	r.ContainerNames = seen
	return nil
}

// ValidateMountPath rejects relative, unclean and system paths.
func ValidateMountPath(p string) error {
	switch {
	case p == "":
		return errors.New("mountPath is required")
	case !strings.HasPrefix(p, "/"):
		return fmt.Errorf("mountPath %q must be absolute", p)
	case path.Clean(p) != p:
		return fmt.Errorf("mountPath %q is not clean", p)
	case hasForbiddenPathChar(p):
		return fmt.Errorf("mountPath %q contains a forbidden character", p)
	}
	if isSystemPath(p) {
		return fmt.Errorf("mountPath %q would shadow a system directory", p)
	}
	return nil
}

// ValidateSubPath validates a relative subPath inside a dataset version and
// returns its cleaned form.
func ValidateSubPath(p string) (string, error) {
	if p == "" {
		return "", errors.New("subPath must not be empty")
	}
	if strings.HasPrefix(p, "/") {
		return "", fmt.Errorf("subPath %q must be relative", p)
	}
	if hasForbiddenPathChar(p) {
		return "", fmt.Errorf("subPath %q contains a forbidden character", p)
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == ".." || seg == "." || seg == "" {
			return "", fmt.Errorf("subPath %q must be clean and must not contain traversal segments", p)
		}
	}
	cleaned := path.Clean(p)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("subPath %q escapes dataset root", p)
	}
	return cleaned, nil
}

func isValidEnvName(s string) bool {
	if len(s) == 0 || len(s) > 128 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isLetter := (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || c == '_'
		isDigit := c >= '0' && c <= '9'
		if i == 0 && !isLetter {
			return false
		}
		if !isLetter && !isDigit {
			return false
		}
	}
	return true
}

func isDNSLabel(s string, maxLen int) bool {
	if len(s) == 0 || len(s) > maxLen {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9')
		if isAlphaNum {
			continue
		}
		if c == '-' && i > 0 && i < len(s)-1 {
			continue
		}
		return false
	}
	return true
}

func isValidVersion(s string) bool {
	if len(s) == 0 || len(s) > 63 {
		return false
	}
	for i := range len(s) {
		c := s[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if isAlphaNum {
			continue
		}
		if i > 0 && (c == '.' || c == '_' || c == '-') {
			continue
		}
		return false
	}
	return true
}

func hasForbiddenPathChar(p string) bool {
	for i := range len(p) {
		c := p[i]
		if c < 0x20 || c == 0x7f || c == '\\' || c == ':' {
			return true
		}
	}
	return false
}

func isSystemPath(p string) bool {
	if _, ok := systemPaths[p]; ok {
		return true
	}
	for sys := range systemPaths {
		if sys != "/" && Overlap(p, sys) {
			return true
		}
	}
	return false
}

// Overlap reports whether two clean absolute paths are equal or nested.
func Overlap(a, b string) bool {
	if a == b {
		return true
	}
	if len(a) > len(b) {
		a, b = b, a
	}
	return a == "/" || strings.HasPrefix(b, a+"/")
}
