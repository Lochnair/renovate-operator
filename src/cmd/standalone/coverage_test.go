package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestConfigKeyCoverage guards the silent-empty-string footgun: config.GetValue
// returns "" for any key not registered in the descriptor list. Every key the
// packages the standalone entrypoint wires can read must be declared.
func TestConfigKeyCoverage(t *testing.T) {
	registered := map[string]bool{}
	for _, d := range configDescriptors() {
		registered[d.Key] = true
	}

	// Packages reused verbatim by the standalone entrypoint.
	pkgs := []string{"ui", "webhook", "scheduler", "metricStore", "health", "internal/telemetry"}
	re := regexp.MustCompile(`config\.GetValue\("([A-Z0-9_]+)"\)`)

	// Keys read only by code paths standalone never executes. WEBHOOK_SERVER_PORT
	// is read by webhook.Server.Run, which standalone does not call: it mounts
	// the webhook routes on the UI router instead of a second listener.
	ignored := map[string]bool{"WEBHOOK_SERVER_PORT": true}

	missing := map[string]string{}
	for _, pkg := range pkgs {
		root := filepath.Join("..", "..", pkg)
		_ = filepath.WalkDir(root, func(path string, _ os.DirEntry, err error) error {
			if err != nil || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
				return nil
			}
			b, err := os.ReadFile(path)
			if err != nil {
				return nil
			}
			for _, m := range re.FindAllStringSubmatch(string(b), -1) {
				if !registered[m[1]] && !ignored[m[1]] {
					missing[m[1]] = path
				}
			}
			return nil
		})
	}

	for key, path := range missing {
		t.Errorf("config key %q read by %s is not in configDescriptors()", key, path)
	}
}
