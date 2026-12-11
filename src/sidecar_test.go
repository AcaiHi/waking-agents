package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func setTempUserHome(t *testing.T) string {
	t.Helper()
	tmpHome := t.TempDir()
	t.Setenv("HOME", tmpHome)
	t.Setenv("USERPROFILE", tmpHome)
	return tmpHome
}

func TestInstallAndUninstallSidecar(t *testing.T) {
	tmpHome := setTempUserHome(t)

	manifestPath := filepath.Join(tmpHome, ".gemini", "config", "sidecars", sidecarID, "sidecar.json")
	configPath := filepath.Join(tmpHome, ".gemini", "config", "config.json")

	// 1. Install with default os.Executable() and verify JSON output.
	var out bytes.Buffer
	if err := cmdInstallSidecarTo([]string{"--json"}, &out); err != nil {
		t.Fatalf("cmdInstallSidecarTo: %v", err)
	}

	var installResp map[string]any
	if err := json.Unmarshal(out.Bytes(), &installResp); err != nil {
		t.Fatalf("parse install json output: %v (raw=%q)", err, out.String())
	}
	if installResp["sidecar_path"] != manifestPath {
		t.Fatalf("unexpected sidecar_path: got %v, want %s", installResp["sidecar_path"], manifestPath)
	}

	// Verify manifest file on disk.
	raw, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read sidecar.json: %v", err)
	}
	var manifest sidecarManifest
	if err := json.Unmarshal(raw, &manifest); err != nil {
		t.Fatalf("unmarshal sidecar.json: %v", err)
	}
	if manifest.DisplayName != "Agent Wakeup" {
		t.Fatalf("unexpected display_name: %q", manifest.DisplayName)
	}
	if len(manifest.Args) != 1 || manifest.Args[0] != "daemon" {
		t.Fatalf("unexpected args: %v", manifest.Args)
	}
	if manifest.RestartPolicy != "always" {
		t.Fatalf("unexpected restart_policy: %q", manifest.RestartPolicy)
	}
	if !filepath.IsAbs(manifest.Command) {
		t.Fatalf("expected absolute executable path, got %q", manifest.Command)
	}
	if _, err := os.Stat(manifest.Command); err != nil {
		t.Fatalf("resolved command does not exist on disk: %v", err)
	}

	// Security invariant: config.json must NOT be created.
	if _, err := os.Stat(configPath); !os.IsNotExist(err) {
		t.Fatalf("security violation: install-sidecar must not create config.json")
	}

	// 2. Pre-populate config.json and re-install with custom --binary; config.json must remain untouched.
	originalConfig := []byte("{\n  \"sidecars\": {\n    \"other\": { \"enabled\": true }\n  }\n}\n")
	if err := os.WriteFile(configPath, originalConfig, 0o644); err != nil {
		t.Fatalf("seed config.json: %v", err)
	}
	customBin := filepath.Join(tmpHome, "custom-wake")
	if err := os.WriteFile(customBin, []byte("stub"), 0o755); err != nil {
		t.Fatalf("seed customBin: %v", err)
	}
	out.Reset()
	if err := cmdInstallSidecarTo([]string{"--binary", customBin}, &out); err != nil {
		t.Fatalf("re-install with --binary: %v", err)
	}
	afterConfig, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatalf("read config.json after re-install: %v", err)
	}
	if !bytes.Equal(originalConfig, afterConfig) {
		t.Fatalf("security violation: config.json was modified")
	}

	// 3. Uninstall and verify cleanup + idempotency + config.json untouched.
	out.Reset()
	if err := cmdUninstallSidecarTo([]string{"--json"}, &out); err != nil {
		t.Fatalf("cmdUninstallSidecarTo: %v", err)
	}
	if _, err := os.Stat(manifestPath); !os.IsNotExist(err) {
		t.Fatalf("sidecar.json still exists after uninstall")
	}
	if _, err := os.Stat(filepath.Dir(manifestPath)); !os.IsNotExist(err) {
		t.Fatalf("empty sidecar dir was not cleaned up")
	}
	afterUninstallConfig, err := os.ReadFile(configPath)
	if err != nil || !bytes.Equal(originalConfig, afterUninstallConfig) {
		t.Fatalf("security violation: uninstall-sidecar modified config.json")
	}

	// Second uninstall must be idempotent.
	out.Reset()
	if err := cmdUninstallSidecarTo(nil, &out); err != nil {
		t.Fatalf("idempotent uninstall failed: %v", err)
	}
	if !strings.Contains(out.String(), "not installed") {
		t.Fatalf("expected not installed notice on second uninstall, got %q", out.String())
	}
}

func TestVersionFormatting(t *testing.T) {
	orig := version
	defer func() { version = orig }()

	version = "dev"
	if got := formatVersion(); got != "wake dev" {
		t.Fatalf("got %q, want %q", got, "wake dev")
	}

	version = "v1.0.0"
	if got := formatVersion(); got != "wake v1.0.0" {
		t.Fatalf("got %q, want %q", got, "wake v1.0.0")
	}
}
