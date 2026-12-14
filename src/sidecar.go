package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

const sidecarID = "agent-wakeup"

type sidecarManifest struct {
	DisplayName   string   `json:"display_name"`
	Description   string   `json:"description"`
	Command       string   `json:"command"`
	Args          []string `json:"args"`
	RestartPolicy string   `json:"restart_policy"`
}

func resolveSidecarManifestPath(configDir string) (string, error) {
	base := strings.TrimSpace(configDir)
	if base == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", fmt.Errorf("resolve user home dir: %w", err)
		}
		base = filepath.Join(home, ".gemini", "config") // skill-lint:allow:no-hardcoded-engine-dir
	}
	absBase, err := filepath.Abs(base)
	if err != nil {
		return "", fmt.Errorf("resolve config dir: %w", err)
	}
	return filepath.Join(absBase, "sidecars", sidecarID, "sidecar.json"), nil
}

func resolveExecutablePath(override string) (string, error) {
	if p := strings.TrimSpace(override); p != "" {
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", fmt.Errorf("resolve --binary path: %w", err)
		}
		return abs, nil
	}
	exe, err := os.Executable()
	if err != nil {
		return "", fmt.Errorf("resolve current executable: %w", err)
	}
	if resolved, err := filepath.EvalSymlinks(exe); err == nil {
		exe = resolved
	}
	return filepath.Abs(exe)
}

func writeJSONFileAtomic(target string, v any) error {
	data, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	tmp := fmt.Sprintf("%s.%d.%s.tmp", target, os.Getpid(), randomHex(4))
	if err := os.WriteFile(tmp, data, 0o644); err != nil {
		return fmt.Errorf("write temp file: %w", err)
	}
	var renameErr error
	for i := 0; i < 8; i++ {
		renameErr = os.Rename(tmp, target)
		if renameErr == nil {
			return nil
		}
		time.Sleep(25 * time.Millisecond)
	}
	_ = os.Remove(tmp)
	return fmt.Errorf("atomic rename to %s: %w", target, renameErr)
}

func cmdInstallSidecar(args []string) error {
	return cmdInstallSidecarTo(args, os.Stdout)
}

// cmdInstallSidecarTo writes ~/.gemini/config/sidecars/agent-wakeup/sidecar.json using the // skill-lint:allow:no-hardcoded-engine-dir
// current executable path. By design it never creates or modifies config.json; users enable
// the sidecar explicitly in Antigravity Automations Dashboard.
func cmdInstallSidecarTo(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("install-sidecar", flag.ContinueOnError)
	fs.SetOutput(out)
	configDir := fs.String("config-dir", "", "Override Antigravity config directory (default: ~/.gemini/config)") // skill-lint:allow:no-hardcoded-engine-dir
	binaryPath := fs.String("binary", "", "Override wake binary path written to sidecar.json (default: current executable)")
	jsonOut := fs.Bool("json", false, "Output installation result as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	manifestPath, err := resolveSidecarManifestPath(*configDir)
	if err != nil {
		return err
	}
	exePath, err := resolveExecutablePath(*binaryPath)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
		return fmt.Errorf("create sidecar directory: %w", err)
	}

	manifest := sidecarManifest{
		DisplayName:   "Agent Wakeup",
		Description:   "Lets agents register persistent file, IPC/pipe, and loopback webhook event triggers that wake a target Antigravity session or open a new conversation via agentapi.",
		Command:       exePath,
		Args:          []string{"daemon"},
		RestartPolicy: "always",
	}
	if err := writeJSONFileAtomic(manifestPath, manifest); err != nil {
		return err
	}

	if *jsonOut {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{
			"sidecar_id":       sidecarID,
			"sidecar_path":     manifestPath,
			"command":          exePath,
			"config_untouched": true,
		})
	}

	fmt.Fprintf(out, "Installed Agent Wakeup sidecar manifest:\n")
	fmt.Fprintf(out, "  Manifest: %s\n", manifestPath)
	fmt.Fprintf(out, "  Command:  %s daemon\n", exePath)
	fmt.Fprintf(out, "  Next:     Open Antigravity Automations Dashboard and enable 'Agent Wakeup' once (config.json was not modified).\n")
	return nil
}

func cmdUninstallSidecar(args []string) error {
	return cmdUninstallSidecarTo(args, os.Stdout)
}

// cmdUninstallSidecarTo removes the agent-wakeup sidecar.json manifest and its directory if empty,
// leaving config.json and rules.json untouched.
func cmdUninstallSidecarTo(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("uninstall-sidecar", flag.ContinueOnError)
	fs.SetOutput(out)
	configDir := fs.String("config-dir", "", "Override Antigravity config directory (default: ~/.gemini/config)") // skill-lint:allow:no-hardcoded-engine-dir
	jsonOut := fs.Bool("json", false, "Output uninstallation result as JSON")
	if err := fs.Parse(reorderFlags(fs, args)); err != nil {
		return err
	}

	manifestPath, err := resolveSidecarManifestPath(*configDir)
	if err != nil {
		return err
	}

	removed := false
	if err := os.Remove(manifestPath); err == nil {
		removed = true
		_ = os.Remove(filepath.Dir(manifestPath))
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("remove %s: %w", manifestPath, err)
	}

	if *jsonOut {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(map[string]any{
			"sidecar_id":       sidecarID,
			"sidecar_path":     manifestPath,
			"removed":          removed,
			"config_untouched": true,
		})
	}

	if removed {
		fmt.Fprintf(out, "Removed Agent Wakeup sidecar manifest: %s\n", manifestPath)
	} else {
		fmt.Fprintf(out, "Agent Wakeup sidecar manifest is not installed (%s)\n", manifestPath)
	}
	return nil
}
