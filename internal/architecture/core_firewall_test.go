package architecture

import (
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
)

func TestCoreFirewallImportGraph(t *testing.T) {
	t.Parallel()
	root := repositoryRoot(t)
	command := exec.Command("go", "list", "-deps", "./cmd/badtower")
	command.Dir = root
	output, err := command.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for _, forbidden := range []string{
		"/plugins/", "/pkg/extension/", "/internal/pluginpackage", "cordinary-mailbox",
	} {
		if strings.Contains(string(output), forbidden) {
			t.Fatalf("native Station dependency graph contains %q", forbidden)
		}
	}
}

func TestPackageBoundaryBuildsSeparateProcesses(t *testing.T) {
	t.Parallel()
	root := repositoryRoot(t)
	for _, target := range []string{"./cmd/badtower", "./plugins/cordinary-mailbox/cmd/badtower-cordinary-mailbox"} {
		command := exec.Command("go", "list", "-f", "{{.Name}}", target)
		command.Dir = root
		output, err := command.Output()
		if err != nil {
			t.Fatalf("go list %s: %v", target, err)
		}
		if strings.TrimSpace(string(output)) != "main" {
			t.Fatalf("%s is not a separate process package", target)
		}
	}
}

func TestNativeExcellenceSourceBoundary(t *testing.T) {
	t.Parallel()
	root := repositoryRoot(t)
	for _, relative := range []string{
		"internal/mailbox/store.go", "internal/mailbox/http.go",
		"contracts/extension/v1/plugin-descriptor.schema.json", "tools/extension-harness/harness.go",
	} {
		if info, err := os.Stat(filepath.Join(root, relative)); err != nil || info.IsDir() {
			t.Fatalf("required source boundary missing: %s", relative)
		}
	}
	for _, relative := range []string{
		"internal/httpapi", "internal/profile", "internal/station", "internal/plugin", "internal/plugins",
		// The retired gRPC queue-lease contract path: one canonical native
		// contract (internal/mailbox) is the only Station surface.
		"api", "gen", "internal/stationcore", "internal/nativeapi",
		"internal/stationcluster", "internal/clusterapi", "internal/acceptance",
		"plugins/licoarc-candidate", "web/station-overview",
	} {
		if _, err := os.Stat(filepath.Join(root, relative)); !os.IsNotExist(err) {
			t.Fatalf("retired or in-process boundary exists: %s", relative)
		}
	}
}

func TestRuntimeDependencyAbsence(t *testing.T) {
	t.Parallel()
	root := repositoryRoot(t)
	forbidden := []string{"Cordinary/", "cordinary.bundle", "conformance/v1/transport"}
	adapterRoot := filepath.Join(root, "plugins", "cordinary-mailbox")
	matches := []string{}
	err := filepath.WalkDir(adapterRoot, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if entry.Name() == "testdata" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(entry.Name(), "_test.go") {
			return nil
		}
		raw, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		relative, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		for lineNumber, line := range strings.Split(string(raw), "\n") {
			for _, token := range forbidden {
				if strings.Contains(line, token) {
					matches = append(matches, filepath.ToSlash(relative)+":"+strconv.Itoa(lineNumber+1)+": "+token)
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("runtime-dependency scan failed: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("production adapter contains runtime protocol source dependency:\n%s", strings.Join(matches, "\n"))
	}
}

func TestStatusDimensions(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile(filepath.Join(repositoryRoot(t), "docs", "STATUS.md"))
	if err != nil {
		t.Fatal(err)
	}
	status := string(raw)
	for _, heading := range []string{"## Intent", "## Implementation", "## Verification", "## Release", "## Support", "## Operation"} {
		if !strings.Contains(status, heading) {
			t.Fatalf("status dimension missing: %s", heading)
		}
	}
}

func repositoryRoot(t *testing.T) string {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("runtime caller unavailable")
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", ".."))
}
