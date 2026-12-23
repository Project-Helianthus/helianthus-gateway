package ebusgateway

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

func TestMSP06EEBusRuntimeCouplingIsConfinedToApprovedSeams(t *testing.T) {
	const runtimeImport = "github.com/Project-Helianthus/helianthus-eebusreg"
	goMod, err := os.ReadFile("go.mod")
	if err != nil {
		t.Fatalf("read go.mod: %v", err)
	}
	if !strings.Contains(string(goMod), runtimeImport) {
		t.Fatalf("go.mod is missing required MSP-05A-R1 dependency %q", runtimeImport)
	}

	requiredRuntimeImports := map[string]bool{
		"internal/eebusadmin/server.go": false,
		"internal/eebusadmin/spine.go":  false,
		"internal/eebusadmin/types.go":  false,
		// MSP-06 adds one typed, read-only provider seam from the runtime into MCP.
		"mcp/eebus_v1.go": false,
		// Issue #747 adds one isolated command router over the canonical runtime.
		"internal/eebuscommand/router.go": false,
		"mcp/eebus_v1_dto.go":             false,
		"mcp/eebus_v1_commands.go":        false,
	}
	var unexpected []string
	err = filepath.WalkDir(".", func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.IsDir() {
			if path == ".git" || strings.HasPrefix(path, ".git"+string(filepath.Separator)) {
				return filepath.SkipDir
			}
			return nil
		}
		if filepath.Ext(path) != ".go" || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		content, readErr := os.ReadFile(path)
		if readErr != nil {
			return readErr
		}
		normalized := filepath.ToSlash(strings.TrimPrefix(path, "."+string(filepath.Separator)))
		if normalized == "cmd/gateway/drivers.go" {
			// Issue #1903 admits only the public constructor in host composition.
			for _, spec := range parseGoFile(t, path).Imports {
				importPath, err := strconv.Unquote(spec.Path.Value)
				if err != nil {
					return err
				}
				if moduleImportMatches(importPath, runtimeImport) && importPath != runtimeImport+"/driver" {
					unexpected = append(unexpected, normalized+": runtime import outside approved seams: "+importPath)
				}
			}
		} else if strings.Contains(string(content), runtimeImport) {
			if _, allowed := requiredRuntimeImports[normalized]; !allowed {
				unexpected = append(unexpected, normalized+": runtime import outside approved eeBUS seams")
			} else {
				requiredRuntimeImports[normalized] = true
			}
		}
		if strings.Contains(string(content), "EEBusConfig") {
			unexpected = append(unexpected, normalized+": the gateway keeps an eeBUS configuration beside the driver")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk production Go files: %v", err)
	}
	if len(unexpected) != 0 {
		t.Fatalf("MSP-06 eeBUS boundary violations: %v", unexpected)
	}
	for path, found := range requiredRuntimeImports {
		if !found {
			t.Errorf("%s does not import %q", path, runtimeImport)
		}
	}
}
