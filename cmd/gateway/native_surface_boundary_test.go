package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// boundaryFiles returns the files below the roots with one of the extensions,
// without tests, test data and installed packages.
func boundaryFiles(t *testing.T, extensions []string, roots ...string) []string {
	t.Helper()
	var files []string
	for _, root := range roots {
		if err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			if entry.IsDir() {
				if slices.Contains([]string{"node_modules", "test", "testdata"}, entry.Name()) {
					return filepath.SkipDir
				}
				return nil
			}
			if slices.Contains(extensions, filepath.Ext(path)) && !strings.HasSuffix(path, "_test.go") {
				files = append(files, path)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if len(files) == 0 {
		t.Fatalf("no files below %v", roots)
	}
	return files
}

// The identity, pairing and topology fields of a peer stay in its driver's
// namespace. The gateway's own GraphQL, UI and Portal types name none of them.
// The Portal page renders what the driver returns, so its script is not in the
// list; the Portal's node tests cover that it keeps nothing.
func TestGatewayTypesNameNoNativePeerField(t *testing.T) {
	fields := []string{
		"candidate_ref", "remote_ski", "entity_address", "feature_address", "context_address",
		"document_subrevision", "secondary_digest",
	}
	files := boundaryFiles(t, []string{".go", ".js", ".json", ".html"}, "../../graphql", "../../ui")
	files = append(files, boundaryFiles(t, []string{".go"}, "../../portal")...)
	for _, path := range files {
		content, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		for _, field := range fields {
			if strings.Contains(string(content), field) {
				t.Errorf("%s names the native field %q", path, field)
			}
		}
	}
}

// The Portal handler serves no key material and no path of a driver's store.
func TestPortalHandlerNamesNoDriverStore(t *testing.T) {
	content, err := os.ReadFile("../../portal/handler.go")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"operator-mcp.sock", "StateRoot", "trust-store", "private_key", "private-key", "PEM"} {
		if strings.Contains(string(content), name) {
			t.Errorf("portal/handler.go names %q", name)
		}
	}
}

// The upstream protocol stacks stay behind the drivers, and the gateway exports
// no snapshot type of its own beside the one the driver serves.
func TestGatewayExposesNoUpstreamStackOrRawSnapshotType(t *testing.T) {
	for _, path := range boundaryFiles(t, []string{".go"}, "../../cmd", "../../graphql", "../../internal", "../../mcp", "../../portal", "../../ui") {
		file, err := parser.ParseFile(token.NewFileSet(), path, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, spec := range file.Imports {
			if imported, err := strconv.Unquote(spec.Path.Value); err != nil || strings.HasPrefix(imported, "github.com/enbility/") {
				t.Errorf("%s imports the upstream package %s", path, spec.Path.Value)
			}
		}
		for _, declaration := range file.Decls {
			general, ok := declaration.(*ast.GenDecl)
			if !ok || general.Tok != token.TYPE {
				continue
			}
			for _, item := range general.Specs {
				name := item.(*ast.TypeSpec).Name
				for _, forbidden := range []string{"RawSnapshot", "RedactedSnapshot", "TierSelector"} {
					if name.IsExported() && strings.Contains(name.Name, forbidden) {
						t.Errorf("%s exports the type %s", path, name.Name)
					}
				}
			}
		}
	}
}
