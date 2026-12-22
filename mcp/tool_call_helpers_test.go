package mcp

import (
	"net/http"
	"testing"
)

func msp06Call(t *testing.T, handler http.Handler, tool string, arguments map[string]any) msp06CallResult {
	t.Helper()
	return msp06CallWithHeaders(t, handler, tool, arguments, nil)
}

func msp06Map(t *testing.T, value any, path string) map[string]any {
	t.Helper()
	result, ok := value.(map[string]any)
	if !ok {
		t.Fatalf("%s type = %T, want object", path, value)
	}
	return result
}

func msp06Slice(t *testing.T, value any, path string) []any {
	t.Helper()
	result, ok := value.([]any)
	if !ok {
		t.Fatalf("%s type = %T, want array", path, value)
	}
	return result
}
