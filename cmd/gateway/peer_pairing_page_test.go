package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/Project-Helianthus/helianthus-semreg/semreg/host"
	"github.com/Project-Helianthus/helianthus-semreg/semreg/runtime/tree"
)

// The Portal's pairing page finds its methods on the node of the registered
// peer that declares open_pairing_window. Every operation of the page must be
// declared there, and exactly one other method without an underscore, which the
// page takes as the topology read. The page's window calls must be accepted
// with the arguments it sends.
func TestPeerServesThePortalPairingPage(t *testing.T) {
	source, err := os.ReadFile("../../portal/web/src/app.js")
	if err != nil {
		t.Fatal(err)
	}
	block := regexp.MustCompile(`(?s)const PAIRING_OPERATIONS = new Set\(\[(.*?)\]\)`).FindSubmatch(source)
	if block == nil {
		t.Fatal("the page lists no pairing operations")
	}
	var operations []string
	for _, match := range regexp.MustCompile(`"([a-z_]+)"`).FindAllSubmatch(block[1], -1) {
		operations = append(operations, string(match[1]))
	}

	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	opened, _ := openPeerTestRegistered(t, ctx, peerDir(t))
	cut, err := opened.site.Cut(ctx)
	if err != nil {
		t.Fatal(err)
	}
	declared := map[string][]string{}
	instance := peerRef.Instance
	_, err = cut.Walk(ctx, host.WalkFilter{PageSize: 100, Filter: tree.Filter{Instance: &instance}}, func(entry host.WalkEntry) error {
		if entry.Descriptor.Kind == tree.EntryMethod && !entry.Descriptor.Withdrawn {
			node, _, _ := strings.Cut(string(entry.Descriptor.Ref), "/methods/")
			declared[node] = append(declared[node], entry.Descriptor.Local)
		}
		return nil
	})
	_ = cut.Close()
	if err != nil {
		t.Fatal(err)
	}
	var anchors [][]string
	for _, locals := range declared {
		if slices.Contains(locals, "open_pairing_window") {
			anchors = append(anchors, locals)
		}
	}
	if len(anchors) != 1 {
		t.Fatalf("%d nodes open a pairing window; want one", len(anchors))
	}
	var own []string
	for _, local := range anchors[0] {
		if !slices.Contains(operations, local) && !strings.Contains(local, "_") {
			own = append(own, local)
		}
	}
	if len(own) != 1 {
		t.Errorf("methods the page could take as the topology read = %v; want one", own)
	}
	for _, operation := range operations {
		if !slices.Contains(anchors[0], operation) {
			t.Errorf("the driver does not declare %s", operation)
		}
	}

	envelope := func() (revision uint64, window string) {
		t.Helper()
		var status struct {
			Revision uint64 `json:"state_revision"`
			Data     struct {
				Window string `json:"pairing_window"`
			} `json:"data"`
		}
		if err := json.Unmarshal(invokePeerTestMethod(t, ctx, opened.site, "status", `{}`), &status); err != nil {
			t.Fatal(err)
		}
		return status.Revision, status.Data.Window
	}
	attempt := 0
	for _, call := range []struct{ operation, args, window string }{
		{"open_pairing_window", `"duration_ns":300000000000,`, "open"},
		{"close_pairing_window", ``, "closed"},
	} {
		// Discovery on the host's network may move the state between the read and
		// the call. The driver then refuses the call, and the page's user reads the
		// state again and repeats it as a new action.
		for {
			revision, _ := envelope()
			if revision == 0 {
				t.Fatal("the driver reports no state revision, so the page could send no action")
			}
			attempt++
			_, failure := callPeerTestMethod(t, ctx, opened.site, call.operation, fmt.Sprintf(
				`{%s"expected_state_revision":%d,"idempotency_key":"81700000-0000-4000-8000-%012d"}`, call.args, revision, attempt))
			if failure == "" {
				break
			}
			if now, _ := envelope(); failure != "state_conflict" || now == revision {
				t.Fatalf("%s at revision %d, now %d: %s", call.operation, revision, now, failure)
			}
		}
		if _, window := envelope(); window != call.window {
			t.Fatalf("pairing window after %s = %q; want %q", call.operation, window, call.window)
		}
	}
}
