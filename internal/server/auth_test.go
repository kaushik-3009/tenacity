package server

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/client"
)

func TestParseKeys(t *testing.T) {
	_, l1, _ := NewKey("ci", RoleClient)
	_, l2, _ := NewKey("w", RoleWorker)
	keys, err := ParseKeys(strings.NewReader("# comment\n\n" + l1 + "  # trailing\n" + l2 + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	if len(keys) != 2 {
		t.Fatalf("got %d keys", len(keys))
	}
	rawKey, _, _ := NewKey("x", RoleAdmin)
	for name, in := range map[string]string{
		"empty":       "# nothing\n",
		"two fields":  "a client\n",
		"bad role":    "a root sha256:" + strings.Repeat("0", 64) + "\n",
		"short hash":  "a client sha256:abcd\n",
		"raw key":     "a client " + rawKey + "\n",
		"dup name":    l1 + "\n" + strings.Replace(l2, "w worker", "ci worker", 1) + "\n",
		"dup hash":    l1 + "\n" + strings.Replace(l1, "ci client", "ci2 client", 1) + "\n",
		"name with #": "a#b client sha256:" + strings.Repeat("0", 64) + "\n",
	} {
		_, err := ParseKeys(strings.NewReader(in))
		if err == nil {
			t.Errorf("%s: parsed, want error", name)
			continue
		}
		if strings.Contains(err.Error(), rawKey) {
			t.Errorf("%s: error echoes the raw key", name)
		}
	}
}

func TestAllowed(t *testing.T) {
	cases := []struct {
		role         Role
		method, path string
		want         bool
	}{
		{RoleClient, "POST", "/v1/workflows", true},
		{RoleClient, "GET", "/v1/workflows/x/history", true},
		{RoleClient, "POST", "/v1/workflows/x/signal", true},
		{RoleClient, "POST", "/v1/tasks/workflow/poll", false},
		{RoleClient, "GET", "/v1/admin/store", false},
		{RoleWorker, "POST", "/v1/tasks/activity/complete", true},
		{RoleWorker, "GET", "/v1/workflows/x", true},
		{RoleWorker, "POST", "/v1/workflows", false},
		{RoleWorker, "POST", "/v1/workflows/x/signal", false},
		{RoleWorker, "GET", "/v1/admin/leases", false},
		{RoleAdmin, "GET", "/v1/admin/store", true},
		{RoleAdmin, "POST", "/v1/tasks/workflow/poll", true},
		{RoleClient, "GET", "/v1/workflowsX", false},
		{RoleClient, "GET", "/other", false},
		{RoleClient, "POST", "/v1/workflows/x/cancel", true},
		{RoleClient, "POST", "/v1/workflows/x/terminate", true},
		{RoleWorker, "POST", "/v1/workflows/x/cancel", false},
		{RoleWorker, "POST", "/v1/workflows/x/terminate", false},
		{RoleClient, "GET", "/metrics", true},
		{RoleWorker, "GET", "/metrics", true},
		{RoleClient, "GET", "/metricsX", false},
	}
	for _, c := range cases {
		if got := allowed(c.role, c.method, c.path); got != c.want {
			t.Errorf("allowed(%s, %s %s) = %v, want %v", c.role, c.method, c.path, got, c.want)
		}
	}
}

// TestAuthEndToEnd runs the real handler behind RequireKeys on HTTPS and
// talks to it with the SDK client: keys are required, roles enforced, and
// the client trusts the server through a CA file.
func TestAuthEndToEnd(t *testing.T) {
	svc := newFixture(t).svc
	ck, cl, _ := NewKey("cli", RoleClient)
	wk, wl, _ := NewKey("wrk", RoleWorker)
	keys, err := ParseKeys(strings.NewReader(cl + "\n" + wl + "\n"))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewTLSServer(RequireKeys(svc.Handler(), keys))
	defer ts.Close()
	ca := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: ts.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	// Health is open.
	resp, err := ts.Client().Get(ts.URL + "/healthz")
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("healthz: %v %v", resp, err)
	}
	resp.Body.Close()

	none := client.NewWithOptions(ts.URL, client.Options{CAFile: ca})
	if _, err := none.List(ctx, "", 1); !api.IsCode(err, api.CodeUnauthenticated) {
		t.Fatalf("no key: %v", err)
	}
	bad := client.NewWithOptions(ts.URL, client.Options{CAFile: ca, APIKey: "tnc_wrong"})
	if _, err := bad.List(ctx, "", 1); !api.IsCode(err, api.CodeUnauthenticated) {
		t.Fatalf("bad key: %v", err)
	}
	noCA := client.NewWithOptions(ts.URL, client.Options{APIKey: ck})
	if _, err := noCA.List(ctx, "", 1); err == nil {
		t.Fatal("untrusted certificate accepted")
	}

	cli := client.NewWithOptions(ts.URL, client.Options{CAFile: ca, APIKey: ck})
	if _, err := cli.StartWorkflow(ctx, "wf-auth", "T", "q", nil); err != nil {
		t.Fatalf("client start: %v", err)
	}
	if _, err := cli.PollWorkflowTask(ctx, api.PollRequest{TaskQueue: "q", WorkerID: "x"}); !api.IsCode(err, api.CodePermissionDenied) {
		t.Fatalf("client poll: %v", err)
	}
	if _, err := cli.StoreStats(ctx); !api.IsCode(err, api.CodePermissionDenied) {
		t.Fatalf("client admin: %v", err)
	}

	wrk := client.NewWithOptions(ts.URL, client.Options{CAFile: ca, APIKey: wk})
	if _, err := wrk.StartWorkflow(ctx, "wf-auth-2", "T", "q", nil); !api.IsCode(err, api.CodePermissionDenied) {
		t.Fatalf("worker start: %v", err)
	}
	task, err := wrk.PollWorkflowTask(ctx, api.PollRequest{TaskQueue: "q", WorkerID: "x"})
	if err != nil || task == nil {
		t.Fatalf("worker poll: %v %v", task, err)
	}
	if _, err := wrk.Describe(ctx, "wf-auth"); err != nil {
		t.Fatalf("worker describe: %v", err)
	}

	missing := client.NewWithOptions(ts.URL, client.Options{CAFile: filepath.Join(t.TempDir(), "nope.pem"), APIKey: ck})
	if _, err := missing.List(ctx, "", 1); err == nil || !strings.Contains(err.Error(), "CA file") {
		t.Fatalf("missing CA file: %v", err)
	}
}
