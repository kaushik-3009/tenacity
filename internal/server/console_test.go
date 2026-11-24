package server

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestConsoleServedWithoutKey(t *testing.T) {
	_, line, _ := NewKey("c", RoleClient)
	keys, err := ParseKeys(strings.NewReader(line))
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(RequireKeys(newFixture(t).svc.Handler(), keys))
	defer ts.Close()
	noRedirect := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

	for _, p := range []string{"/", "/ui"} {
		resp, err := noRedirect.Get(ts.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusFound || resp.Header.Get("Location") != "/ui/" {
			t.Errorf("GET %s = %d to %q, want 302 to /ui/", p, resp.StatusCode, resp.Header.Get("Location"))
		}
	}
	for path, want := range map[string]string{
		"/ui/":           "<title>Tenacity console</title>",
		"/ui/app.js":     "function summarize(",
		"/ui/style.css":  ".tl-bar",
		"/ui/index.html": "", // FileServer redirects index.html to ./
	} {
		resp, err := noRedirect.Get(ts.URL + path)
		if err != nil {
			t.Fatal(err)
		}
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if want == "" {
			if resp.StatusCode >= 400 {
				t.Errorf("GET %s = %d", path, resp.StatusCode)
			}
			continue
		}
		if resp.StatusCode != http.StatusOK || !strings.Contains(string(body), want) {
			t.Errorf("GET %s = %d, body missing %q", path, resp.StatusCode, want)
		}
		if csp := resp.Header.Get("Content-Security-Policy"); !strings.Contains(csp, "script-src 'self'") ||
			!strings.Contains(csp, "frame-ancestors 'none'") {
			t.Errorf("GET %s: CSP %q", path, csp)
		}
		if resp.Header.Get("X-Frame-Options") != "DENY" {
			t.Errorf("GET %s: no X-Frame-Options", path)
		}
	}
	// The console's files are open; the API behind them is not.
	resp, err := http.Get(ts.URL + "/v1/workflows")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("GET /v1/workflows without key = %d, want 401", resp.StatusCode)
	}
	// Writes to console paths are not exempt.
	resp, err = http.Post(ts.URL+"/ui/", "text/plain", strings.NewReader("x"))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("POST /ui/ without key = %d, want 401", resp.StatusCode)
	}
}

// TestConsoleNoHTMLSinks guards the rule that the console renders server data
// as text only.
func TestConsoleNoHTMLSinks(t *testing.T) {
	js, err := consoleFS.ReadFile("console/app.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, sink := range []string{"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function"} {
		if strings.Contains(string(js), sink) {
			t.Errorf("app.js uses %s", sink)
		}
	}
}
