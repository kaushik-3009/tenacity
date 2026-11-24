package server

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
)

func notOwnerHandler(shard int) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { reply[any](w, nil, notOwner(shard)) })
}

func codeOf(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var ae api.Error
	if err := json.Unmarshal(rec.Body.Bytes(), &ae); err != nil {
		t.Fatalf("status %d body %q: %v", rec.Code, rec.Body.String(), err)
	}
	return ae.Code
}

// A request forwarded on a stale ownership view reaches a node that no
// longer owns the shard either. The client must get a retryable
// "unavailable", not the final not_owner (chaos E18: dropped signals).
func TestClusterHandlerStaleOwnerIsUnavailable(t *testing.T) {
	stale := httptest.NewServer(ClusterHandler(notOwnerHandler(3), func(int) string { return "" }))
	defer stale.Close()
	h := ClusterHandler(notOwnerHandler(3), func(int) string { return stale.URL })
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/workflows/x/signal", nil))
	if rec.Code != http.StatusServiceUnavailable || codeOf(t, rec) != api.CodeUnavailable {
		t.Fatalf("got %d %s, want 503 unavailable", rec.Code, rec.Body.String())
	}
}

func TestClusterHandlerForwardsToOwner(t *testing.T) {
	owner := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(ForwardedHeader) == "" {
			t.Error("forwarded request not marked")
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer owner.Close()
	h := ClusterHandler(notOwnerHandler(1), func(int) string { return owner.URL })
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/workflows/x/signal", nil))
	if rec.Code != http.StatusNoContent {
		t.Fatalf("got %d, want 204 from the owner", rec.Code)
	}
}

func TestClusterHandlerNoOwnerIsUnavailable(t *testing.T) {
	h := ClusterHandler(notOwnerHandler(2), func(int) string { return "" })
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/workflows/x", nil))
	if rec.Code != http.StatusServiceUnavailable || codeOf(t, rec) != api.CodeUnavailable {
		t.Fatalf("got %d %s", rec.Code, rec.Body.String())
	}
}
