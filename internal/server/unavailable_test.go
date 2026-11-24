package server

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/kaushik-3009/tenacity/api"

	"github.com/jackc/pgx/v5/pgconn"
)

// A lost database connection reaches clients as "unavailable" (503), which
// they retry, not as "internal" (ADR-0024).
func TestStoreUnavailableIsRetryable(t *testing.T) {
	err := fmt.Errorf("start: %w", pgconn.ErrConnClosed)
	rec := httptest.NewRecorder()
	reply[any](rec, nil, err)
	if got := codeOf(t, rec); got != api.CodeUnavailable {
		t.Fatalf("code %q, want %q", got, api.CodeUnavailable)
	}
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, want 503", rec.Code)
	}
	if got := mapErr(err); !api.IsCode(got, api.CodeUnavailable) {
		t.Fatalf("mapErr: %v", got)
	}
}
