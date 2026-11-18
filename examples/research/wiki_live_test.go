package research

import (
	"context"
	"os"
	"strings"
	"testing"
)

// Live check of the Wikipedia tools (network). Run with TENACITY_LIVE=1.
func TestWikipediaLive(t *testing.T) {
	if os.Getenv("TENACITY_LIVE") != "1" {
		t.Skip("set TENACITY_LIVE=1 to call Wikipedia")
	}
	w := Wikipedia{}
	res, err := w.Search(context.Background(), "lithium-ion battery degradation")
	if err != nil || !strings.HasPrefix(res, "- ") {
		t.Fatalf("search: %v %q", err, res)
	}
	t.Logf("search:\n%s", res)
	page, err := w.Read(context.Background(), "Lithium-ion battery")
	if err != nil || !strings.HasPrefix(page, "Lithium-ion battery\n") || len(page) < 1000 {
		t.Fatalf("read: %v %q", err, page)
	}
	t.Logf("read %d chars", len(page))
}
