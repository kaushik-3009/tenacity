package research

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/activity"
)

// Wikipedia is the real tool backend (no API key needed).
type Wikipedia struct {
	// Gap is the minimum time between request starts from this process
	// (default 300ms): Wikimedia answers bursts with HTTP 429.
	Gap      time.Duration
	BaseURL  string // default https://en.wikipedia.org/w/api.php
	MaxChars int    // page text returned by Read, default 3000
	Client   *http.Client
}

// Wikimedia asks API clients to identify themselves; this names the
// software only.
const userAgent = "tenacity-research-agent/0.5 (durable execution demo)"

var (
	wikiMu   sync.Mutex
	wikiLast time.Time
)

var tagRE = regexp.MustCompile(`<[^>]+>`)

func (w Wikipedia) get(ctx context.Context, params url.Values, out any) error {
	base := w.BaseURL
	if base == "" {
		base = "https://en.wikipedia.org/w/api.php"
	}
	params.Set("format", "json")
	params.Set("formatversion", "2")
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"?"+params.Encode(), nil)
	if err != nil {
		return activity.NewNonRetryableError(err.Error(), err)
	}
	req.Header.Set("User-Agent", userAgent)
	gap := w.Gap
	if gap <= 0 {
		gap = 300 * time.Millisecond
	}
	wikiMu.Lock()
	if wait := time.Until(wikiLast.Add(gap)); wait > 0 {
		select {
		case <-ctx.Done():
			wikiMu.Unlock()
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	wikiLast = time.Now()
	wikiMu.Unlock()
	c := w.Client
	if c == nil {
		c = &http.Client{Timeout: 20 * time.Second}
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("wikipedia: HTTP %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

// Search returns up to 5 titles with snippets.
func (w Wikipedia) Search(ctx context.Context, query string) (string, error) {
	var r struct {
		Query struct {
			Search []struct{ Title, Snippet string } `json:"search"`
		} `json:"query"`
	}
	err := w.get(ctx, url.Values{"action": {"query"}, "list": {"search"}, "srsearch": {query}, "srlimit": {"5"}}, &r)
	if err != nil {
		return "", err
	}
	if len(r.Query.Search) == 0 {
		return "no results for " + query, nil
	}
	var b strings.Builder
	for _, s := range r.Query.Search {
		fmt.Fprintf(&b, "- %s: %s\n", s.Title, html.UnescapeString(tagRE.ReplaceAllString(s.Snippet, "")))
	}
	return b.String(), nil
}

// Read returns the start of a page as plain text.
func (w Wikipedia) Read(ctx context.Context, title string) (string, error) {
	max := w.MaxChars
	if max <= 0 {
		max = 3000
	}
	var r struct {
		Query struct {
			Pages []struct {
				Title   string `json:"title"`
				Extract string `json:"extract"`
				Missing bool   `json:"missing"`
			} `json:"pages"`
		} `json:"query"`
	}
	err := w.get(ctx, url.Values{"action": {"query"}, "prop": {"extracts"}, "explaintext": {"1"},
		"redirects": {"1"}, "titles": {title}}, &r)
	if err != nil {
		return "", err
	}
	if len(r.Query.Pages) == 0 || r.Query.Pages[0].Missing {
		return "no page titled " + title, nil
	}
	p := r.Query.Pages[0]
	text := p.Extract
	if len(text) > max {
		text = text[:max] + " [truncated]"
	}
	return fmt.Sprintf("%s\n\n%s", p.Title, text), nil
}
