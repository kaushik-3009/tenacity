package server

import (
	"embed"
	"io/fs"
	"net/http"
	"strings"
)

// The web console (ADR-0026): static files that call the same /v1 API as
// the CLI, with the viewer's API key. Nothing secret is embedded, so the
// files are served without a key.
//
//go:embed console
var consoleFS embed.FS

// consoleCSP keeps the console to its own files: no inline script, no third
// parties, never framed.
const consoleCSP = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; " +
	"connect-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'"

func consoleHandler() http.Handler {
	sub, err := fs.Sub(consoleFS, "console")
	if err != nil {
		panic(err)
	}
	files := http.StripPrefix("/ui/", http.FileServer(http.FS(sub)))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := w.Header()
		h.Set("Content-Security-Policy", consoleCSP)
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-cache")
		files.ServeHTTP(w, r)
	})
}

// isConsolePath reports whether path is the console or the redirect to it,
// which need no API key.
func isConsolePath(method, path string) bool {
	return (method == http.MethodGet || method == http.MethodHead) &&
		(path == "/" || path == "/ui" || strings.HasPrefix(path, "/ui/"))
}
