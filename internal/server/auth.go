package server

import (
	"bufio"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"

	"github.com/kaushik-3009/tenacity/api"
)

// Role is what an API key may do (ADR-0025).
type Role string

const (
	// RoleClient starts, signals and reads workflows.
	RoleClient Role = "client"
	// RoleWorker polls and completes tasks and reads workflows.
	RoleWorker Role = "worker"
	// RoleAdmin may call everything, including /v1/admin.
	RoleAdmin Role = "admin"
)

// KeyPrefix starts every generated API key, so a leaked key is easy to
// recognize in logs and secret scanners.
const KeyPrefix = "tnc_"

// Key is one entry of the keys file. Only the SHA-256 of the key is kept.
type Key struct {
	Name string
	Role Role
	Hash [sha256.Size]byte
}

// Keys maps key hashes to their entry.
type Keys map[[sha256.Size]byte]Key

// NewKey returns a random API key and its keys-file line.
func NewKey(name string, role Role) (key, line string, err error) {
	if err := checkKeyFields(name, role); err != nil {
		return "", "", err
	}
	var b [32]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", "", err
	}
	key = KeyPrefix + hex.EncodeToString(b[:])
	h := sha256.Sum256([]byte(key))
	return key, fmt.Sprintf("%s %s sha256:%s", name, role, hex.EncodeToString(h[:])), nil
}

func checkKeyFields(name string, role Role) error {
	if name == "" || strings.ContainsAny(name, " \t\r\n#") {
		return fmt.Errorf("key name %q: must be non-empty without spaces or #", name)
	}
	switch role {
	case RoleClient, RoleWorker, RoleAdmin:
		return nil
	}
	return fmt.Errorf("role %q: want client, worker or admin", role)
}

// LoadKeys reads a keys file: one "NAME ROLE sha256:HEX" per line, # comments.
func LoadKeys(path string) (Keys, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return ParseKeys(f)
}

// ParseKeys parses the keys-file format (see LoadKeys).
func ParseKeys(r io.Reader) (Keys, error) {
	keys := Keys{}
	names := map[string]bool{}
	sc := bufio.NewScanner(r)
	for n := 1; sc.Scan(); n++ {
		line := sc.Text()
		if i := strings.IndexByte(line, '#'); i >= 0 {
			line = line[:i]
		}
		f := strings.Fields(line)
		if len(f) == 0 {
			continue
		}
		if len(f) != 3 {
			return nil, fmt.Errorf("keys file line %d: want NAME ROLE sha256:HEX", n)
		}
		k := Key{Name: f[0], Role: Role(f[1])}
		if err := checkKeyFields(k.Name, k.Role); err != nil {
			return nil, fmt.Errorf("keys file line %d: %w", n, err)
		}
		hx, ok := strings.CutPrefix(f[2], "sha256:")
		b, err := hex.DecodeString(hx)
		if !ok || err != nil || len(b) != sha256.Size {
			// Never echo the field: it may be a raw key pasted by mistake.
			return nil, fmt.Errorf("keys file line %d: third field must be sha256:<64 hex digits> (the hash, not the key)", n)
		}
		copy(k.Hash[:], b)
		if names[k.Name] {
			return nil, fmt.Errorf("keys file line %d: duplicate name %q", n, k.Name)
		}
		if _, dup := keys[k.Hash]; dup {
			return nil, fmt.Errorf("keys file line %d: duplicate key hash", n)
		}
		names[k.Name] = true
		keys[k.Hash] = k
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("keys file has no keys")
	}
	return keys, nil
}

// allowed reports whether role may call method+path.
func allowed(role Role, method, path string) bool {
	switch {
	case role == RoleAdmin:
		return true
	case path == "/metrics":
		return true // counts only, no workflow data: any valid key may scrape
	case strings.HasPrefix(path, "/v1/admin/"):
		return false
	case strings.HasPrefix(path, "/v1/tasks/"):
		return role == RoleWorker
	case path == "/v1/workflows" || strings.HasPrefix(path, "/v1/workflows/"):
		if method == http.MethodGet {
			return true // both roles read runs
		}
		return role == RoleClient // start, signal, cancel, terminate
	case path == "/v1/schedules" || strings.HasPrefix(path, "/v1/schedules/"):
		if method == http.MethodGet {
			return true
		}
		return role == RoleClient // create, pause, trigger, delete (ADR-0030)
	}
	return false
}

// RequireKeys wraps h so every request needs "Authorization: Bearer KEY" with a
// key from keys whose role allows the call. /healthz and the console's static
// files stay open; the console sends the viewer's key on its API calls.
func RequireKeys(h http.Handler, keys Keys) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" || isConsolePath(r.Method, r.URL.Path) {
			h.ServeHTTP(w, r)
			return
		}
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			deny(w, http.StatusUnauthorized, api.CodeUnauthenticated, "missing API key (Authorization: Bearer ...)")
			return
		}
		// Looking up the hash leaks nothing useful through timing: an attacker
		// would need a preimage of a stored hash.
		k, ok := keys[sha256.Sum256([]byte(strings.TrimSpace(tok)))]
		if !ok {
			deny(w, http.StatusUnauthorized, api.CodeUnauthenticated, "unknown API key")
			return
		}
		if !allowed(k.Role, r.Method, r.URL.Path) {
			deny(w, http.StatusForbidden, api.CodePermissionDenied,
				fmt.Sprintf("key %q (role %s) may not call %s %s", k.Name, k.Role, r.Method, r.URL.Path))
			return
		}
		h.ServeHTTP(w, r)
	})
}

func deny(w http.ResponseWriter, status int, code, msg string) {
	w.Header().Set("Content-Type", "application/json")
	if status == http.StatusUnauthorized {
		w.Header().Set("WWW-Authenticate", `Bearer realm="tenacity"`)
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(&api.Error{Code: code, Message: msg})
}
