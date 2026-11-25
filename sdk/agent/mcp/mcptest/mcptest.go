// Package mcptest is a small MCP server for tests, over stdio or HTTP.
//
// Tools: echo (returns its "text" argument and an embedded resource),
// fail (a result with isError), crash (the stdio server exits). tools/list
// returns two pages. Before answering tools/call it sends a progress
// notification and, on stdio, a ping request.
package mcptest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
)

type msg struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   any             `json:"error,omitempty"`
}

// Server is the fake's state, shared by its transports.
type Server struct {
	Calls     atomic.Int64 // tools/call requests
	mu        sync.Mutex
	metaKeys  []string
	versions  []string // MCP-Protocol-Version headers seen after initialize
	initCount atomic.Int64
}

// IdempotencyKeys returns the _meta idempotency keys of tools/call requests.
func (s *Server) IdempotencyKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.metaKeys...)
}

// Inits counts initialize requests (one per session).
func (s *Server) Inits() int64 { return s.initCount.Load() }

// handle answers one request; crash reports that the stdio server should exit.
func (s *Server) handle(m msg) (reply *msg, crash bool) {
	r := &msg{JSONRPC: "2.0", ID: m.ID}
	switch m.Method {
	case "initialize":
		s.initCount.Add(1)
		r.Result = map[string]any{"protocolVersion": "2025-06-18", "capabilities": map[string]any{"tools": map[string]any{}},
			"serverInfo": map[string]string{"name": "mcptest", "version": "1"}}
	case "tools/list":
		var p struct {
			Cursor string `json:"cursor"`
		}
		_ = json.Unmarshal(m.Params, &p)
		echo := map[string]any{"name": "echo", "description": "Echo text back",
			"inputSchema": map[string]any{"type": "object", "properties": map[string]any{"text": map[string]any{"type": "string"}}, "required": []string{"text"}}}
		obj := map[string]any{"type": "object"}
		if p.Cursor == "" {
			r.Result = map[string]any{"tools": []any{echo}, "nextCursor": "page2"}
		} else {
			r.Result = map[string]any{"tools": []any{
				map[string]any{"name": "fail", "inputSchema": obj},
				map[string]any{"name": "crash", "inputSchema": obj}}}
		}
	case "tools/call":
		s.Calls.Add(1)
		var p struct {
			Name      string            `json:"name"`
			Arguments map[string]any    `json:"arguments"`
			Meta      map[string]string `json:"_meta"`
		}
		_ = json.Unmarshal(m.Params, &p)
		s.mu.Lock()
		s.metaKeys = append(s.metaKeys, p.Meta["tenacity/idempotency-key"])
		s.mu.Unlock()
		switch p.Name {
		case "echo":
			r.Result = map[string]any{"content": []any{
				map[string]any{"type": "text", "text": fmt.Sprint(p.Arguments["text"])},
				map[string]any{"type": "resource", "resource": map[string]any{"uri": "mem://x", "text": "attached"}}}}
		case "fail":
			r.Result = map[string]any{"content": []any{map[string]any{"type": "text", "text": "it broke"}}, "isError": true}
		case "crash":
			return nil, true
		default:
			r.Error = map[string]any{"code": -32602, "message": "unknown tool: " + p.Name}
		}
	case "ping":
		r.Result = map[string]any{}
	default:
		if len(m.ID) == 0 {
			return nil, false // notification
		}
		r.Error = map[string]any{"code": -32601, "message": "method not found"}
	}
	return r, false
}

// ServeStdio serves newline-delimited JSON-RPC until in closes or a crash
// tool is called (then it exits the process with status 3).
func (s *Server) ServeStdio(in io.Reader, out io.Writer) {
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	enc := json.NewEncoder(out)
	for sc.Scan() {
		var m msg
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		if m.Method == "" {
			continue // a reply to our ping
		}
		if m.Method == "tools/call" {
			_ = enc.Encode(msg{JSONRPC: "2.0", Method: "notifications/progress", Params: json.RawMessage(`{"progress":1}`)})
			_ = enc.Encode(msg{JSONRPC: "2.0", ID: json.RawMessage(`"srv-1"`), Method: "ping"})
		}
		r, crash := s.handle(m)
		if crash {
			os.Exit(3)
		}
		if r != nil {
			_ = enc.Encode(r)
		}
	}
}

// Handler serves the streamable-HTTP transport. tools/call answers as an
// event stream (a notification first); everything else as JSON.
func (s *Server) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
			return
		case http.MethodPost:
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		var m msg
		if err := json.NewDecoder(r.Body).Decode(&m); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if m.Method != "initialize" {
			if r.Header.Get("Mcp-Session-Id") != "sess-1" {
				http.Error(w, "no session", http.StatusBadRequest)
				return
			}
			s.mu.Lock()
			s.versions = append(s.versions, r.Header.Get("MCP-Protocol-Version"))
			s.mu.Unlock()
		}
		reply, _ := s.handle(m)
		if reply == nil {
			w.WriteHeader(http.StatusAccepted)
			return
		}
		w.Header().Set("Mcp-Session-Id", "sess-1")
		b, _ := json.Marshal(reply)
		if m.Method == "tools/call" && strings.Contains(r.Header.Get("Accept"), "text/event-stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", `{"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":1}}`)
			fmt.Fprintf(w, "event: message\ndata: %s\n\n", b)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(b)
	})
}

// Versions returns the protocol-version headers of post-initialize requests.
func (s *Server) Versions() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.versions...)
}
