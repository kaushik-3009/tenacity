package mcp

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/agent/mcp/mcptest"
)

// The test binary doubles as a stdio MCP server.
func TestMain(m *testing.M) {
	if os.Getenv("TENACITY_FAKE_MCP") == "1" {
		(&mcptest.Server{}).ServeStdio(os.Stdin, os.Stdout)
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func stdioServer(t *testing.T) *Server {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	s := &Server{Name: "fake", Command: exe, Env: []string{"TENACITY_FAKE_MCP=1"}, Prefix: "fake_"}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// exercise runs the same checks on either transport.
func exercise(t *testing.T, s *Server) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tools, err := s.ListTools(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(tools) != 3 || tools[0].Name != "fake_echo" || tools[0].Description != "Echo text back" ||
		tools[2].Name != "fake_crash" || !json.Valid(tools[0].InputSchema) {
		t.Fatalf("tools = %+v", tools)
	}
	out, err := s.CallTool(ctx, "echo", json.RawMessage(`{"text":"hi"}`))
	if err != nil || out != (agent.ToolOutput{Content: "hi\nattached"}) {
		t.Fatalf("echo = %+v, %v", out, err)
	}
	out, err = s.CallTool(ctx, "fail", nil)
	if err != nil || out != (agent.ToolOutput{Content: "it broke", IsError: true}) {
		t.Fatalf("fail = %+v, %v", out, err)
	}
	// A JSON-RPC error is the model's problem (wrong tool), not a transport
	// failure to retry.
	out, err = s.CallTool(ctx, "missing", nil)
	if err != nil || !out.IsError || out.Content != "unknown tool: missing" {
		t.Fatalf("missing = %+v, %v", out, err)
	}
}

func TestStdio(t *testing.T) {
	s := stdioServer(t)
	exercise(t, s)
	// The server dies mid-call: the call fails (the activity is retried),
	// and the next call starts a new process.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := s.CallTool(ctx, "crash", nil); err == nil {
		t.Fatal("crash: no error")
	}
	out, err := s.CallTool(ctx, "echo", json.RawMessage(`{"text":"again"}`))
	if err != nil || out.Content != "again\nattached" {
		t.Fatalf("after restart: %+v, %v", out, err)
	}
}

func TestStreamableHTTP(t *testing.T) {
	fake := &mcptest.Server{}
	srv := httptest.NewServer(fake.Handler())
	defer srv.Close()
	s := &Server{Name: "fake", URL: srv.URL, Prefix: "fake_"}
	defer s.Close()
	exercise(t, s)
	if fake.Inits() != 1 {
		t.Fatalf("initialize sent %d times", fake.Inits())
	}
	for _, v := range fake.Versions() {
		if v != ProtocolVersion {
			t.Fatalf("protocol version header %q", v)
		}
	}
}

func TestCallWithoutCommandOrURL(t *testing.T) {
	_, err := (&Server{Name: "x"}).CallTool(context.Background(), "echo", nil)
	if err == nil {
		t.Fatal("no error")
	}
}
