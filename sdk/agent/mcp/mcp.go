// Package mcp makes the tools of Model Context Protocol servers available
// to agent workflows (ADR-0028).
//
// On the worker, Register connects to a server (a local command over stdio,
// or a streamable-HTTP endpoint) and registers two activities: one lists the
// server's tools, one calls a tool. In the workflow, Tools runs the list
// activity, so the tool list is recorded in history and replays the same,
// and returns agent.Tools for agent.RunTools:
//
//	// worker
//	gh := &mcp.Server{Name: "files", Command: "npx", Args: []string{"-y", "@modelcontextprotocol/server-filesystem", dir}}
//	mcp.Register(w, gh)
//	defer gh.Close()
//
//	// workflow
//	tools, err := mcp.Tools(ctx, "files")
//	res, err := agent.RunTools(ctx, budget, req, tools, agent.LoopOptions{})
package mcp

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/sdk/activity"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/worker"
	"github.com/kaushik-3009/tenacity/sdk/workflow"
)

// ProtocolVersion is the MCP revision this client speaks.
const ProtocolVersion = "2025-06-18"

// IdempotencyMetaKey carries the activity's idempotency key in the _meta of
// tools/call, the same on every retry of one call.
const IdempotencyMetaKey = "tenacity/idempotency-key"

// Server is one MCP server. Set Command (stdio) or URL (streamable HTTP).
type Server struct {
	// Name identifies the server in activity names and in Tools.
	Name string
	// Stdio: the command is started on first use and restarted if it exits.
	Command string
	Args    []string
	Env     []string // added to the worker's environment
	Dir     string
	// Streamable HTTP endpoint and extra headers (authorization, ...).
	URL    string
	Header http.Header
	// Prefix is put before each tool name shown to the model (to tell
	// servers apart); calls strip it.
	Prefix string

	mu   sync.Mutex
	conn conn
}

// ListActivity and CallActivity are the activity names Register uses.
func ListActivity(server string) string { return "mcp/" + server + "/list" }
func CallActivity(server string) string { return "mcp/" + server + "/call" }

// Register registers the server's list and call activities on w.
func Register(w *worker.Worker, s *Server) {
	worker.RegisterActivity(w, ListActivity(s.Name), func(ctx context.Context, _ struct{}) ([]agent.ToolSpec, error) {
		return s.ListTools(ctx)
	})
	worker.RegisterActivity(w, CallActivity(s.Name), func(ctx context.Context, in agent.ToolInvocation) (agent.ToolOutput, error) {
		return s.CallTool(ctx, strings.TrimPrefix(in.Name, s.Prefix), in.Input)
	})
}

// Tools lists the tools of a registered server as a workflow step. Set
// RequireApproval on the returned tools that need a human's OK.
func Tools(ctx workflow.Context, server string) ([]agent.Tool, error) {
	actx := workflow.WithActivityOptions(ctx, workflow.ActivityOptions{StartToCloseTimeout: time.Minute,
		RetryPolicy: &api.RetryPolicy{MaximumAttempts: 5}})
	var specs []agent.ToolSpec
	if err := workflow.ExecuteActivity(actx, ListActivity(server), struct{}{}).Get(ctx, &specs); err != nil {
		return nil, err
	}
	tools := make([]agent.Tool, len(specs))
	for i, s := range specs {
		tools[i] = agent.Tool{Spec: s, Activity: CallActivity(server), Invocation: true}
	}
	return tools, nil
}

// ListTools returns the server's tools (all pages), names prefixed.
func (s *Server) ListTools(ctx context.Context) ([]agent.ToolSpec, error) {
	var out []agent.ToolSpec
	cursor := ""
	for page := 0; page < 100; page++ {
		params := map[string]any{}
		if cursor != "" {
			params["cursor"] = cursor
		}
		var r struct {
			Tools []struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				InputSchema json.RawMessage `json:"inputSchema"`
			} `json:"tools"`
			NextCursor string `json:"nextCursor"`
		}
		if err := s.call(ctx, "tools/list", params, &r); err != nil {
			return nil, err
		}
		for _, t := range r.Tools {
			out = append(out, agent.ToolSpec{Name: s.Prefix + t.Name, Description: t.Description, InputSchema: t.InputSchema})
		}
		if cursor = r.NextCursor; cursor == "" {
			return out, nil
		}
	}
	return nil, fmt.Errorf("mcp %s: tools/list did not end after 100 pages", s.Name)
}

// CallTool calls a tool. A result the server marks as an error, and a
// JSON-RPC error (unknown tool, invalid arguments), come back as an
// IsError output for the model; transport failures are returned as errors,
// so the activity is retried.
func (s *Server) CallTool(ctx context.Context, name string, args json.RawMessage) (agent.ToolOutput, error) {
	if len(args) == 0 || string(args) == "null" {
		args = json.RawMessage(`{}`)
	}
	params := map[string]any{"name": name, "arguments": args}
	if key := activity.GetInfo(ctx).IdempotencyKey; key != "" {
		params["_meta"] = map[string]string{IdempotencyMetaKey: key}
	}
	var r struct {
		Content           []contentItem   `json:"content"`
		StructuredContent json.RawMessage `json:"structuredContent"`
		IsError           bool            `json:"isError"`
	}
	err := s.call(ctx, "tools/call", params, &r)
	var re *RPCError
	if errors.As(err, &re) {
		return agent.ToolOutput{Content: re.Message, IsError: true}, nil
	}
	if err != nil {
		return agent.ToolOutput{}, err
	}
	text := render(r.Content)
	if text == "" && len(r.StructuredContent) > 0 {
		text = string(r.StructuredContent)
	}
	return agent.ToolOutput{Content: text, IsError: r.IsError}, nil
}

type contentItem struct {
	Type     string `json:"type"`
	Text     string `json:"text"`
	MimeType string `json:"mimeType"`
	URI      string `json:"uri"`
	Resource *struct {
		URI      string `json:"uri"`
		Text     string `json:"text"`
		MimeType string `json:"mimeType"`
	} `json:"resource"`
}

// render turns tool content into text for the model; non-text items are
// named, not inlined.
func render(items []contentItem) string {
	var parts []string
	for _, c := range items {
		switch {
		case c.Type == "text":
			parts = append(parts, c.Text)
		case c.Type == "resource" && c.Resource != nil && c.Resource.Text != "":
			parts = append(parts, c.Resource.Text)
		case c.Type == "resource" && c.Resource != nil:
			parts = append(parts, fmt.Sprintf("[resource %s]", c.Resource.URI))
		case c.Type == "resource_link":
			parts = append(parts, fmt.Sprintf("[resource %s]", c.URI))
		default:
			parts = append(parts, fmt.Sprintf("[%s %s]", c.Type, c.MimeType))
		}
	}
	return strings.Join(parts, "\n")
}

// Close stops a stdio server and ends an HTTP session.
func (s *Server) Close() error {
	s.mu.Lock()
	c := s.conn
	s.conn = nil
	s.mu.Unlock()
	if c == nil {
		return nil
	}
	return c.close()
}

// RPCError is a JSON-RPC error response from the server.
type RPCError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

func (e *RPCError) Error() string { return fmt.Sprintf("mcp: error %d: %s", e.Code, e.Message) }

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  any             `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *RPCError       `json:"error,omitempty"`
}

type conn interface {
	request(ctx context.Context, method string, params any) (json.RawMessage, error)
	notify(ctx context.Context, method string, params any) error
	close() error
}

// call sends a request on the (re)connected session. A transport failure
// drops the session so the next call starts a new one.
func (s *Server) call(ctx context.Context, method string, params, result any) error {
	c, err := s.session(ctx)
	if err != nil {
		return err
	}
	raw, err := c.request(ctx, method, params)
	if err != nil {
		var re *RPCError
		if !errors.As(err, &re) {
			s.drop(c)
		}
		return err
	}
	if err := json.Unmarshal(raw, result); err != nil {
		return fmt.Errorf("mcp %s: %s result: %w", s.Name, method, err)
	}
	return nil
}

func (s *Server) drop(c conn) {
	s.mu.Lock()
	if s.conn == c {
		s.conn = nil
	}
	s.mu.Unlock()
	_ = c.close()
}

func (s *Server) session(ctx context.Context) (conn, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.conn != nil {
		return s.conn, nil
	}
	var c conn
	var err error
	switch {
	case s.Command != "" && s.URL != "":
		return nil, fmt.Errorf("mcp %s: set Command or URL, not both", s.Name)
	case s.Command != "":
		c, err = startStdio(s)
	case s.URL != "":
		c = &httpConn{url: s.URL, header: s.Header, client: &http.Client{}}
	default:
		return nil, fmt.Errorf("mcp %s: no Command or URL", s.Name)
	}
	if err != nil {
		return nil, err
	}
	init := map[string]any{"protocolVersion": ProtocolVersion, "capabilities": map[string]any{},
		"clientInfo": map[string]string{"name": "tenacity", "version": "1"}}
	raw, err := c.request(ctx, "initialize", init)
	if err == nil {
		var r struct {
			ProtocolVersion string `json:"protocolVersion"`
		}
		if err = json.Unmarshal(raw, &r); err == nil {
			if hc, ok := c.(*httpConn); ok {
				hc.version = r.ProtocolVersion
			}
			err = c.notify(ctx, "notifications/initialized", nil)
		}
	}
	if err != nil {
		_ = c.close()
		return nil, fmt.Errorf("mcp %s: initialize: %w", s.Name, err)
	}
	s.conn = c
	return c, nil
}

// ---- stdio: newline-delimited JSON-RPC over the child's stdin/stdout ----

type stdioConn struct {
	name    string
	cmd     *exec.Cmd
	stdin   io.WriteCloser
	wmu     sync.Mutex
	mu      sync.Mutex
	nextID  int64
	pending map[string]chan rpcMessage
	done    chan struct{}
	err     error
}

func startStdio(s *Server) (*stdioConn, error) {
	cmd := exec.Command(s.Command, s.Args...)
	cmd.Dir = s.Dir
	cmd.Env = append(os.Environ(), s.Env...)
	cmd.Stderr = os.Stderr
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, fmt.Errorf("mcp %s: start %s: %w", s.Name, s.Command, err)
	}
	c := &stdioConn{name: s.Name, cmd: cmd, stdin: stdin, pending: map[string]chan rpcMessage{}, done: make(chan struct{})}
	go c.readLoop(stdout)
	return c, nil
}

func (c *stdioConn) readLoop(r io.Reader) {
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 16<<20)
	for sc.Scan() {
		var m rpcMessage
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue // not JSON-RPC (a stray log line)
		}
		switch {
		case m.Method != "" && len(m.ID) > 0:
			c.answerServerRequest(m)
		case m.Method != "":
			// A notification (progress, logging, list changed): ignored.
		default:
			c.mu.Lock()
			ch := c.pending[string(m.ID)]
			delete(c.pending, string(m.ID))
			c.mu.Unlock()
			if ch != nil {
				ch <- m
			}
		}
	}
	c.mu.Lock()
	c.err = fmt.Errorf("mcp %s: server exited", c.name)
	if err := sc.Err(); err != nil {
		c.err = fmt.Errorf("mcp %s: read: %w", c.name, err)
	}
	c.mu.Unlock()
	close(c.done)
}

// answerServerRequest replies to requests from the server: ping is
// answered; anything else (sampling, elicitation) is not supported.
func (c *stdioConn) answerServerRequest(m rpcMessage) {
	reply := rpcMessage{JSONRPC: "2.0", ID: m.ID}
	if m.Method == "ping" {
		reply.Result = json.RawMessage(`{}`)
	} else {
		reply.Error = &RPCError{Code: -32601, Message: "method not supported by this client: " + m.Method}
	}
	_ = c.write(reply)
}

func (c *stdioConn) write(m rpcMessage) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_, err = c.stdin.Write(append(b, '\n'))
	return err
}

func (c *stdioConn) request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	c.mu.Lock()
	if c.err != nil {
		err := c.err
		c.mu.Unlock()
		return nil, err
	}
	c.nextID++
	id := json.RawMessage(fmt.Sprint(c.nextID))
	ch := make(chan rpcMessage, 1)
	c.pending[string(id)] = ch
	c.mu.Unlock()
	forget := func() { c.mu.Lock(); delete(c.pending, string(id)); c.mu.Unlock() }
	if err := c.write(rpcMessage{JSONRPC: "2.0", ID: id, Method: method, Params: params}); err != nil {
		forget()
		return nil, fmt.Errorf("mcp %s: write: %w", c.name, err)
	}
	select {
	case m := <-ch:
		if m.Error != nil {
			return nil, m.Error
		}
		return m.Result, nil
	case <-c.done:
		forget()
		c.mu.Lock()
		defer c.mu.Unlock()
		return nil, c.err
	case <-ctx.Done():
		forget()
		_ = c.write(rpcMessage{JSONRPC: "2.0", Method: "notifications/cancelled", Params: map[string]any{"requestId": id, "reason": "cancelled"}})
		return nil, ctx.Err()
	}
}

func (c *stdioConn) notify(_ context.Context, method string, params any) error {
	return c.write(rpcMessage{JSONRPC: "2.0", Method: method, Params: params})
}

func (c *stdioConn) close() error {
	_ = c.stdin.Close() // the spec's shutdown: close stdin, then wait
	select {
	case <-c.done:
	case <-time.After(2 * time.Second):
		_ = c.cmd.Process.Kill()
	}
	_ = c.cmd.Wait()
	return nil
}

// ---- streamable HTTP: one POST per message; JSON or SSE responses ----

type httpConn struct {
	url     string
	header  http.Header
	client  *http.Client
	version string
	mu      sync.Mutex
	session string
	nextID  int64
}

func (c *httpConn) post(ctx context.Context, m rpcMessage) (*http.Response, error) {
	b, err := json.Marshal(m)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(b))
	if err != nil {
		return nil, err
	}
	for k, vs := range c.header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	c.mu.Lock()
	if c.session != "" {
		req.Header.Set("Mcp-Session-Id", c.session)
	}
	c.mu.Unlock()
	if c.version != "" {
		req.Header.Set("MCP-Protocol-Version", c.version)
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("mcp: %w", err)
	}
	if sid := resp.Header.Get("Mcp-Session-Id"); sid != "" {
		c.mu.Lock()
		c.session = sid
		c.mu.Unlock()
	}
	if resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		resp.Body.Close()
		return nil, fmt.Errorf("mcp: HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	return resp, nil
}

func (c *httpConn) request(ctx context.Context, method string, params any) (json.RawMessage, error) {
	c.mu.Lock()
	c.nextID++
	id := json.RawMessage(fmt.Sprint(c.nextID))
	c.mu.Unlock()
	resp, err := c.post(ctx, rpcMessage{JSONRPC: "2.0", ID: id, Method: method, Params: params})
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	match := func(m rpcMessage) (json.RawMessage, bool, error) {
		if m.Method != "" || string(m.ID) != string(id) {
			return nil, false, nil // a notification or a server request on the stream
		}
		if m.Error != nil {
			return nil, true, m.Error
		}
		return m.Result, true, nil
	}
	if strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		br := bufio.NewReaderSize(resp.Body, 64<<10)
		var data strings.Builder
		for {
			line, rerr := br.ReadString('\n')
			line = strings.TrimRight(line, "\r\n")
			if d, ok := strings.CutPrefix(line, "data:"); ok {
				data.WriteString(strings.TrimPrefix(d, " "))
			} else if line == "" && data.Len() > 0 {
				var m rpcMessage
				if json.Unmarshal([]byte(data.String()), &m) == nil {
					if res, ok, err := match(m); ok {
						return res, err
					}
				}
				data.Reset()
			}
			if rerr != nil {
				return nil, fmt.Errorf("mcp: stream ended without a response to %s", method)
			}
		}
	}
	var m rpcMessage
	if err := json.NewDecoder(io.LimitReader(resp.Body, 16<<20)).Decode(&m); err != nil {
		return nil, fmt.Errorf("mcp: decode %s response: %w", method, err)
	}
	if res, ok, err := match(m); ok {
		return res, err
	}
	return nil, fmt.Errorf("mcp: response to %s has the wrong id", method)
}

func (c *httpConn) notify(ctx context.Context, method string, params any) error {
	resp, err := c.post(ctx, rpcMessage{JSONRPC: "2.0", Method: method, Params: params})
	if err != nil {
		return err
	}
	resp.Body.Close()
	return nil
}

func (c *httpConn) close() error {
	c.mu.Lock()
	sid := c.session
	c.mu.Unlock()
	if sid == "" {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, c.url, nil)
	if err != nil {
		return err
	}
	for k, vs := range c.header {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Mcp-Session-Id", sid)
	if resp, err := c.client.Do(req); err == nil {
		resp.Body.Close()
	}
	return nil
}
