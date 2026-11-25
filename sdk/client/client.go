// Package client is the HTTP client for the Tenacity server.
package client

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// Client talks to a Tenacity server or cluster.
type Client struct {
	bases []string
	next  atomic.Uint32 // index of the base to try first
	hc    *http.Client

	apiKey   string
	setupErr error // e.g. an unreadable CA file; returned by every call
}

// Bases splits a comma-separated server list into base URLs.
func Bases(s string) []string {
	var out []string
	for _, b := range strings.Split(s, ",") {
		if b = strings.TrimRight(strings.TrimSpace(b), "/"); b != "" {
			out = append(out, b)
		}
	}
	return out
}

// New returns a client for the server at base (e.g. http://127.0.0.1:7233),
// or for a cluster given as a comma-separated list of node URLs: any node
// accepts any request (it forwards to the shard's owner), and the client
// moves to the next node when one is unreachable or answers "unavailable".
// Workers should poll every node (one client per node): a node only
// dispatches tasks of the shards it serves.
//
// The API key comes from $TENACITY_API_KEY and an extra CA certificate for
// https servers from $TENACITY_CA_FILE (ADR-0025); use NewWithOptions to set
// them in code. A bad CA file makes every request fail with its error.
func New(base string) *Client {
	return NewWithOptions(base, Options{APIKey: os.Getenv("TENACITY_API_KEY"), CAFile: os.Getenv("TENACITY_CA_FILE")})
}

// Options configures a client.
type Options struct {
	// APIKey is sent as "Authorization: Bearer APIKey" when set.
	APIKey string
	// CAFile is a PEM file of CA certificates trusted in addition to the
	// system pool, for servers with a private or self-signed certificate.
	CAFile string
}

// NewWithOptions is New with explicit options (no environment variables).
func NewWithOptions(base string, o Options) *Client {
	c := &Client{bases: Bases(base), apiKey: strings.TrimSpace(o.APIKey)}
	t, err := transportFor(o.CAFile)
	if err != nil {
		c.setupErr = err
	}
	// Must exceed the server's long-poll timeout.
	c.hc = &http.Client{Timeout: 90 * time.Second, Transport: t}
	return c
}

// sharedTransport keeps enough idle connections per server for many
// concurrent callers and pollers. Go's default keeps 2 per host, so with
// more concurrency nearly every request opened a new TCP connection. On
// Windows the TIME_WAIT sockets then used up the ephemeral ports (E22).
var sharedTransport = newTransport()

func newTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.MaxIdleConns = 1024
	t.MaxIdleConnsPerHost = 256
	return t
}

// caTransports shares one transport per CA file, so clients created per
// worker or per request still reuse connections.
var caTransports sync.Map // path -> *http.Transport

func transportFor(caFile string) (*http.Transport, error) {
	if caFile == "" {
		return sharedTransport, nil
	}
	if t, ok := caTransports.Load(caFile); ok {
		return t.(*http.Transport), nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return sharedTransport, fmt.Errorf("CA file: %w", err)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pem) {
		return sharedTransport, fmt.Errorf("CA file %s: no PEM certificates", caFile)
	}
	t := newTransport()
	t.TLSClientConfig = &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}
	actual, _ := caTransports.LoadOrStore(caFile, t)
	return actual.(*http.Transport), nil
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) (int, error) {
	if c.setupErr != nil {
		return 0, c.setupErr
	}
	var payload []byte
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		payload = b
	}
	n := uint32(len(c.bases))
	start := c.next.Load()
	for i := uint32(0); ; i++ {
		status, err := c.doOnce(ctx, c.bases[(start+i)%n], method, path, payload, in != nil, out)
		failover := err != nil && ctx.Err() == nil && (status == 0 || api.IsCode(err, api.CodeUnavailable))
		if !failover || i+1 >= n {
			return status, err
		}
		c.next.Store((start + i + 1) % n)
	}
}

func (c *Client) doOnce(ctx context.Context, base, method, path string, payload []byte, hasBody bool, out any) (int, error) {
	var body io.Reader
	if hasBody {
		body = bytes.NewReader(payload)
	}
	req, err := http.NewRequestWithContext(ctx, method, base+path, body)
	if err != nil {
		return 0, err
	}
	if hasBody {
		req.Header.Set("Content-Type", "application/json")
	}
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent {
		return resp.StatusCode, nil
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return resp.StatusCode, err
	}
	if resp.StatusCode >= 300 {
		var ae api.Error
		if json.Unmarshal(data, &ae) == nil && ae.Code != "" {
			return resp.StatusCode, &ae
		}
		return resp.StatusCode, fmt.Errorf("http %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	if out != nil {
		if err := json.Unmarshal(data, out); err != nil {
			return resp.StatusCode, fmt.Errorf("decode response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

// StartWorkflow starts a workflow. input is JSON-encoded unless it is already
// a json.RawMessage.
func (c *Client) StartWorkflow(ctx context.Context, workflowID, workflowType, taskQueue string, input any) (string, error) {
	raw, ok := input.(json.RawMessage)
	if !ok {
		b, err := json.Marshal(input)
		if err != nil {
			return "", err
		}
		raw = b
	}
	var resp api.StartWorkflowResponse
	_, err := c.do(ctx, http.MethodPost, "/v1/workflows", api.StartWorkflowRequest{
		WorkflowID: workflowID, WorkflowType: workflowType, TaskQueue: taskQueue, Input: raw,
	}, &resp)
	return resp.RunID, err
}

func (c *Client) Describe(ctx context.Context, workflowID string) (api.RunInfo, error) {
	var out api.RunInfo
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(workflowID), nil, &out)
	return out, err
}

func (c *Client) History(ctx context.Context, workflowID string) (api.HistoryResponse, error) {
	var out api.HistoryResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(workflowID)+"/history", nil, &out)
	return out, err
}

// RunHistory returns the history of one run of a workflow (any run, not only
// the latest, e.g. the earlier runs of a continue-as-new chain).
func (c *Client) RunHistory(ctx context.Context, workflowID, runID string) (api.HistoryResponse, error) {
	var out api.HistoryResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows/"+url.PathEscape(workflowID)+"/history?run_id="+url.QueryEscape(runID), nil, &out)
	return out, err
}

func (c *Client) List(ctx context.Context, status api.Status, limit int) (api.ListRunsResponse, error) {
	q := url.Values{}
	if status != "" {
		q.Set("status", string(status))
	}
	if limit > 0 {
		q.Set("limit", fmt.Sprint(limit))
	}
	var out api.ListRunsResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/workflows?"+q.Encode(), nil, &out)
	return out, err
}

// WaitForClose polls Describe until the run leaves RUNNING or ctx ends.
func (c *Client) WaitForClose(ctx context.Context, workflowID string, every time.Duration) (api.RunInfo, error) {
	for {
		info, err := c.Describe(ctx, workflowID)
		if err != nil {
			return info, err
		}
		if info.Status != api.StatusRunning {
			return info, nil
		}
		select {
		case <-ctx.Done():
			return info, ctx.Err()
		case <-time.After(every):
		}
	}
}

// ---- worker RPCs (satisfy worker.TaskService) ----

func (c *Client) PollWorkflowTask(ctx context.Context, req api.PollRequest) (*api.WorkflowTask, error) {
	var out api.WorkflowTask
	code, err := c.do(ctx, http.MethodPost, "/v1/tasks/workflow/poll", req, &out)
	if err != nil || code == http.StatusNoContent {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CompleteWorkflowTask(ctx context.Context, req api.CompleteWorkflowTaskRequest) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/workflow/complete", req, nil)
	return err
}

// WorkflowTaskHistory returns the full history of a leased workflow task's run.
func (c *Client) WorkflowTaskHistory(ctx context.Context, req api.TaskHistoryRequest) (api.HistoryResponse, error) {
	var out api.HistoryResponse
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/workflow/history", req, &out)
	return out, err
}

func (c *Client) FailWorkflowTask(ctx context.Context, req api.FailWorkflowTaskRequest) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/workflow/fail", req, nil)
	return err
}

func (c *Client) PollActivityTask(ctx context.Context, req api.PollRequest) (*api.ActivityTask, error) {
	var out api.ActivityTask
	code, err := c.do(ctx, http.MethodPost, "/v1/tasks/activity/poll", req, &out)
	if err != nil || code == http.StatusNoContent {
		return nil, err
	}
	return &out, nil
}

func (c *Client) CompleteActivityTask(ctx context.Context, req api.CompleteActivityTaskRequest) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/activity/complete", req, nil)
	return err
}

func (c *Client) FailActivityTask(ctx context.Context, req api.FailActivityTaskRequest) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/activity/fail", req, nil)
	return err
}

func (c *Client) RecordActivityHeartbeat(ctx context.Context, req api.HeartbeatRequest) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/tasks/activity/heartbeat", req, nil)
	return err
}

// LeasedTasks lists tasks leased by owner ("" = all owners).
func (c *Client) LeasedTasks(ctx context.Context, owner string) ([]api.LeasedTask, error) {
	var out []api.LeasedTask
	_, err := c.do(ctx, http.MethodGet, "/v1/admin/leases?owner="+url.QueryEscape(owner), nil, &out)
	return out, err
}

// SignalWorkflow sends a signal to the open run of a workflow. payload is
// JSON-encoded unless it is already a json.RawMessage.
func (c *Client) SignalWorkflow(ctx context.Context, workflowID, name string, payload any) error {
	raw, ok := payload.(json.RawMessage)
	if !ok {
		b, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		raw = b
	}
	_, err := c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(workflowID)+"/signal", api.SignalRequest{Name: name, Payload: raw}, nil)
	return err
}

// CancelWorkflow asks the open run of a workflow to stop (ADR-0029). The
// workflow sees the request in its next task; it closes as CANCELED if it
// returns workflow.ErrCanceled. Asking twice is a no-op.
func (c *Client) CancelWorkflow(ctx context.Context, workflowID, reason string) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(workflowID)+"/cancel", api.CancelRequest{Reason: reason}, nil)
	return err
}

// TerminateWorkflow closes the open run of a workflow at once as TERMINATED,
// without running workflow code (ADR-0029).
func (c *Client) TerminateWorkflow(ctx context.Context, workflowID, reason string) error {
	_, err := c.do(ctx, http.MethodPost, "/v1/workflows/"+url.PathEscape(workflowID)+"/terminate", api.TerminateRequest{Reason: reason}, nil)
	return err
}

// CreateSchedule stores a schedule (ADR-0030) and returns it with the
// server's fields (next fire time) filled in.
func (c *Client) CreateSchedule(ctx context.Context, s api.Schedule) (api.Schedule, error) {
	var out api.Schedule
	_, err := c.do(ctx, http.MethodPost, "/v1/schedules", s, &out)
	return out, err
}

// GetSchedule returns a schedule.
func (c *Client) GetSchedule(ctx context.Context, id string) (api.Schedule, error) {
	var out api.Schedule
	_, err := c.do(ctx, http.MethodGet, "/v1/schedules/"+url.PathEscape(id), nil, &out)
	return out, err
}

// ListSchedules lists every schedule.
func (c *Client) ListSchedules(ctx context.Context) ([]api.Schedule, error) {
	var out api.ListSchedulesResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/schedules", nil, &out)
	return out.Schedules, err
}

// DeleteSchedule deletes a schedule; the runs it started are not touched.
func (c *Client) DeleteSchedule(ctx context.Context, id string) error {
	_, err := c.do(ctx, http.MethodDelete, "/v1/schedules/"+url.PathEscape(id), nil, nil)
	return err
}

// PauseSchedule pauses (true) or resumes (false) a schedule.
func (c *Client) PauseSchedule(ctx context.Context, id string, paused bool) error {
	verb := "/unpause"
	if paused {
		verb = "/pause"
	}
	_, err := c.do(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(id)+verb, nil, nil)
	return err
}

// TriggerSchedule fires a schedule now and returns the workflow ID it starts.
func (c *Client) TriggerSchedule(ctx context.Context, id string) (string, error) {
	var out struct {
		WorkflowID string `json:"workflow_id"`
	}
	_, err := c.do(ctx, http.MethodPost, "/v1/schedules/"+url.PathEscape(id)+"/trigger", nil, &out)
	return out.WorkflowID, err
}

// QueueStats is the dispatch-index snapshot of one task queue.
type QueueStats struct {
	Added, Duplicates, Popped int
	Ready, Delayed            int
}

// QueueStats returns dispatch-index counters (kind is WORKFLOW or ACTIVITY).
func (c *Client) QueueStats(ctx context.Context, kind, queue string) (QueueStats, error) {
	var out QueueStats
	_, err := c.do(ctx, http.MethodGet, "/v1/admin/queue?kind="+url.QueryEscape(kind)+"&queue="+url.QueryEscape(queue), nil, &out)
	return out, err
}

// Ownership returns the shards one cluster node serves (use a client for a
// single node: the answer is about whichever node handles the request).
func (c *Client) Ownership(ctx context.Context) (api.OwnershipStatus, error) {
	var out api.OwnershipStatus
	_, err := c.do(ctx, http.MethodGet, "/v1/admin/ownership", nil, &out)
	return out, err
}

// StoreStats returns per-shard commit counters (ADR-0020) and transactions
// per server operation.
func (c *Client) StoreStats(ctx context.Context) (api.StoreStats, error) {
	var out api.StoreStats
	_, err := c.do(ctx, http.MethodGet, "/v1/admin/store", nil, &out)
	return out, err
}
