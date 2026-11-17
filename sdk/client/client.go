// Package client is the HTTP client for the Tenacity server.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"tenacity/api"
)

// Client talks to a Tenacity server.
type Client struct {
	base string
	hc   *http.Client
}

// New returns a client for the server at base (e.g. http://127.0.0.1:7233).
func New(base string) *Client {
	return &Client{
		base: strings.TrimRight(base, "/"),
		// Must exceed the server's long-poll timeout.
		hc: &http.Client{Timeout: 90 * time.Second},
	}
}

func (c *Client) do(ctx context.Context, method, path string, in, out any) (int, error) {
	var body io.Reader
	if in != nil {
		b, err := json.Marshal(in)
		if err != nil {
			return 0, err
		}
		body = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, body)
	if err != nil {
		return 0, err
	}
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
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
