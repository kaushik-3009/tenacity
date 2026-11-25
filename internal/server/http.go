package server

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strconv"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// Handler exposes the service over HTTP/JSON (ADR-0005).
func (s *Service) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		reply(w, map[string]string{"status": "ok"}, nil)
	})
	mux.Handle("GET /ui/", consoleHandler())
	mux.Handle("GET /ui", http.RedirectHandler("/ui/", http.StatusFound))
	mux.Handle("GET /{$}", http.RedirectHandler("/ui/", http.StatusFound))
	mux.HandleFunc("POST /v1/workflows", rpc(s.StartWorkflow))
	mux.HandleFunc("GET /v1/workflows", func(w http.ResponseWriter, r *http.Request) {
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		resp, err := s.List(r.Context(), api.Status(r.URL.Query().Get("status")), limit)
		reply(w, resp, err)
	})
	mux.HandleFunc("GET /v1/workflows/{id}", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.Describe(r.Context(), r.PathValue("id"))
		reply(w, resp, err)
	})
	mux.HandleFunc("GET /v1/workflows/{id}/history", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.RunHistory(r.Context(), r.PathValue("id"), r.URL.Query().Get("run_id"))
		reply(w, resp, err)
	})
	mux.HandleFunc("POST /v1/workflows/{id}/signal", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		rpc(func(ctx context.Context, req api.SignalRequest) (*empty, error) {
			return &empty{}, s.SignalWorkflow(ctx, id, req)
		})(w, r)
	})
	mux.HandleFunc("POST /v1/workflows/{id}/cancel", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		rpc(func(ctx context.Context, req api.CancelRequest) (*empty, error) {
			return &empty{}, s.CancelWorkflow(ctx, id, req)
		})(w, r)
	})
	mux.HandleFunc("POST /v1/workflows/{id}/terminate", func(w http.ResponseWriter, r *http.Request) {
		id := r.PathValue("id")
		rpc(func(ctx context.Context, req api.TerminateRequest) (*empty, error) {
			return &empty{}, s.TerminateWorkflow(ctx, id, req)
		})(w, r)
	})
	mux.HandleFunc("POST /v1/schedules", rpc(s.CreateSchedule))
	mux.HandleFunc("GET /v1/schedules", func(w http.ResponseWriter, r *http.Request) {
		l, err := s.ListSchedules(r.Context())
		reply(w, api.ListSchedulesResponse{Schedules: l}, err)
	})
	mux.HandleFunc("GET /v1/schedules/{id}", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.GetSchedule(r.Context(), r.PathValue("id"))
		reply(w, resp, err)
	})
	mux.HandleFunc("DELETE /v1/schedules/{id}", func(w http.ResponseWriter, r *http.Request) {
		reply(w, &empty{}, s.DeleteSchedule(r.Context(), r.PathValue("id")))
	})
	for verb, paused := range map[string]bool{"pause": true, "unpause": false} {
		mux.HandleFunc("POST /v1/schedules/{id}/"+verb, func(w http.ResponseWriter, r *http.Request) {
			reply(w, &empty{}, s.PauseSchedule(r.Context(), r.PathValue("id"), paused))
		})
	}
	mux.HandleFunc("POST /v1/schedules/{id}/trigger", func(w http.ResponseWriter, r *http.Request) {
		id, err := s.TriggerSchedule(r.Context(), r.PathValue("id"))
		reply(w, map[string]string{"workflow_id": id}, err)
	})
	mux.HandleFunc("GET /metrics", s.metricsHandler)
	mux.HandleFunc("POST /v1/tasks/workflow/poll", rpc(s.PollWorkflowTask))
	mux.HandleFunc("POST /v1/tasks/workflow/complete", rpc(noResp(s.CompleteWorkflowTask)))
	mux.HandleFunc("POST /v1/tasks/workflow/fail", rpc(noResp(s.FailWorkflowTask)))
	mux.HandleFunc("POST /v1/tasks/workflow/history", rpc(s.WorkflowTaskHistory))
	mux.HandleFunc("POST /v1/tasks/activity/poll", rpc(s.PollActivityTask))
	mux.HandleFunc("POST /v1/tasks/activity/complete", rpc(noResp(s.CompleteActivityTask)))
	mux.HandleFunc("POST /v1/tasks/activity/fail", rpc(noResp(s.FailActivityTask)))
	mux.HandleFunc("POST /v1/tasks/activity/heartbeat", rpc(noResp(s.RecordActivityHeartbeat)))
	mux.HandleFunc("GET /v1/admin/queue", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		reply(w, s.MatcherStats(store.TaskKind(q.Get("kind")), q.Get("queue")), nil)
	})
	mux.HandleFunc("GET /v1/admin/store", func(w http.ResponseWriter, r *http.Request) {
		reply(w, s.StoreStats(), nil)
	})
	mux.HandleFunc("GET /v1/admin/leases", func(w http.ResponseWriter, r *http.Request) {
		resp, err := s.LeasedTasks(r.Context(), r.URL.Query().Get("owner"))
		reply(w, resp, err)
	})
	return mux
}

type empty struct{}

func noResp[Req any](fn func(context.Context, Req) error) func(context.Context, Req) (*empty, error) {
	return func(ctx context.Context, r Req) (*empty, error) { return &empty{}, fn(ctx, r) }
}

func rpc[Req, Resp any](fn func(context.Context, Req) (Resp, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var req Req
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<20))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&req); err != nil {
			reply[any](w, nil, api.Errorf(api.CodeBadRequest, "decode request: %v", err))
			return
		}
		resp, err := fn(r.Context(), req)
		reply(w, resp, err)
	}
}

func reply[T any](w http.ResponseWriter, resp T, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		var ae *api.Error
		switch {
		case errors.As(err, &ae):
		case store.IsUnavailable(err):
			// The database is unreachable or dropped the connection: the
			// request failed or its outcome is unknown, so clients retry
			// (ADR-0024).
			ae = &api.Error{Code: api.CodeUnavailable, Message: "store unavailable: " + err.Error()}
		default:
			ae = &api.Error{Code: api.CodeInternal, Message: err.Error()}
		}
		w.WriteHeader(statusFor(ae.Code))
		_ = json.NewEncoder(w).Encode(ae)
		return
	}
	// Typed nil pointer (e.g. empty poll) => 204 No Content.
	b, mErr := json.Marshal(resp)
	if mErr != nil {
		w.WriteHeader(http.StatusInternalServerError)
		_ = json.NewEncoder(w).Encode(&api.Error{Code: api.CodeInternal, Message: mErr.Error()})
		return
	}
	if string(b) == "null" {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	_, _ = w.Write(b)
}

func statusFor(code string) int {
	switch code {
	case api.CodeNotFound:
		return http.StatusNotFound
	case api.CodeAlreadyStarted, api.CodeStaleLease, api.CodeConflict, api.CodeNotRunning, api.CodeUnhandledEvents:
		return http.StatusConflict
	case api.CodeBadRequest:
		return http.StatusBadRequest
	case api.CodeNotOwner:
		return http.StatusMisdirectedRequest
	case api.CodeUnavailable:
		return http.StatusServiceUnavailable
	case api.CodeUnauthenticated:
		return http.StatusUnauthorized
	case api.CodePermissionDenied:
		return http.StatusForbidden
	}
	return http.StatusInternalServerError
}
