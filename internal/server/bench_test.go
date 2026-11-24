package server

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"path/filepath"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/store"
)

func benchService(b *testing.B, sync string) *Service {
	b.Helper()
	st, err := store.OpenSQLite(filepath.Join(b.TempDir(), "b.db"), store.SQLiteOptions{Synchronous: sync})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { st.Close() })
	return New([]store.Store{st}, clock.Real{}, Config{Seed: 1, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))})
}

// BenchmarkStartWorkflow measures one in-process StartWorkflow call (insert
// run + WorkflowStarted event + workflow task in one transaction), serial,
// no HTTP. With synchronous=FULL this is dominated by fsync.
func BenchmarkStartWorkflow(b *testing.B) {
	for _, sync := range []string{"FULL", "OFF"} {
		b.Run("synchronous="+sync, func(b *testing.B) {
			svc := benchService(b, sync)
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := svc.StartWorkflow(ctx, api.StartWorkflowRequest{
					WorkflowID: fmt.Sprintf("wf-%d", i), WorkflowType: "T", TaskQueue: "q",
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkOneActivityWorkflow drives the full server-side lifecycle of a
// workflow with one activity: start, poll+complete workflow task (schedule),
// poll+complete activity, poll+complete workflow task (finish). 7 calls, each
// a write transaction (polls write the lease). Serial, in-process: no HTTP and no replay, so this
// isolates server+store cost per workflow.
func BenchmarkOneActivityWorkflow(b *testing.B) {
	for _, sync := range []string{"FULL", "OFF"} {
		b.Run("synchronous="+sync, func(b *testing.B) {
			svc := benchService(b, sync)
			ctx := context.Background()
			poll := api.PollRequest{TaskQueue: "q", WorkerID: "w"}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := svc.StartWorkflow(ctx, api.StartWorkflowRequest{WorkflowID: fmt.Sprintf("wf-%d", i), WorkflowType: "T", TaskQueue: "q"}); err != nil {
					b.Fatal(err)
				}
				wt, err := svc.PollWorkflowTask(ctx, poll)
				if err != nil || wt == nil {
					b.Fatalf("poll workflow: %v %v", wt, err)
				}
				if err := svc.CompleteWorkflowTask(ctx, api.CompleteWorkflowTaskRequest{
					TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: 1,
					Commands: []api.Command{{Type: api.CommandScheduleActivity, Seq: 1, ActivityName: "A"}},
				}); err != nil {
					b.Fatal(err)
				}
				at, err := svc.PollActivityTask(ctx, poll)
				if err != nil || at == nil {
					b.Fatalf("poll activity: %v %v", at, err)
				}
				if err := svc.CompleteActivityTask(ctx, api.CompleteActivityTaskRequest{TaskID: at.TaskID, LeaseToken: at.LeaseToken}); err != nil {
					b.Fatal(err)
				}
				wt, err = svc.PollWorkflowTask(ctx, poll)
				if err != nil || wt == nil {
					b.Fatalf("poll workflow 2: %v %v", wt, err)
				}
				if err := svc.CompleteWorkflowTask(ctx, api.CompleteWorkflowTaskRequest{
					TaskID: wt.TaskID, LeaseToken: wt.LeaseToken, SeenEventID: wt.History[len(wt.History)-1].ID,
					Commands: []api.Command{{Type: api.CommandCompleteWorkflow}},
				}); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
