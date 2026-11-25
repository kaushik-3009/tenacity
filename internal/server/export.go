package server

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/internal/store"
	"github.com/kaushik-3009/tenacity/sdk/agent"
	"github.com/kaushik-3009/tenacity/sdk/tracing"
)

// TraceExport configures live OpenTelemetry export from the server
// (ADR-0029): when a run closes, its trace is built from history (the same
// spans as `tenacity trace`, ADR-0018) and posted to an OTLP/HTTP collector.
type TraceExport struct {
	// Endpoint is the collector's traces URL, e.g. http://localhost:4318/v1/traces.
	Endpoint string
	// Headers are sent with every request (e.g. a collector API key). They
	// are never logged.
	Headers map[string]string
	// Service is the service.name resource attribute (default "tenacity").
	Service string
	// QueueSize bounds the closed runs waiting for export (default 4096).
	// When it is full, new runs are dropped and counted, never blocking the
	// transaction path.
	QueueSize int
	// Batch is the most runs sent in one request (default 32).
	Batch int
	// Attempts per request (default 3), with 1s, 2s, ... between them.
	Attempts int
}

type exportItem struct {
	shard      int
	runID, wid string
}

type exporter struct {
	cfg                       TraceExport
	queue                     chan exportItem
	exported, failed, dropped atomic.Int64
}

// EnableTraceExport turns on live trace export; call RunTraceExport to send.
// Must be called before the service handles requests.
func (s *Service) EnableTraceExport(cfg TraceExport) {
	if cfg.Service == "" {
		cfg.Service = "tenacity"
	}
	if cfg.QueueSize <= 0 {
		cfg.QueueSize = 4096
	}
	if cfg.Batch <= 0 {
		cfg.Batch = 32
	}
	if cfg.Attempts <= 0 {
		cfg.Attempts = 3
	}
	s.exp = &exporter{cfg: cfg, queue: make(chan exportItem, cfg.QueueSize)}
}

func (e *exporter) enqueue(shard int, run store.Run) {
	select {
	case e.queue <- exportItem{shard: shard, runID: run.RunID, wid: run.WorkflowID}:
	default:
		e.dropped.Add(1)
	}
}

// RunTraceExport sends queued runs until ctx is done. A batch is sent when
// it is full or a moment after its first run arrived.
func (s *Service) RunTraceExport(ctx context.Context) {
	e := s.exp
	if e == nil {
		return
	}
	for {
		var batch []exportItem
		select {
		case <-ctx.Done():
			return
		case it := <-e.queue:
			batch = append(batch, it)
		}
		linger := time.NewTimer(200 * time.Millisecond)
	fill:
		for len(batch) < e.cfg.Batch {
			select {
			case it := <-e.queue:
				batch = append(batch, it)
			case <-linger.C:
				break fill
			case <-ctx.Done():
				break fill
			}
		}
		linger.Stop()
		s.exportBatch(ctx, batch)
	}
}

func (s *Service) exportBatch(ctx context.Context, batch []exportItem) {
	e := s.exp
	traces := make([]*tracing.Trace, 0, len(batch))
	for _, it := range batch {
		h, err := s.shards[it.shard].ReadHistory(ctx, it.runID)
		if err == nil {
			var t *tracing.Trace
			t, err = tracing.FromHistory(tracing.Info{WorkflowID: it.wid, RunID: it.runID}, h, time.Now(), agent.TraceEnricher)
			if err == nil {
				traces = append(traces, t)
				continue
			}
		}
		e.failed.Add(1)
		s.log.Warn("trace export: build trace", "workflow", it.wid, "run", it.runID, "err", err)
	}
	if len(traces) == 0 {
		return
	}
	payload, err := tracing.OTLP(e.cfg.Service, traces...)
	for attempt := 1; err == nil; attempt++ {
		rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		err = tracing.ExportWithHeaders(rctx, e.cfg.Endpoint, e.cfg.Headers, payload)
		cancel()
		if err == nil {
			e.exported.Add(int64(len(traces)))
			return
		}
		if attempt >= e.cfg.Attempts || ctx.Err() != nil {
			break
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Duration(attempt) * time.Second):
		}
		err = nil
	}
	e.failed.Add(int64(len(traces)))
	s.log.Warn("trace export failed", "runs", len(traces), "err", err)
}
