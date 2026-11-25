package server

import (
	"context"
	"fmt"
	"io"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// metrics are the server's counters, served in the Prometheus text format at
// GET /metrics (ADR-0029). They count what this process did since it started;
// Prometheus handles restarts (counter resets) itself.
type metrics struct {
	started, signals, cancelRequests, terminations atomic.Int64
	closed                                         [len(closedStatuses)]atomic.Int64
	dispatched                                     [2]atomic.Int64 // workflow, activity
	wfTaskFailures                                 atomic.Int64
	actCompleted, actRetried, actFailed            atomic.Int64
	leasesExpired, timersFired, runsDeleted        atomic.Int64
	childrenStarted, childResults, transferErrors  atomic.Int64
	scheduleFires, scheduleSkips                   atomic.Int64
	dispatchLatency                                histogram
}

var closedStatuses = [...]api.Status{api.StatusCompleted, api.StatusFailed, api.StatusCanceled, api.StatusTerminated, api.StatusContinuedAsNew}

func (m *metrics) countClosed(st api.Status) {
	for i, s := range closedStatuses {
		if s == st {
			m.closed[i].Add(1)
		}
	}
}

// failOutcome is what applyActivityFailure did with a failed attempt.
type failOutcome int

const (
	failNone    failOutcome = iota // the run was closed; nothing recorded
	failRetried                    // another attempt was scheduled
	failFinal                      // the activity failed for good
)

func (m *metrics) countFailure(o failOutcome) {
	switch o {
	case failRetried:
		m.actRetried.Add(1)
	case failFinal:
		m.actFailed.Add(1)
	}
}

// latencyBuckets are the upper bounds, in seconds, of the dispatch-latency
// histogram: from the millisecond an idle queue takes to the seconds a
// saturated one builds up.
var latencyBuckets = [...]float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// histogram is a lock-free Prometheus histogram.
type histogram struct {
	counts [len(latencyBuckets) + 1]atomic.Int64 // last = above every bound
	sumNs  atomic.Int64
}

func (h *histogram) observe(d time.Duration) {
	d = max(d, 0)
	i := sort.SearchFloat64s(latencyBuckets[:], d.Seconds()) // first bound >= d
	h.counts[i].Add(1)
	h.sumNs.Add(int64(d))
}

// promWriter writes metric families in the Prometheus text format 0.0.4.
type promWriter struct {
	w   io.Writer
	err error
}

func (p *promWriter) family(name, typ, help string) {
	p.printf("# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

// sample writes one line; labels are name, value pairs.
func (p *promWriter) sample(name string, labels []string, v float64) {
	var b strings.Builder
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			fmt.Fprintf(&b, "%s=\"%s\"", labels[i], escapeLabel(labels[i+1]))
		}
		b.WriteByte('}')
	}
	p.printf("%s %s\n", b.String(), formatFloat(v))
}

func (p *promWriter) one(name, typ, help string, v float64) {
	p.family(name, typ, help)
	p.sample(name, nil, v)
}

func (p *promWriter) printf(format string, args ...any) {
	if p.err == nil {
		_, p.err = fmt.Fprintf(p.w, format, args...)
	}
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, "\n", `\n`, `"`, `\"`)

func escapeLabel(s string) string { return labelEscaper.Replace(s) }

func formatFloat(v float64) string {
	switch {
	case math.IsInf(v, 1):
		return "+Inf"
	case v == math.Trunc(v) && math.Abs(v) < 1e15:
		return strconv.FormatInt(int64(v), 10)
	}
	return strconv.FormatFloat(v, 'g', -1, 64)
}

// WriteMetrics writes every metric in the Prometheus text format. The
// pending-timers gauge is read from the shards this node serves; shards that
// fail to answer are skipped and counted.
func (s *Service) WriteMetrics(ctx context.Context, w io.Writer) error {
	p := &promWriter{w: w}
	m := &s.m
	p.one("tenacity_workflows_started_total", "counter", "Workflow runs started.", float64(m.started.Load()))
	p.family("tenacity_workflows_closed_total", "counter", "Workflow runs closed, by final status.")
	for i, st := range closedStatuses {
		p.sample("tenacity_workflows_closed_total", []string{"status", string(st)}, float64(m.closed[i].Load()))
	}
	p.one("tenacity_signals_total", "counter", "Signals delivered to open runs.", float64(m.signals.Load()))
	p.one("tenacity_cancel_requests_total", "counter", "Cancel requests recorded (repeated requests for a run are not).", float64(m.cancelRequests.Load()))
	p.one("tenacity_terminations_total", "counter", "Runs terminated by an operator.", float64(m.terminations.Load()))
	p.family("tenacity_tasks_dispatched_total", "counter", "Tasks leased to workers, by kind.")
	p.sample("tenacity_tasks_dispatched_total", []string{"kind", "workflow"}, float64(m.dispatched[0].Load()))
	p.sample("tenacity_tasks_dispatched_total", []string{"kind", "activity"}, float64(m.dispatched[1].Load()))
	p.one("tenacity_workflow_task_failures_total", "counter",
		"Workflow tasks failed by a worker (panic, non-determinism, unsupported version); they are retried.", float64(m.wfTaskFailures.Load()))
	p.family("tenacity_activity_attempts_total", "counter", "Finished activity attempts, by outcome (failed = no retries left).")
	p.sample("tenacity_activity_attempts_total", []string{"outcome", "completed"}, float64(m.actCompleted.Load()))
	p.sample("tenacity_activity_attempts_total", []string{"outcome", "retried"}, float64(m.actRetried.Load()))
	p.sample("tenacity_activity_attempts_total", []string{"outcome", "failed"}, float64(m.actFailed.Load()))
	p.one("tenacity_leases_expired_total", "counter", "Task leases that expired (dead or slow workers).", float64(m.leasesExpired.Load()))
	p.one("tenacity_timers_fired_total", "counter", "Durable timers fired.", float64(m.timersFired.Load()))
	p.one("tenacity_runs_deleted_total", "counter", "Closed runs deleted by retention.", float64(m.runsDeleted.Load()))
	p.one("tenacity_child_workflows_started_total", "counter", "Child workflows started for parent runs.", float64(m.childrenStarted.Load()))
	p.one("tenacity_child_results_delivered_total", "counter", "Child workflow results and start failures delivered to parent runs.", float64(m.childResults.Load()))
	p.one("tenacity_transfer_errors_total", "counter", "Cross-shard steps that failed and will be retried.", float64(m.transferErrors.Load()))
	p.family("tenacity_schedule_fires_total", "counter", "Schedule fires, by outcome (skipped = the previous run was still open).")
	p.sample("tenacity_schedule_fires_total", []string{"outcome", "started"}, float64(m.scheduleFires.Load()))
	p.sample("tenacity_schedule_fires_total", []string{"outcome", "skipped"}, float64(m.scheduleSkips.Load()))

	h := &m.dispatchLatency
	const hn = "tenacity_activity_dispatch_latency_seconds"
	p.family(hn, "histogram", "Time from an activity attempt becoming due to a worker leasing it.")
	var cum int64
	for i, le := range latencyBuckets {
		cum += h.counts[i].Load()
		p.sample(hn+"_bucket", []string{"le", formatFloat(le)}, float64(cum))
	}
	cum += h.counts[len(latencyBuckets)].Load()
	p.sample(hn+"_bucket", []string{"le", "+Inf"}, float64(cum))
	p.sample(hn+"_sum", nil, time.Duration(h.sumNs.Load()).Seconds())
	p.sample(hn+"_count", nil, float64(cum))

	st := s.StoreStats()
	p.family("tenacity_store_transactions_total", "counter", "Store transactions, by server operation.")
	ops := make([]string, 0, len(st.Ops))
	for op := range st.Ops {
		ops = append(ops, op)
	}
	sort.Strings(ops)
	for _, op := range ops {
		p.sample("tenacity_store_transactions_total", []string{"op", op}, float64(st.Ops[op]))
	}
	if len(st.Shards) > 0 {
		p.family("tenacity_store_commits_total", "counter", "Group commits that wrote, by shard (each is one fsync unless relaxed).")
		for _, c := range st.Shards {
			p.sample("tenacity_store_commits_total", []string{"shard", strconv.Itoa(c.Shard)}, float64(c.Batches-c.Empty))
		}
	}

	timers, errs := 0, 0
	for i, sh := range s.shards {
		if !s.Serves(i) {
			continue
		}
		n, err := sh.CountTimers(ctx)
		if err != nil {
			errs++
			continue
		}
		timers += n
	}
	p.one("tenacity_timers_pending", "gauge", "Durable timers waiting to fire (shards served by this node).", float64(timers))
	p.one("tenacity_metrics_shard_errors", "gauge", "Shards that failed to answer this scrape.", float64(errs))
	if e := s.exp; e != nil {
		p.family("tenacity_trace_exports_total", "counter", "Closed runs whose trace was sent to the OTLP endpoint, by result.")
		p.sample("tenacity_trace_exports_total", []string{"result", "exported"}, float64(e.exported.Load()))
		p.sample("tenacity_trace_exports_total", []string{"result", "failed"}, float64(e.failed.Load()))
		p.sample("tenacity_trace_exports_total", []string{"result", "dropped"}, float64(e.dropped.Load()))
		p.one("tenacity_trace_export_queue", "gauge", "Closed runs waiting for trace export.", float64(len(e.queue)))
	}
	return p.err
}

func (s *Service) metricsHandler(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if err := s.WriteMetrics(r.Context(), w); err != nil {
		s.log.Debug("metrics write", "err", err)
	}
}
