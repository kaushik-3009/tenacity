// Command timerbench measures timer firing with many timers pending.
//
// Setup (one shard): P "pending" timers due far in the future (>= 1h, so
// none fire during the measurement), spread over R runs, are bulk-inserted
// straight into the timer table; this is setup, not the measured path.
// Then D "due" timers on D runs, due uniformly within a window starting a
// few seconds from now. The real per-shard timer loop (server.RunTimers)
// fires them; each firing appends TimerFired, creates a workflow task and
// deletes the timer row in one transaction.
//
// Reported: firing lag = TimerFired.time − fire_at (both from history),
// firing throughput, Go heap, DB size. Run with -pending 0 and
// -pending 1000000 to see whether the pending count affects firing.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/clock"
	"github.com/kaushik-3009/tenacity/internal/server"
	"github.com/kaushik-3009/tenacity/internal/store"
)

type report struct {
	Pending, PendingRuns, Due int
	DueWindowS, LeadS         float64
	Synchronous               string
	LoadPendingS              float64 `json:"load_pending_s"`
	LoadPendingPerS           float64 `json:"load_pending_rows_per_s"`
	FiredInS                  float64 `json:"fired_span_s"` // first..last firing
	FireThroughput            float64 `json:"fired_per_s"`
	LagMs                     map[string]float64
	HeapAfterLoadMB           float64 `json:"heap_after_load_mb"`
	HeapAfterFireMB           float64 `json:"heap_after_fire_mb"`
	DBSizeMB                  float64 `json:"db_size_mb"`
	PendingLeft               int     `json:"pending_left"`
}

func main() {
	pending := flag.Int("pending", 1_000_000, "far-future timers present during the measurement")
	pendingRuns := flag.Int("pending-runs", 1000, "runs the pending timers belong to")
	due := flag.Int("due", 20_000, "timers that fire during the measurement (one run each)")
	window := flag.Duration("window", 10*time.Second, "due timers fire uniformly within this window")
	lead := flag.Duration("lead", 3*time.Second, "delay before the window starts (setup slack)")
	sync := flag.String("synchronous", "FULL", "SQLite synchronous pragma")
	dir := flag.String("dir", "", "data dir (default: temp, removed afterwards)")
	out := flag.String("out", "", "write JSON report here")
	seed := flag.Uint64("seed", 1, "RNG seed")
	cpuprofile := flag.String("cpuprofile", "", "write a CPU profile of the firing phase here")
	flag.Parse()

	if *dir == "" {
		d, err := os.MkdirTemp("", "tenacity-timers-*")
		check(err)
		defer os.RemoveAll(d)
		*dir = d
	}
	shards, _, err := store.OpenCluster(filepath.Join(*dir, "data"), 1, store.SQLiteOptions{Synchronous: *sync})
	check(err)
	defer store.CloseAll(shards)
	st := shards[0]
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(*seed, 2))
	rep := report{Pending: *pending, PendingRuns: *pendingRuns, Due: *due, DueWindowS: window.Seconds(), LeadS: lead.Seconds(), Synchronous: *sync}

	newRun := func(id string, now time.Time) store.Run {
		return store.Run{RunID: id, WorkflowID: id, Tenant: "default", WorkflowType: "T", TaskQueue: "q", Status: api.StatusRunning, NextEventID: 1, CreatedAt: now}
	}
	insertRuns := func(prefix string, n int) []string {
		ids := make([]string, n)
		for lo := 0; lo < n; lo += 5000 {
			check(st.Tx(ctx, func(tx store.Tx) error {
				now := time.Now()
				for i := lo; i < min(lo+5000, n); i++ {
					ids[i] = fmt.Sprintf("%s-%07d", prefix, i)
					if err := tx.InsertRun(newRun(ids[i], now)); err != nil {
						return err
					}
					if _, err := tx.AppendEvents(ids[i], now, []api.Event{{Type: api.EventWorkflowStarted, WorkflowType: "T", TaskQueue: "q"}}); err != nil {
						return err
					}
				}
				return nil
			}))
		}
		return ids
	}

	// 1. Pending timers, >= 1h out.
	fmt.Printf("loading %d pending timers over %d runs...\n", *pending, *pendingRuns)
	t := time.Now()
	pruns := insertRuns("pending", *pendingRuns)
	far := time.Now().Add(time.Hour)
	for lo := 0; lo < *pending; lo += 50_000 {
		check(st.Tx(ctx, func(tx store.Tx) error {
			for i := lo; i < min(lo+50_000, *pending); i++ {
				at := far.Add(time.Duration(rng.Int64N(int64(23 * time.Hour))))
				if err := tx.InsertTimer(store.Timer{RunID: pruns[i%len(pruns)], Seq: int64(i/len(pruns) + 1), FireAt: at}); err != nil {
					return err
				}
			}
			return nil
		}))
	}
	rep.LoadPendingS = time.Since(t).Seconds()
	if *pending > 0 {
		rep.LoadPendingPerS = float64(*pending) / rep.LoadPendingS
	}
	runtime.GC()
	rep.HeapAfterLoadMB = heapMB()

	// 2. Due timers on their own runs, firing in [now+lead, now+lead+window].
	druns := insertRuns("due", *due)
	start := time.Now().Add(*lead)
	fireAt := make(map[string]time.Time, *due)
	check(st.Tx(ctx, func(tx store.Tx) error {
		for _, id := range druns {
			at := start.Add(time.Duration(rng.Int64N(int64(*window))))
			fireAt[id] = at
			if err := tx.InsertTimer(store.Timer{RunID: id, Seq: 1, FireAt: at}); err != nil {
				return err
			}
		}
		return nil
	}))
	if time.Now().After(start) {
		fmt.Fprintln(os.Stderr, "warning: setup overran -lead; early timers will show setup delay as lag")
	}

	// 3. Real timer loop.
	cfg := server.DefaultConfig()
	cfg.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	svc := server.New(store.AsStores(shards), clock.Real{}, cfg)
	rctx, cancel := context.WithCancel(ctx)
	if *cpuprofile != "" {
		pf, err := os.Create(*cpuprofile)
		check(err)
		check(pprof.StartCPUProfile(pf))
		defer pf.Close()
	}
	go svc.RunTimers(rctx)
	fmt.Printf("firing %d timers due over %v...\n", *due, *window)
	// Done when the earliest pending timer is later than the last due one.
	// (NextTimer is an indexed MIN, O(log n). An earlier version polled
	// COUNT(*), which scanned all pending rows on the shard's only connection
	// and starved the timer loop: a benchmark artifact, see EVIDENCE E10.)
	lastDue := start.Add(*window)
	for {
		next, ok, err := st.NextTimer(ctx)
		check(err)
		if !ok || next.After(lastDue) {
			break
		}
		if time.Since(start) > *window+5*time.Minute {
			fmt.Fprintln(os.Stderr, "timed out waiting for timers")
			os.Exit(1)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if *cpuprofile != "" {
		pprof.StopCPUProfile()
	}
	cancel()
	runtime.GC()
	rep.HeapAfterFireMB = heapMB()
	rep.PendingLeft, _ = st.CountTimers(ctx)

	// 4. Lag from history.
	var lags []float64
	var first, last time.Time
	for _, id := range druns {
		h, err := st.ReadHistory(ctx, id)
		check(err)
		ev := h[len(h)-1]
		if ev.Type != api.EventTimerFired {
			fmt.Fprintf(os.Stderr, "run %s: last event %s, not TimerFired\n", id, ev.Type)
			os.Exit(1)
		}
		lags = append(lags, float64(ev.Time.Sub(fireAt[id]))/1e6)
		if first.IsZero() || ev.Time.Before(first) {
			first = ev.Time
		}
		if ev.Time.After(last) {
			last = ev.Time
		}
	}
	sort.Float64s(lags)
	rank := func(p float64) float64 { return lags[max(int(math.Ceil(p*float64(len(lags))))-1, 0)] }
	rep.LagMs = map[string]float64{"min": lags[0], "p50": rank(.5), "p90": rank(.9), "p99": rank(.99), "max": lags[len(lags)-1]}
	rep.FiredInS = last.Sub(first).Seconds()
	rep.FireThroughput = float64(*due) / rep.FiredInS
	if fi, err := os.Stat(filepath.Join(*dir, "data", store.ShardFile(0))); err == nil {
		rep.DBSizeMB = float64(fi.Size()) / (1 << 20)
	}

	fmt.Printf("pending=%d (left after run: %d)  load=%.1fs (%.0f rows/s)\n", rep.Pending, rep.PendingLeft, rep.LoadPendingS, rep.LoadPendingPerS)
	fmt.Printf("fired %d timers over %.1fs (%.0f/s; offered rate %.0f/s)\n", *due, rep.FiredInS, rep.FireThroughput, float64(*due)/window.Seconds())
	fmt.Printf("lag ms: min=%.1f p50=%.1f p90=%.1f p99=%.1f max=%.1f\n", rep.LagMs["min"], rep.LagMs["p50"], rep.LagMs["p90"], rep.LagMs["p99"], rep.LagMs["max"])
	fmt.Printf("heap after load=%.1fMB after firing=%.1fMB  db=%.0fMB\n", rep.HeapAfterLoadMB, rep.HeapAfterFireMB, rep.DBSizeMB)
	if *out != "" {
		b, _ := json.MarshalIndent(rep, "", "  ")
		check(os.WriteFile(*out, b, 0o644))
	}
}

func heapMB() float64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return float64(m.HeapAlloc) / (1 << 20)
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
