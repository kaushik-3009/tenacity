// Command raftsim runs many seeded Raft simulations in parallel and reports
// every property violation. Each seed is deterministic; parallelism only
// changes which CPU runs it.
//
//	go run ./cmd/raftsim -seeds 10000
//	go run ./cmd/raftsim -seed 74 -v    # replay one seed
//	go run ./cmd/raftsim -kv -seeds 1000 # replicated KV + linearizability
//	go run ./cmd/raftsim -own -seeds 1000 # shard ownership + fencing
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"runtime/debug"
	"sort"
	"sync"
	"time"

	"github.com/kaushik-3009/tenacity/internal/kvsim"
	"github.com/kaushik-3009/tenacity/internal/ownership/ownsim"
	"github.com/kaushik-3009/tenacity/internal/raftsim"
)

type summary struct {
	Seeds        int                 `json:"seeds"`
	FirstSeed    uint64              `json:"first_seed"`
	Config       raftsim.Config      `json:"config_of_first_seed"`
	Failed       int                 `json:"failed_seeds"`
	ByKind       map[string]int      `json:"violations_by_kind"`
	FirstFailure []raftsim.Violation `json:"first_failures"`
	Totals       map[string]int      `json:"totals"`
	ConvergeP    map[string]int      `json:"heal_steps_to_converge"`
	KV           *kvsim.Stats        `json:"kv,omitempty"`
	Ownership    map[string]int      `json:"ownership,omitempty"`
	WallS        float64             `json:"wall_s"`
	Parallel     int                 `json:"parallel"`
	Env          map[string]any      `json:"environment"`
}

func main() {
	n := flag.Int("seeds", 1000, "number of seeds")
	first := flag.Uint64("seed", 1, "first seed")
	nodes := flag.Int("nodes", 5, "cluster size")
	steps := flag.Int("steps", 2000, "fault-phase steps per seed")
	par := flag.Int("parallel", max(1, runtime.NumCPU()/4), "parallel simulations (default: a quarter of the CPUs, so the machine stays usable)")
	nice := flag.Bool("nice", true, "run at below-normal OS priority")
	memLimit := flag.Int64("mem-limit-mb", 256, "soft Go heap limit in MB (0 = none)")
	verbose := flag.Bool("v", false, "print every violation")
	swarm := flag.Bool("swarm", true, "draw a per-seed fault profile (SwarmConfig); false = DefaultConfig for every seed")
	out := flag.String("out", "", "write JSON summary here")
	kvMode := flag.Bool("kv", false, "run the replicated KV with clients and check linearizability (kvsim)")
	kvNoDedup := flag.Bool("kv-no-dedup", false, "negative control: disable client-session dedup")
	kvLocalReads := flag.Bool("kv-local-reads", false, "negative control: leaders answer reads from local state")
	ownMode := flag.Bool("own", false, "run the shard-ownership protocol (ownsim): KV + fencing checks")
	ownNoFencing := flag.Bool("own-no-fencing", false, "negative control: shard storage accepts every write")
	ownBlindClaims := flag.Bool("own-blind-claims", false, "negative control: claim shards with put instead of CAS")
	flag.Parse()
	if *ownMode {
		*kvMode = true // ownsim runs on kvsim; KV stats are reported too
	}
	if *nice {
		if err := lowerPriority(); err != nil {
			fmt.Fprintln(os.Stderr, "warning: could not lower priority:", err)
		}
	}
	if *memLimit > 0 {
		debug.SetMemoryLimit(*memLimit << 20)
	}

	cfgFor := func(seed uint64) raftsim.Config {
		if *swarm {
			return raftsim.SwarmConfig(seed)
		}
		c := raftsim.DefaultConfig(seed)
		c.Nodes, c.Steps = *nodes, *steps
		return c
	}
	type res struct {
		seed uint64
		r    raftsim.Result
		kv   kvsim.Stats
		wl   map[string]int
	}
	results := make([]res, *n)
	var wg sync.WaitGroup
	next := make(chan int)
	start := time.Now()
	for w := 0; w < *par; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range next {
				seed := *first + uint64(i)
				if *ownMode {
					kc, oc := ownsim.SwarmConfig(seed)
					kc.Sim = cfgFor(seed)
					oc.NoFencing, oc.BlindClaims = *ownNoFencing, *ownBlindClaims
					kr := ownsim.Run(kc, oc)
					results[i] = res{seed, kr.Result, kr.KV, kr.Workload}
					continue
				}
				if *kvMode {
					kc := kvsim.SwarmConfig(seed)
					if !*swarm {
						kc = kvsim.DefaultConfig(seed)
					}
					kc.Sim = cfgFor(seed)
					kc.NoDedup, kc.LeaderLocalReads = *kvNoDedup, *kvLocalReads
					kr := kvsim.Run(kc)
					results[i] = res{seed, kr.Result, kr.KV, nil}
					continue
				}
				results[i] = res{seed: seed, r: raftsim.New(cfgFor(seed), nil).Run()}
			}
		}()
	}
	for i := 0; i < *n; i++ {
		next <- i
	}
	close(next)
	wg.Wait()

	s := summary{Seeds: *n, FirstSeed: *first, Config: cfgFor(*first), ByKind: map[string]int{}, Totals: map[string]int{},
		ConvergeP: map[string]int{}, WallS: time.Since(start).Seconds(), Parallel: *par,
		Env: map[string]any{"go": runtime.Version(), "goos": runtime.GOOS, "num_cpu": runtime.NumCPU()}}
	var conv []int
	var kvt kvsim.Stats
	wlt := map[string]int{}
	for _, r := range results {
		st := r.r.Stats
		s.Totals["delivered"] += st.Delivered
		s.Totals["dropped"] += st.Dropped
		s.Totals["duplicated"] += st.Duplicated
		s.Totals["crashes"] += st.Crashes
		s.Totals["restarts"] += st.Restarts
		s.Totals["partitions"] += st.Partitions
		s.Totals["elections"] += st.Elections
		s.Totals["committed_entries"] += st.Committed
		s.Totals["snapshots"] += st.Snapshots
		s.Totals["snapshots_installed"] += st.SnapshotsInstalled
		kvt.Ops += r.kv.Ops
		kvt.Retries += r.kv.Retries
		kvt.Redirects += r.kv.Redirects
		kvt.DupCommits += r.kv.DupCommits
		kvt.MaxHistoryOp = max(kvt.MaxHistoryOp, r.kv.MaxHistoryOp)
		for k, v := range r.wl {
			wlt[k] += v
		}
		if st.HealStepsToConverge >= 0 {
			conv = append(conv, st.HealStepsToConverge)
		}
		if len(r.r.Violations) > 0 {
			s.Failed++
			if len(s.FirstFailure) < 10 {
				s.FirstFailure = append(s.FirstFailure, r.r.Violations[0])
			}
		}
		for _, v := range r.r.Violations {
			s.ByKind[v.Kind]++
			if *verbose {
				fmt.Println(v)
			}
		}
	}
	sort.Ints(conv)
	if len(conv) > 0 {
		at := func(p float64) int { return conv[min(len(conv)-1, int(p*float64(len(conv))))] }
		s.ConvergeP = map[string]int{"p50": at(.5), "p99": at(.99), "max": conv[len(conv)-1]}
	}

	profile := "swarm (per-seed nodes/steps/faults)"
	if !*swarm {
		profile = fmt.Sprintf("default nodes=%d steps=%d", *nodes, *steps)
	}
	fmt.Printf("seeds %d..%d  profile=%s  parallel=%d  wall=%.1fs\n", *first, *first+uint64(*n)-1, profile, *par, s.WallS)
	fmt.Printf("totals: %v\n", s.Totals)
	if *kvMode {
		s.KV = &kvt
		fmt.Printf("kv: ops=%d retries=%d redirects=%d deduplicated_commits=%d largest_key_history=%d\n",
			kvt.Ops, kvt.Retries, kvt.Redirects, kvt.DupCommits, kvt.MaxHistoryOp)
	}
	if *ownMode {
		s.Ownership = wlt
		fmt.Printf("ownership: %v\n", wlt)
	}
	fmt.Printf("heal steps to converge: %v\n", s.ConvergeP)
	fmt.Printf("failed seeds: %d  violations by kind: %v\n", s.Failed, s.ByKind)
	for _, v := range s.FirstFailure {
		fmt.Println("  ", v)
	}
	if *out != "" {
		b, _ := json.MarshalIndent(s, "", "  ")
		if err := os.WriteFile(*out, b, 0o644); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(2)
		}
	}
	if s.Failed > 0 {
		os.Exit(1)
	}
}
