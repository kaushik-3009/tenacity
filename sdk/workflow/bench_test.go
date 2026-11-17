package workflow

import (
	"encoding/json"
	"fmt"
	"testing"
)

// loopWF runs n sequential activities.
func loopWF(ctx Context, raw json.RawMessage) (any, error) {
	var n int
	_ = json.Unmarshal(raw, &n)
	sum := 0
	for i := 0; i < n; i++ {
		var r int
		if err := ExecuteActivity(ctx, "Echo", i).Get(ctx, &r); err != nil {
			return nil, err
		}
		sum += r
	}
	return sum, nil
}

// BenchmarkReplay measures CPU cost of replaying a full history of n
// completed sequential activities (what a worker pays per workflow task
// without a sticky cache; ADR-0004 "Known limitations").
func BenchmarkReplay(b *testing.B) {
	for _, n := range []int{10, 100, 1000} {
		h := (&hb{}).started(fmt.Sprint(n))
		for i := 1; i <= n; i++ {
			in := fmt.Sprint(i - 1)
			h.wtc(h.last()).sched(int64(i), "Echo", in).done(int64(i), in)
		}
		b.Run(fmt.Sprintf("activities=%d", n), func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				res, err := Replay(loopWF, info, h.evs)
				if err != nil || len(res.Commands) != 1 {
					b.Fatalf("res=%+v err=%v", res, err)
				}
			}
			b.ReportMetric(float64(len(h.evs)), "events")
		})
	}
}
