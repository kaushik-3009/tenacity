package server

import (
	"context"
	"time"

	"github.com/kaushik-3009/tenacity/api"
	"github.com/kaushik-3009/tenacity/internal/store"
)

// timerBatch is how many due timers one firing transaction handles. Firing
// a batch in one transaction amortises the fsync (group commit).
const timerBatch = 256

// timerMaxSleep bounds how long a timer loop sleeps without re-reading the
// earliest fire_at, as a safety net against a missed wake-up.
const timerMaxSleep = time.Second

func (s *Service) wakeTimers(shard int) {
	select {
	case s.timerWake[shard] <- struct{}{}:
	default: // a wake-up is already pending
	}
}

// FireDueTimers fires every due timer on every shard (used by tests with a
// fake clock; RunTimers drives the same code in production).
func (s *Service) FireDueTimers(ctx context.Context) (int, error) {
	total := 0
	for i := range s.shards {
		if !s.Serves(i) {
			continue
		}
		for {
			n, err := s.fireShard(ctx, i)
			total += n
			if err != nil {
				return total, err
			}
			if n < timerBatch {
				break
			}
		}
	}
	return total, nil
}

// fireShard fires up to timerBatch due timers of one shard in a single
// transaction: append TimerFired, ensure a workflow task, delete the timer
// row. Either all of that commits or none of it does, so a crash can
// neither lose a firing nor fire twice (I3 for timers).
func (s *Service) fireShard(ctx context.Context, shard int) (int, error) {
	now := s.clk.Now()
	var ob outbox
	n := 0
	err := s.tx(ctx, shard, opFireTimers, func(tx store.Tx) error {
		ob, n = nil, 0
		due, err := tx.DueTimers(now, timerBatch)
		if err != nil {
			return err
		}
		n = len(due)
		for _, tm := range due {
			if err := tx.DeleteTimer(tm.RunID, tm.Seq); err != nil {
				return err
			}
			run, err := tx.GetRun(tm.RunID)
			if err != nil {
				return err
			}
			if run.Status != api.StatusRunning {
				continue // closed runs normally have no timers; be defensive
			}
			if _, err := tx.AppendEvents(run.RunID, now, []api.Event{{Type: api.EventTimerFired, Seq: tm.Seq}}); err != nil {
				return err
			}
			id, created, err := tx.EnsureWorkflowTask(run, now)
			if err != nil {
				return err
			}
			ob.addNewWorkflowTask(shard, run, id, created, now)
		}
		return nil
	})
	if err != nil {
		return 0, err
	}
	s.publish(ob)
	s.m.timersFired.Add(int64(n))
	return n, nil
}

// RunTimers runs one timer loop per shard until ctx is done. Each loop fires
// due timers, then sleeps until the earliest pending fire_at (read from the
// fire_at index, never by loading pending timers), a new-timer wake-up, or
// timerMaxSleep, whichever comes first.
func (s *Service) RunTimers(ctx context.Context) {
	for i := range s.shards {
		go s.timerLoop(ctx, i)
	}
	<-ctx.Done()
}

func (s *Service) timerLoop(ctx context.Context, shard int) {
	for ctx.Err() == nil {
		if !s.Serves(shard) {
			select { // not ours: wait to be woken by SetServing
			case <-ctx.Done():
				return
			case <-s.timerWake[shard]:
			case <-s.clk.After(timerMaxSleep):
			}
			continue
		}
		n, err := s.fireShard(ctx, shard)
		if err != nil {
			if ctx.Err() == nil {
				s.log.Error("timer loop", "shard", shard, "err", err)
			}
			// Don't spin on a persistent error while a timer is due.
			select {
			case <-ctx.Done():
				return
			case <-s.clk.After(100 * time.Millisecond):
			}
			continue
		}
		if n == timerBatch {
			continue // more are due right now
		}
		wait := timerMaxSleep
		if next, ok, err := s.shards[shard].NextTimer(ctx); err == nil && ok {
			if d := next.Sub(s.clk.Now()); d < wait {
				wait = max(d, 0)
			}
		}
		if wait <= 0 {
			continue
		}
		select {
		case <-ctx.Done():
			return
		case <-s.timerWake[shard]:
		case <-s.clk.After(wait):
		}
	}
}
