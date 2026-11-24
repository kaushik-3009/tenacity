package workflow

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/kaushik-3009/tenacity/api"
)

func (h *hb) marker(changeID string, v int) *hb {
	return h.add(api.Event{Type: api.EventMarkerRecorded, MarkerName: VersionMarker(changeID),
		Input: json.RawMessage(fmt.Sprintf(`{"version":%d}`, v))})
}

// reviewWF is seqWF after a change: a Review step between Greet and Shout,
// guarded by GetVersion. minV and maxV are the supported range.
func reviewWF(minV, maxV int, got *[]int) Func {
	return func(ctx Context, raw json.RawMessage) (any, error) {
		var name string
		_ = json.Unmarshal(raw, &name)
		var g, s string
		if err := ExecuteActivity(ctx, "Greet", name).Get(ctx, &g); err != nil {
			return nil, err
		}
		v := GetVersion(ctx, "review", minV, maxV)
		if got != nil {
			*got = append(*got, v)
		}
		if v >= 1 {
			if err := ExecuteActivity(ctx, "Review", g).Get(ctx, &g); err != nil {
				return nil, err
			}
		}
		if err := ExecuteActivity(ctx, "Shout", g).Get(ctx, &s); err != nil {
			return nil, err
		}
		return s, nil
	}
}

// oldHistory is a run of seqWF (before the change) that has scheduled Shout.
func oldHistory() *hb {
	return (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`).
		wtc(4).sched(2, "Shout", `"Hello bob"`)
}

func TestGetVersionOldRunKeepsOldBranch(t *testing.T) {
	var got []int
	res := mustReplay(t, reviewWF(DefaultVersion, 1, &got), oldHistory())
	if len(res.Commands) != 0 {
		t.Fatalf("commands = %+v, want none (Shout is already scheduled)", res.Commands)
	}
	if len(got) != 1 || got[0] != DefaultVersion {
		t.Fatalf("versions = %v, want [DefaultVersion]", got)
	}
	// And it completes on the old branch.
	h := oldHistory()
	h.done(2, `"HELLO BOB!"`)
	res = mustReplay(t, reviewWF(DefaultVersion, 1, nil), h)
	if len(res.Commands) != 1 || res.Commands[0].Type != api.CommandCompleteWorkflow {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

func TestGetVersionNewRunRecordsMax(t *testing.T) {
	var got []int
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`)
	res := mustReplay(t, reviewWF(DefaultVersion, 1, &got), h)
	if len(res.Commands) != 2 || res.Commands[0].Type != api.CommandRecordMarker ||
		res.Commands[0].MarkerName != "version/review" || string(res.Commands[0].Input) != `{"version":1}` ||
		res.Commands[1].ActivityName != "Review" {
		t.Fatalf("commands = %+v", res.Commands)
	}
	if len(got) != 1 || got[0] != 1 {
		t.Fatalf("versions = %v", got)
	}
}

// newHistory is a run that recorded version v of "review".
func newHistory(v int) *hb {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`).wtc(4).marker("review", v)
	if v >= 1 {
		h.sched(2, "Review", `"Hello bob"`)
	} else {
		h.sched(2, "Shout", `"Hello bob"`)
	}
	return h
}

func TestGetVersionReplaysRecordedVersion(t *testing.T) {
	var got []int
	res := mustReplay(t, reviewWF(DefaultVersion, 1, &got), newHistory(1))
	if len(res.Commands) != 0 || len(got) != 1 || got[0] != 1 {
		t.Fatalf("commands = %+v, versions = %v", res.Commands, got)
	}
	// Code that later supports version 2 still replays version 1 as 1.
	got = nil
	res = mustReplay(t, reviewWF(DefaultVersion, 2, &got), newHistory(1))
	if len(res.Commands) != 0 || got[0] != 1 {
		t.Fatalf("with max 2: commands = %+v, versions = %v", res.Commands, got)
	}
}

func TestGetVersionUnsupportedVersionFailsTask(t *testing.T) {
	for name, tc := range map[string]struct {
		h        *hb
		min, max int
		want     int
	}{
		"old run after the old branch was removed": {oldHistory(), 1, 1, DefaultVersion},
		"run from newer code":                      {newHistory(2), DefaultVersion, 1, 2},
	} {
		_, err := Replay(reviewWF(tc.min, tc.max, nil), info, tc.h.evs)
		var ve *VersionError
		if !errors.As(err, &ve) {
			t.Fatalf("%s: err = %v, want *VersionError", name, err)
		}
		if ve.ChangeID != "review" || ve.Version != tc.want || ve.Min != tc.min || ve.Max != tc.max {
			t.Fatalf("%s: %+v", name, ve)
		}
	}
}

func TestGetVersionRemovedCallIsNonDeterminism(t *testing.T) {
	// The marker is in history but the code no longer calls GetVersion.
	_, err := Replay(seqWF, info, newHistory(DefaultVersion).evs)
	nd := asND(t, err)
	if nd.Reason != "command type differs" && nd.Reason != "history has a command the replayed code did not issue" {
		t.Fatalf("reason = %q", nd.Reason)
	}
}

func TestGetVersionMovedCallIsNonDeterminism(t *testing.T) {
	// History recorded the marker after Greet completed; code that now asks
	// before scheduling Greet must not silently reuse it.
	moved := func(ctx Context, raw json.RawMessage) (any, error) {
		_ = GetVersion(ctx, "review", DefaultVersion, 1)
		return seqWF(ctx, raw)
	}
	_, err := Replay(moved, info, newHistory(1).evs)
	asND(t, err)
}

func TestGetVersionSameChangeTwiceRecordsOnce(t *testing.T) {
	twice := func(ctx Context, _ json.RawMessage) (any, error) {
		a := GetVersion(ctx, "x", DefaultVersion, 3)
		b := GetVersion(ctx, "x", DefaultVersion, 3)
		return []int{a, b}, nil
	}
	res := mustReplay(t, twice, (&hb{}).started(`null`))
	if len(res.Commands) != 2 || res.Commands[0].Type != api.CommandRecordMarker ||
		res.Commands[1].Type != api.CommandCompleteWorkflow || string(res.Commands[1].Result) != `[3,3]` {
		t.Fatalf("commands = %+v", res.Commands)
	}
}

// TestGetVersionStickyExecution checks the cached path (ADR-0023): Continue
// matches the marker the execution issued.
func TestGetVersionStickyExecution(t *testing.T) {
	h := (&hb{}).started(`"bob"`).wtc(1).sched(1, "Greet", `"bob"`).done(1, `"Hello bob"`)
	x, res, err := Start(reviewWF(DefaultVersion, 1, nil), info, h.evs, ReplayOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer x.Close()
	if len(res.Commands) != 2 {
		t.Fatalf("commands = %+v", res.Commands)
	}
	full := newHistory(1)
	full.done(2, `"Hello bob, reviewed"`)
	tail := full.evs[x.LastEventID():]
	res, err = x.Continue(tail, ReplayOptions{})
	if err != nil {
		t.Fatalf("continue: %v", err)
	}
	if len(res.Commands) != 1 || res.Commands[0].ActivityName != "Shout" {
		t.Fatalf("commands = %+v", res.Commands)
	}
	// A full replay of the same history agrees with the cached execution.
	full.wtc(full.last()).sched(3, "Shout", `"Hello bob, reviewed"`)
	if _, err := Replay(reviewWF(DefaultVersion, 1, nil), info, full.evs); err != nil {
		t.Fatalf("full replay: %v", err)
	}
}

func TestVersionOf(t *testing.T) {
	ev := (&hb{}).marker("a/b", 4).evs[0]
	if id, v, ok := VersionOf(ev); !ok || id != "a/b" || v != 4 {
		t.Fatalf("VersionOf = %q %d %v", id, v, ok)
	}
	other := api.Event{Type: api.EventMarkerRecorded, MarkerName: "side-effect/1", Input: json.RawMessage(`1`)}
	if _, _, ok := VersionOf(other); ok {
		t.Fatal("non-version marker accepted")
	}
}
