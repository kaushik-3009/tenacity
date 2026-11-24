package workflow

import (
	"encoding/json"
	"fmt"

	"github.com/kaushik-3009/tenacity/api"
)

// DefaultVersion is what GetVersion returns for a run that passed the change
// point before the change existed: its history has no marker for it.
const DefaultVersion = -1

// versionMarkerPrefix namespaces GetVersion markers among MarkerRecorded events.
const versionMarkerPrefix = "version/"

// VersionMarker returns the marker name GetVersion records for changeID.
func VersionMarker(changeID string) string { return versionMarkerPrefix + changeID }

// VersionOf returns the change ID and version a MarkerRecorded event holds,
// or ok=false if it is not a GetVersion marker.
func VersionOf(ev api.Event) (changeID string, version int, ok bool) {
	if ev.Type != api.EventMarkerRecorded || len(ev.MarkerName) <= len(versionMarkerPrefix) ||
		ev.MarkerName[:len(versionMarkerPrefix)] != versionMarkerPrefix {
		return "", 0, false
	}
	var v struct {
		Version int `json:"version"`
	}
	if json.Unmarshal(ev.Input, &v) != nil {
		return "", 0, false
	}
	return ev.MarkerName[len(versionMarkerPrefix):], v.Version, true
}

// VersionError means a run's recorded version for a change is outside what
// the code still supports. The workflow task fails and is retried; the run
// waits until a worker with code that supports the version picks it up.
type VersionError struct {
	ChangeID          string
	Version, Min, Max int
	RunID             string
}

func (e *VersionError) Error() string {
	v := fmt.Sprint(e.Version)
	if e.Version == DefaultVersion {
		v = "DefaultVersion (the run started before the change)"
	}
	return fmt.Sprintf("run %s: change %q is at version %s, but this code supports %d..%d; "+
		"keep the old branch until no running run needs it (tenacity replay -check -status RUNNING)",
		e.RunID, e.ChangeID, v, e.Min, e.Max)
}

// GetVersion lets a workflow change its code while runs that started on the
// old code keep replaying it (ADR-0027).
//
// Wrap the change in a branch on the returned version:
//
//	v := workflow.GetVersion(ctx, "add-review-step", workflow.DefaultVersion, 1)
//	if v == 1 {
//	    workflow.ExecuteActivity(ctx, "Review", draft).Get(ctx, &draft)
//	}
//
// A run that reaches this call for the first time records maxSupported in
// its history and gets it back on every replay. A run whose history passed
// this point without the call (it started on the old code) gets
// DefaultVersion. Later, when no running run still needs an old branch,
// raise minSupported and delete that branch. Calling GetVersion again with
// the same changeID returns the same version without recording anything.
//
// If the run's version is outside [minSupported, maxSupported], the
// workflow task fails with a *VersionError and the run waits, unchanged,
// for code that supports it.
func GetVersion(ctx Context, changeID string, minSupported, maxSupported int) int {
	e := ctx.impl().env
	if minSupported > maxSupported {
		panic(fmt.Sprintf("workflow.GetVersion(%q): minSupported %d > maxSupported %d", changeID, minSupported, maxSupported))
	}
	v, ok := e.versions[changeID]
	if !ok {
		recorded, inHistory := e.markers[VersionMarker(changeID)]
		switch {
		case inHistory:
			// Recorded when this call first ran; issuing it again lets the
			// replay matcher check that it comes at the same point.
			v = recorded
			e.issueVersionMarker(changeID, v)
		case e.replaying:
			// This recorded task ran without the call: old code.
			v = DefaultVersion
		default:
			v = maxSupported
			e.issueVersionMarker(changeID, v)
		}
		e.versions[changeID] = v
	}
	if v < minSupported || v > maxSupported {
		panic(&VersionError{ChangeID: changeID, Version: v, Min: minSupported, Max: maxSupported, RunID: e.info.RunID})
	}
	return v
}

func (e *env) issueVersionMarker(changeID string, v int) {
	raw, _ := json.Marshal(struct {
		Version int `json:"version"`
	}{v})
	e.issue(api.Command{Type: api.CommandRecordMarker, MarkerName: VersionMarker(changeID), Input: raw})
}

func (e *env) versionsCopy() map[string]int {
	if len(e.versions) == 0 {
		return nil
	}
	out := make(map[string]int, len(e.versions))
	for k, v := range e.versions {
		out[k] = v
	}
	return out
}
