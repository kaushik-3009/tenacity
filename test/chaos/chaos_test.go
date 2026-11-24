// Package chaos runs the crash harness end to end as part of the test suite.
// It builds cmd/chaos, which spawns and kills real worker processes.
package chaos

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"
)

type report struct {
	Pass      bool     `json:"pass"`
	Failures  []string `json:"failures"`
	Workflows struct {
		Completed, Lost int
	} `json:"workflows"`
	Kills struct {
		External  int `json:"external"`
		SelfCrash int `json:"self_crash"`
	} `json:"kills"`
	Effects struct {
		DedupHits        int      `json:"dedup_hits"`
		DuplicateEffects []string `json:"duplicate_effects"`
	} `json:"effects"`
	Orphans struct {
		Total int `json:"total"`
	} `json:"orphans"`
}

func build(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "chaos")
	if runtime.GOOS == "windows" {
		bin += ".exe"
	}
	cmd := exec.Command("go", "build", "-o", bin, "github.com/kaushik-3009/tenacity/cmd/chaos")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	return bin
}

func run(t *testing.T, bin string, args ...string) (report, int) {
	t.Helper()
	dir := t.TempDir()
	out := filepath.Join(dir, "r.json")
	cmd := exec.Command(bin, append([]string{"-dir", dir, "-out", out, "-timeout", "2m"}, args...)...)
	stdout, err := cmd.CombinedOutput()
	code := 0
	if ee, ok := err.(*exec.ExitError); ok {
		code = ee.ExitCode()
	} else if err != nil {
		t.Fatalf("run: %v\n%s", err, stdout)
	}
	b, rerr := os.ReadFile(out)
	if rerr != nil {
		t.Fatalf("no report (%v); output:\n%s", rerr, stdout)
	}
	var r report
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatal(err)
	}
	t.Logf("exit=%d\n%s", code, stdout)
	return r, code
}

func TestChaosPassesAndNegativeControlFails(t *testing.T) {
	if testing.Short() {
		t.Skip("spawns processes; skipped with -short")
	}
	bin := build(t)

	r, code := run(t, bin, "-workflows", "30", "-workers", "3", "-kill-every", "500ms", "-seed", "11", "-p-after", "0.05",
		"-server-kill-every", "1500ms", "-sleep-max", "1s", "-approval-timeout", "30s")
	if code != 0 || !r.Pass || r.Workflows.Completed != 30 || len(r.Effects.DuplicateEffects) != 0 {
		t.Fatalf("chaos run failed: code=%d report=%+v", code, r)
	}
	if r.Kills.External+r.Kills.SelfCrash == 0 || r.Orphans.Total == 0 {
		t.Fatalf("no faults were injected; the run proves nothing: %+v", r)
	}

	// Negative control: same faults, effector ignores keys. Crashing after
	// most activities guarantees retried effects, so duplicates MUST appear.
	r, code = run(t, bin, "-workflows", "30", "-workers", "3", "-kill-every", "0", "-seed", "11", "-p-after", "0.3", "-no-dedup")
	if code != 1 || r.Pass || len(r.Effects.DuplicateEffects) == 0 {
		t.Fatalf("negative control did not detect duplicates: code=%d report=%+v", code, r)
	}
}
