package schedule

import (
	"testing"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

func at(s string) time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return t
}

func TestCronNext(t *testing.T) {
	for _, tc := range []struct{ expr, from, want string }{
		{"* * * * *", "2026-11-25T10:00:00Z", "2026-11-25T10:01:00Z"},
		{"* * * * *", "2026-11-25T10:00:30Z", "2026-11-25T10:01:00Z"},
		{"*/15 * * * *", "2026-11-25T10:07:00Z", "2026-11-25T10:15:00Z"},
		{"0 9 * * *", "2026-11-25T10:00:00Z", "2026-11-26T09:00:00Z"},
		{"30 2 1 * *", "2026-11-25T00:00:00Z", "2026-12-01T02:30:00Z"},
		{"0 0 * * 1-5", "2026-11-27T12:00:00Z", "2026-11-30T00:00:00Z"}, // Fri -> Mon
		{"0 0 * * 7", "2026-11-25T00:00:00Z", "2026-11-29T00:00:00Z"},   // 7 is Sunday
		{"0 0 29 2 *", "2026-03-01T00:00:00Z", "2028-02-29T00:00:00Z"},  // leap day
		{"0 12 13 * 5", "2026-11-25T00:00:00Z", "2026-11-27T12:00:00Z"}, // dom OR dow
		{"5,10-12 * * * *", "2026-11-25T10:10:00Z", "2026-11-25T10:11:00Z"},
		{"5/20 * * * *", "2026-11-25T10:06:00Z", "2026-11-25T10:25:00Z"},
		{"@daily", "2026-12-31T23:59:00Z", "2027-01-01T00:00:00Z"},
		{"@hourly", "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z"},
	} {
		c, err := ParseCron(tc.expr)
		if err != nil {
			t.Fatalf("%s: %v", tc.expr, err)
		}
		got, err := c.Next(at(tc.from))
		if err != nil || !got.Equal(at(tc.want)) {
			t.Errorf("%q after %s = %v, %v; want %s", tc.expr, tc.from, got, err, tc.want)
		}
	}
}

func TestCronRejects(t *testing.T) {
	for _, expr := range []string{"", "* * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *",
		"* * * * 8", "*/0 * * * *", "5-1 * * * *", "a * * * *", "* * * * * *"} {
		if _, err := ParseCron(expr); err == nil {
			t.Errorf("%q parsed", expr)
		}
	}
	if err := Validate(api.ScheduleSpec{Cron: "0 0 31 2 *"}); err == nil {
		t.Error("Feb 31 validated")
	}
}

func TestSpecs(t *testing.T) {
	if err := Validate(api.ScheduleSpec{}); err == nil {
		t.Error("empty spec validated")
	}
	if err := Validate(api.ScheduleSpec{Cron: "* * * * *", Every: time.Minute}); err == nil {
		t.Error("both set validated")
	}
	if err := Validate(api.ScheduleSpec{Every: time.Millisecond}); err == nil {
		t.Error("1ms validated")
	}
	got, err := Next(api.ScheduleSpec{Every: 10 * time.Second}, at("2026-11-25T10:00:07Z"))
	if err != nil || !got.Equal(at("2026-11-25T10:00:10Z")) {
		t.Errorf("every 10s = %v, %v", got, err)
	}
	got, _ = Next(api.ScheduleSpec{Every: 10 * time.Second}, at("2026-11-25T10:00:10Z"))
	if !got.Equal(at("2026-11-25T10:00:20Z")) {
		t.Errorf("every 10s from a fire time = %v", got)
	}
}
