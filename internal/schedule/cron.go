// Package schedule computes when a schedule fires (ADR-0030): five-field
// cron expressions in UTC, or fixed intervals.
package schedule

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/kaushik-3009/tenacity/api"
)

// Cron is a parsed five-field cron expression: minute, hour, day of month,
// month, day of week. Each field is "*", a number, a range "a-b", a step
// "*/n" or "a-b/n", or a comma-separated list of those. Day of week is 0-6
// from Sunday (7 is also Sunday). As in Vixie cron, when both day fields are
// restricted a time matches if either matches. The macros @hourly, @daily,
// @weekly, @monthly and @yearly are accepted. Times are UTC.
type Cron struct {
	min, hour, dom, month, dow uint64 // bit i set: value i matches
	domStar, dowStar           bool
}

var macros = map[string]string{
	"@hourly":   "0 * * * *",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@weekly":   "0 0 * * 0",
	"@monthly":  "0 0 1 * *",
	"@yearly":   "0 0 1 1 *",
	"@annually": "0 0 1 1 *",
}

// ParseCron parses a cron expression.
func ParseCron(expr string) (*Cron, error) {
	expr = strings.TrimSpace(expr)
	if m, ok := macros[strings.ToLower(expr)]; ok {
		expr = m
	}
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron %q: want 5 fields (minute hour day-of-month month day-of-week), got %d", expr, len(fields))
	}
	c := &Cron{}
	var err error
	if c.min, err = parseField(fields[0], 0, 59); err != nil {
		return nil, fmt.Errorf("cron %q: minute: %w", expr, err)
	}
	if c.hour, err = parseField(fields[1], 0, 23); err != nil {
		return nil, fmt.Errorf("cron %q: hour: %w", expr, err)
	}
	if c.dom, err = parseField(fields[2], 1, 31); err != nil {
		return nil, fmt.Errorf("cron %q: day of month: %w", expr, err)
	}
	if c.month, err = parseField(fields[3], 1, 12); err != nil {
		return nil, fmt.Errorf("cron %q: month: %w", expr, err)
	}
	if c.dow, err = parseField(fields[4], 0, 7); err != nil {
		return nil, fmt.Errorf("cron %q: day of week: %w", expr, err)
	}
	if c.dow&(1<<7) != 0 {
		c.dow |= 1 // 7 is Sunday too
	}
	c.domStar = strings.HasPrefix(fields[2], "*")
	c.dowStar = strings.HasPrefix(fields[4], "*")
	return c, nil
}

func parseField(f string, lo, hi int) (uint64, error) {
	var bits uint64
	for _, part := range strings.Split(f, ",") {
		rng, step := part, 1
		if i := strings.IndexByte(part, '/'); i >= 0 {
			n, err := strconv.Atoi(part[i+1:])
			if err != nil || n < 1 {
				return 0, fmt.Errorf("bad step in %q", part)
			}
			rng, step = part[:i], n
		}
		a, b := lo, hi
		switch {
		case rng == "*":
		case strings.Contains(rng, "-"):
			x, y, _ := strings.Cut(rng, "-")
			var err1, err2 error
			a, err1 = strconv.Atoi(x)
			b, err2 = strconv.Atoi(y)
			if err1 != nil || err2 != nil {
				return 0, fmt.Errorf("bad range %q", rng)
			}
		default:
			n, err := strconv.Atoi(rng)
			if err != nil {
				return 0, fmt.Errorf("bad value %q", rng)
			}
			a, b = n, n
			if step > 1 { // "5/15" means 5-hi/15
				b = hi
			}
		}
		if a < lo || b > hi || a > b {
			return 0, fmt.Errorf("%q out of range %d-%d", rng, lo, hi)
		}
		for v := a; v <= b; v += step {
			bits |= 1 << uint(v)
		}
	}
	return bits, nil
}

func has(bits uint64, v int) bool { return bits&(1<<uint(v)) != 0 }

func (c *Cron) dayMatches(t time.Time) bool {
	dom, dow := has(c.dom, t.Day()), has(c.dow, int(t.Weekday()))
	switch {
	case c.domStar && c.dowStar:
		return true
	case c.domStar:
		return dow
	case c.dowStar:
		return dom
	}
	return dom || dow
}

// Next returns the first matching minute strictly after t, in UTC.
func (c *Cron) Next(t time.Time) (time.Time, error) {
	t = t.UTC().Truncate(time.Minute).Add(time.Minute)
	limit := t.AddDate(5, 0, 0)
	for t.Before(limit) {
		if !has(c.month, int(t.Month())) {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !c.dayMatches(t) {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !has(c.hour, t.Hour()) {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, time.UTC)
			continue
		}
		if !has(c.min, t.Minute()) {
			t = t.Add(time.Minute)
			continue
		}
		return t, nil
	}
	return time.Time{}, errors.New("cron expression never matches within 5 years")
}

// MinEvery is the shortest interval a schedule may use.
const MinEvery = time.Second

// Validate checks a spec: exactly one of Cron and Every, a parseable
// expression, an interval of at least MinEvery.
func Validate(s api.ScheduleSpec) error {
	switch {
	case s.Cron != "" && s.Every != 0:
		return errors.New("set either cron or every, not both")
	case s.Cron != "":
		c, err := ParseCron(s.Cron)
		if err != nil {
			return err
		}
		_, err = c.Next(time.Unix(0, 0))
		return err
	case s.Every != 0:
		if s.Every < MinEvery {
			return fmt.Errorf("every must be at least %v", MinEvery)
		}
		return nil
	}
	return errors.New("a schedule needs cron or every")
}

// Next is the spec's first fire time strictly after t. Interval fires are
// aligned with time.Truncate (an interval that divides a day lands on the
// same clock times every day), so restarts never shift them.
func Next(s api.ScheduleSpec, t time.Time) (time.Time, error) {
	if s.Cron != "" {
		c, err := ParseCron(s.Cron)
		if err != nil {
			return time.Time{}, err
		}
		return c.Next(t)
	}
	if s.Every < MinEvery {
		return time.Time{}, fmt.Errorf("every must be at least %v", MinEvery)
	}
	return t.UTC().Truncate(s.Every).Add(s.Every), nil
}
