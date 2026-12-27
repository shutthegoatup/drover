// Package cron reads cron expressions and works out when they next fire.
package cron

import (
	"fmt"
	"math/bits"
	"strconv"
	"strings"
	"time"

	"github.com/shutthegoatup/drover/internal/invalid"
)

// Expr is a parsed cron expression: five fields, or six with seconds first.
type Expr struct {
	second, minute, hour, dom, month, dow uint64
	domAny, dowAny                        bool
}

var cronMacros = map[string]string{
	"@yearly":   "0 0 1 1 *",
	"@annually": "0 0 1 1 *",
	"@monthly":  "0 0 1 * *",
	"@weekly":   "0 0 * * 0",
	"@daily":    "0 0 * * *",
	"@midnight": "0 0 * * *",
	"@hourly":   "0 * * * *",
}

var (
	monthNames = map[string]int{"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
		"jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12}
	dayNames = map[string]int{"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6}
)

func Parse(expression string) (*Expr, error) {
	if macro, ok := cronMacros[strings.ToLower(strings.TrimSpace(expression))]; ok {
		expression = macro
	}
	fields := strings.Fields(expression)
	switch len(fields) {
	case 5:
		fields = append([]string{"0"}, fields...)
	case 6:
	default:
		return nil, invalid.Errorf("drover: cron %q: want 5 or 6 fields", expression)
	}
	var c Expr
	specs := []struct {
		into     *uint64
		min, max int
		names    map[string]int
	}{
		{&c.second, 0, 59, nil},
		{&c.minute, 0, 59, nil},
		{&c.hour, 0, 23, nil},
		{&c.dom, 1, 31, nil},
		{&c.month, 1, 12, monthNames},
		{&c.dow, 0, 7, dayNames},
	}
	for i, s := range specs {
		set, err := parseField(fields[i], s.min, s.max, s.names)
		if err != nil {
			return nil, invalid.Errorf("drover: cron %q: %w", expression, err)
		}
		*s.into = set
	}
	if c.dow&(1<<7) != 0 {
		c.dow |= 1
	}
	c.domAny = isWildcard(fields[3])
	c.dowAny = isWildcard(fields[5])
	return &c, nil
}

func isWildcard(field string) bool { return field == "*" || field == "?" }

func parseField(raw string, min, max int, names map[string]int) (uint64, error) {
	var set uint64
	for part := range strings.SplitSeq(raw, ",") {
		span, stepText, stepped := strings.Cut(part, "/")
		step := 1
		if stepped {
			n, err := parseValue(stepText, nil)
			if err != nil || n < 1 {
				return 0, fmt.Errorf("invalid step in %q", part)
			}
			step = n
		}
		lo, hi := min, max
		switch {
		case isWildcard(span):
		case strings.Contains(span, "-"):
			a, b, _ := strings.Cut(span, "-")
			var err error
			if lo, err = parseValue(a, names); err != nil {
				return 0, fmt.Errorf("invalid range %q", part)
			}
			if hi, err = parseValue(b, names); err != nil {
				return 0, fmt.Errorf("invalid range %q", part)
			}
		default:
			n, err := parseValue(span, names)
			if err != nil {
				return 0, fmt.Errorf("invalid value %q", part)
			}
			lo, hi = n, n
			if stepped {
				hi = max
			}
		}
		if lo < min || hi > max || lo > hi {
			return 0, fmt.Errorf("%q is out of range %d-%d", part, min, max)
		}
		for v := lo; v <= hi; v += step {
			set |= 1 << v
		}
	}
	return set, nil
}

func parseValue(s string, names map[string]int) (int, error) {
	if n, ok := names[strings.ToLower(s)]; ok {
		return n, nil
	}
	if strings.Trim(s, "0123456789") != "" {
		return 0, fmt.Errorf("%q is not a number", s)
	}
	return strconv.Atoi(s)
}

func has(set uint64, v int) bool { return set&(1<<v) != 0 }

// nextIn returns the lowest value in set that is at least v, or -1.
func nextIn(set uint64, v int) int {
	rest := set >> v << v
	if rest == 0 {
		return -1
	}
	return bits.TrailingZeros64(rest)
}

func (c *Expr) dayMatches(y int, m time.Month, d int) bool {
	dom := has(c.dom, d)
	dow := has(c.dow, int(time.Date(y, m, d, 0, 0, 0, 0, time.UTC).Weekday()))
	switch {
	case !c.domAny && !c.dowAny:
		return dom || dow
	case !c.domAny:
		return dom
	case !c.dowAny:
		return dow
	}
	return true
}

func (c *Expr) everyHour() bool { return c.hour == 1<<24-1 }

// Next returns the first time after ref that the expression names, read in loc. A time that
// clocks skip runs as soon as they resume, and a time they repeat runs once, except that an
// expression for every hour runs in both copies of a repeated hour.
func (c *Expr) Next(ref time.Time, loc *time.Location) (time.Time, error) {
	limit := ref.AddDate(9, 0, 0)
	var t time.Time
	if c.everyHour() {
		t = c.nextElapsed(ref, loc, limit)
	} else {
		t = c.nextWallClock(ref, loc, limit)
	}
	if t.IsZero() {
		return t, fmt.Errorf("no time before %s", limit.UTC().Format(time.RFC3339))
	}
	return t, nil
}

// nextElapsed walks forward in elapsed time, so it passes through a repeated hour twice.
func (c *Expr) nextElapsed(ref time.Time, loc *time.Location, limit time.Time) time.Time {
	t := ref.In(loc).Truncate(time.Second).Add(time.Second)
	for t.Before(limit) {
		y, m, d := t.Date()
		switch {
		case !has(c.month, int(m)):
			t = wallClock(y, m+1, 1, 0, 0, 0, loc)
		case !c.dayMatches(y, m, d):
			t = wallClock(y, m, d+1, 0, 0, 0, loc)
		case !has(c.minute, t.Minute()):
			t = t.Add(time.Duration(60-t.Second()) * time.Second)
		case !has(c.second, t.Second()):
			t = t.Add(time.Second)
		default:
			return t
		}
	}
	return time.Time{}
}

// nextWallClock searches the calendar, so each wall-clock time is a candidate once.
func (c *Expr) nextWallClock(ref time.Time, loc *time.Location, limit time.Time) time.Time {
	start := ref.In(loc)
	y, m, d := start.Date()
	hh, mm, ss := start.Clock()
	for {
		if time.Date(y, m, d, 0, 0, 0, 0, loc).After(limit) {
			return time.Time{}
		}
		if has(c.month, int(m)) && c.dayMatches(y, m, d) {
			for h := nextIn(c.hour, hh); h >= 0; h = nextIn(c.hour, h+1) {
				firstMinute := 0
				if h == hh {
					firstMinute = mm
				}
				for mi := nextIn(c.minute, firstMinute); mi >= 0; mi = nextIn(c.minute, mi+1) {
					firstSecond := 0
					if h == hh && mi == mm {
						firstSecond = ss
					}
					for s := nextIn(c.second, firstSecond); s >= 0; s = nextIn(c.second, s+1) {
						if t := wallClock(y, m, d, h, mi, s, loc); t.After(ref) {
							return t
						}
					}
				}
			}
		}
		y, m, d = time.Date(y, m, d+1, 0, 0, 0, 0, time.UTC).Date()
		hh, mm, ss = 0, 0, 0
	}
}

// wallClock is time.Date, except that a time clocks skip moves forward by the length of the
// skip and a time they repeat is its first instant. time.Date settles both by the offset
// it guesses, which differs on either side of UTC.
func wallClock(y int, m time.Month, d, h, mi, s int, loc *time.Location) time.Time {
	t := time.Date(y, m, d, h, mi, s, 0, loc)
	wall := time.Date(y, m, d, h, mi, s, 0, time.UTC)
	start, _ := t.ZoneBounds()
	if wallOf(t).Equal(wall) {
		if start.IsZero() {
			return t
		}
		_, prev := start.Add(-time.Second).Zone()
		if earlier := wall.Add(-time.Duration(prev) * time.Second); earlier.Before(t) && wallOf(earlier.In(loc)).Equal(wall) {
			return earlier
		}
		return t
	}
	// Read the skipped time with the offset in force before the skip.
	before := t
	if wallOf(t).After(wall) {
		before = start.Add(-time.Second)
	}
	_, offset := before.Zone()
	return wall.Add(-time.Duration(offset) * time.Second)
}

// wallOf returns t's wall-clock time as the same reading in UTC.
func wallOf(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), 0, time.UTC)
}
