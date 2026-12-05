package config

import (
	"math"
	"testing"
	"time"
)

func TestValidateTiming(t *testing.T) {
	for _, tc := range []struct {
		name     string
		ttl      int
		interval time.Duration
		ok       bool
	}{
		{"defaults", 20, 5 * time.Second, true},
		{"just above three times", 16, 5 * time.Second, true},
		{"exactly three times", 15, 5 * time.Second, false},
		{"twice is no longer enough", 11, 5 * time.Second, false},
		{"below twice", 9, 5 * time.Second, false},
		{"ttl equals interval", 5, 5 * time.Second, false},
		{"zero ttl", 0, 5 * time.Second, false},
		{"negative ttl", -3, time.Second, false},
		{"zero interval", 15, 0, false},
		{"negative interval", 15, -time.Second, false},
		{"sub-second interval", 2, 600 * time.Millisecond, true},
		{"sub-second interval too long", 1, 400 * time.Millisecond, false},
		// 3 x interval would wrap to a small negative number and pass.
		{"interval overflows when tripled", math.MaxInt32, math.MaxInt64/3 + 1, false},
		{"interval at the guard", math.MaxInt32, math.MaxInt64 / 3, false},
		{"ttl seconds overflow", math.MaxInt, time.Second, false},
	} {
		err := ValidateTiming(tc.ttl, tc.interval)
		if (err == nil) != tc.ok {
			t.Errorf("%s: ValidateTiming(%d, %s) = %v, want ok=%v", tc.name, tc.ttl, tc.interval, err, tc.ok)
		}
	}
}

// seconds * 1e9 wraps modulo 2^64 to +0.29 s here: positive, so only the range
// guard refuses it (the comparison against 3 x interval would pass).
func TestValidateTiming_WrappedTTLIsRefused(t *testing.T) {
	wrapping := int64(18446744074)
	if int64(int(wrapping)) != wrapping {
		t.Skip("int is 32 bits")
	}
	if err := ValidateTiming(int(wrapping), time.Nanosecond); err == nil {
		t.Fatal("a ttl in seconds that overflows time.Duration must be refused")
	}
}
