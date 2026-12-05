package config

import (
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
		{"defaults", 15, 5 * time.Second, true},
		{"just above twice", 11, 5 * time.Second, true},
		{"exactly twice", 10, 5 * time.Second, false},
		{"below twice", 9, 5 * time.Second, false},
		{"ttl equals interval", 5, 5 * time.Second, false},
		{"zero ttl", 0, 5 * time.Second, false},
		{"negative ttl", -3, time.Second, false},
		{"zero interval", 15, 0, false},
		{"negative interval", 15, -time.Second, false},
		{"sub-second interval", 2, 900 * time.Millisecond, true},
		{"sub-second interval too long", 1, 500 * time.Millisecond, false},
	} {
		err := ValidateTiming(tc.ttl, tc.interval)
		if (err == nil) != tc.ok {
			t.Errorf("%s: ValidateTiming(%d, %s) = %v, want ok=%v", tc.name, tc.ttl, tc.interval, err, tc.ok)
		}
	}
}
