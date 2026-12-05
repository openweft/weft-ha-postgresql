package config

import (
	"fmt"
	"time"
)

// ValidateTiming checks the etcd lease TTL against the reconcile interval.
//
// Each node announces its WAL position once per reconcile period, and the
// failover gate trusts those announcements. After a clean crash of the primary
// its leader key expires one TTL later; a standby that acknowledged a commit
// just before the crash must announce the resulting position before that key
// disappears, which takes up to one period to read plus one to publish. So the
// TTL must exceed two periods, otherwise a candidate can see "no leader" while
// a member still holds a position that was never announced.
func ValidateTiming(sessionTTLSec int, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("reconcile-interval must be positive, got %s", interval)
	}
	ttl := time.Duration(sessionTTLSec) * time.Second
	if ttl <= 2*interval {
		return fmt.Errorf("etcd-session-ttl (%s) must be greater than twice the reconcile-interval (%s)", ttl, 2*interval)
	}
	return nil
}
