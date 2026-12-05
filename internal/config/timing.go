package config

import (
	"fmt"
	"math"
	"time"
)

// ValidateTiming checks the etcd lease TTL against the reconcile interval.
//
// Each node announces its WAL position once per reconcile period, and the
// failover gate trusts those announcements. After a clean crash of the primary
// its leader key expires one TTL later; a standby that acknowledged a commit
// just before the crash must announce the resulting position before that key
// disappears. After fencing, a candidate waits for two further announcements
// from every synchronous member (the first may carry a position read before
// the fence, the second cannot), which takes up to three periods. So the TTL
// must exceed three periods, otherwise a candidate can see "no leader" while a
// member still holds a position that was never announced.
func ValidateTiming(sessionTTLSec int, interval time.Duration) error {
	if interval <= 0 {
		return fmt.Errorf("reconcile-interval must be positive, got %s", interval)
	}
	if interval > math.MaxInt64/3 {
		return fmt.Errorf("reconcile-interval %s is too large", interval)
	}
	if sessionTTLSec < 0 || int64(sessionTTLSec) > math.MaxInt64/int64(time.Second) {
		return fmt.Errorf("etcd-session-ttl %d is out of range", sessionTTLSec)
	}
	ttl := time.Duration(sessionTTLSec) * time.Second
	if ttl <= 3*interval {
		return fmt.Errorf("etcd-session-ttl (%s) must be greater than three times the reconcile-interval (%s)", ttl, 3*interval)
	}
	return nil
}
