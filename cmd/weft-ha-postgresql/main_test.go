package main

import (
	"bytes"
	"context"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/config"
)

// The agent refuses, before it starts anything, an etcd session TTL that is not
// above three times the reconcile interval. Without the check the agent would
// run forever, so the command runs under a deadline and a missing refusal
// fails in seconds instead of hanging the suite.
func TestAgentRefusesTTLNotAboveThreeIntervals(t *testing.T) {
	for _, ttl := range []string{"10", "15"} { // 15 = exactly 3 x 5s: not above
		root := rootCmd()
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		root.SetArgs([]string{
			"agent",
			"--node-name", "n1", "--cluster-name", "c", "--dc", "dc1",
			"--etcd", "127.0.0.1:1", "--postgres-uri", "postgres://x@127.0.0.1:1/db",
			"--etcd-session-ttl", ttl, "--reconcile-interval", "5s",
		})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan error, 1)
		go func() { done <- root.ExecuteContext(ctx) }()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "etcd-session-ttl") {
				t.Errorf("ttl %s: err = %v, want a refusal naming etcd-session-ttl", ttl, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("ttl %s: the agent started instead of refusing the timing", ttl)
		}
		cancel()
	}
}

// The shipped defaults must pass their own timing check: v0.6.0 raised the
// bound to 3 x the interval while the default TTL stayed at 15 s (= 3 x 5 s), so
// an agent started with no timing flags refused to start.
func TestAgentDefaultTimingIsValid(t *testing.T) {
	agent, _, err := rootCmd().Find([]string{"agent"})
	if err != nil {
		t.Fatal(err)
	}
	ttlFlag := agent.Flags().Lookup("etcd-session-ttl")
	intervalFlag := agent.Flags().Lookup("reconcile-interval")
	if ttlFlag == nil || intervalFlag == nil {
		t.Fatal("timing flags missing")
	}
	ttl, err := strconv.Atoi(ttlFlag.DefValue)
	if err != nil {
		t.Fatal(err)
	}
	interval, err := time.ParseDuration(intervalFlag.DefValue)
	if err != nil {
		t.Fatal(err)
	}
	if err := config.ValidateTiming(ttl, interval); err != nil {
		t.Fatalf("default --etcd-session-ttl %d with --reconcile-interval %s: %v", ttl, interval, err)
	}
}
