package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/openweft/weft-ha-postgresql/internal/config"
	"github.com/openweft/weft-ha-postgresql/internal/dcs"
	"github.com/openweft/weft-ha-postgresql/internal/postgres"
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
			"--data-dir", t.TempDir(),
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

// The agent refuses, before it starts anything, a --cluster-name that the key
// paths would alias or climb out of: the refusal belongs to Validate, and the
// config test holds Validate alone, so this holds that the agent calls it.
func TestAgentRefusesAnUnsafeClusterName(t *testing.T) {
	for _, name := range []string{"a/../b", "..", "b/", strings.Repeat("c", config.MaxClusterName+1)} {
		root := rootCmd()
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		root.SetArgs([]string{
			"agent",
			"--node-name", "n1", "--cluster-name", name, "--dc", "dc1",
			"--etcd", "127.0.0.1:1", "--postgres-uri", "postgres://x@127.0.0.1:1/db",
			"--data-dir", t.TempDir(),
		})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan error, 1)
		go func() { done <- root.ExecuteContext(ctx) }()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "invalid config") || !strings.Contains(err.Error(), "cluster-name") {
				t.Errorf("cluster-name %.20q: err = %v, want an invalid config refusal naming cluster-name", name, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("cluster-name %.20q: the agent started instead of refusing the name", name)
		}
		cancel()
	}
}

// The agent hands --lineage-record-alert to the store (the bound follows it) and
// refuses a value the bound cannot follow before starting anything.
func TestAgentWiresTheLineageRecordAlert(t *testing.T) {
	cfg := config.Config{LineageRecordAlert: 3 * dcs.MaxLeadershipRecords}
	if got, want := newStore(cfg, slog.Default()).RecordBound(), 12*dcs.MaxLeadershipRecords; got != want {
		t.Fatalf("store bound with alert %d = %d, want %d", cfg.LineageRecordAlert, got, want)
	}
	for _, alert := range []string{"-1", strconv.Itoa(dcs.MaxRecordAlert + 1), strconv.Itoa(math.MaxInt)} {
		root := rootCmd()
		var out bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&out)
		root.SetArgs([]string{
			"agent",
			"--node-name", "n1", "--cluster-name", "c", "--dc", "dc1",
			"--etcd", "127.0.0.1:1", "--postgres-uri", "postgres://x@127.0.0.1:1/db",
			"--data-dir", t.TempDir(), "--lineage-record-alert", alert,
		})
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		done := make(chan error, 1)
		go func() { done <- root.ExecuteContext(ctx) }()
		select {
		case err := <-done:
			if err == nil || !strings.Contains(err.Error(), "lineage-record-alert") {
				t.Errorf("alert %s: err = %v, want a refusal naming lineage-record-alert", alert, err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("alert %s: the agent started instead of refusing the alert", alert)
		}
		cancel()
	}
}

// runAgent builds its store through newStore, so the operator's alert reaches
// it: the seam sees the store before the (deliberately invalid) fencer config
// stops the agent.
func TestRunAgentBuildsItsStoreThroughNewStore(t *testing.T) {
	var got *dcs.EtcdDCS
	old := onStore
	onStore = func(s *dcs.EtcdDCS) { got = s }
	defer func() { onStore = old }()
	cfg := config.Config{
		NodeName: "n1", ClusterName: "c", EtcdEndpoints: []string{"127.0.0.1:1"},
		PostgresConnURI: "postgres://x@127.0.0.1:1/db", DataDir: t.TempDir(),
		LineageRecordAlert: 3 * dcs.MaxLeadershipRecords,
		WeftEndpoint:       "127.0.0.1:1", // no TLS flag: runAgent refuses right after the store
	}
	if err := runAgent(context.Background(), cfg, time.Second); err == nil {
		t.Fatal("runAgent started with an unauthenticated fencer")
	}
	if got == nil {
		t.Fatal("runAgent never reached the store seam")
	}
	if want := 12 * dcs.MaxLeadershipRecords; got.RecordBound() != want {
		t.Fatalf("runAgent's store bound = %d, want %d: it did not come from newStore", got.RecordBound(), want)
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

// timeline-override refuses, before touching anything, a call that does not
// name the local server and a non-zero timeline; and a call it cannot carry
// out (no member, unreachable server) fails without printing a success line.
func TestTimelineOverrideRefusals(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want string
	}{
		{"no flags", []string{"timeline-override"}, "--postgres-uri"},
		{"timeline 0", []string{"timeline-override", "--postgres-uri", "postgres://x@127.0.0.1:1/db", "--member", "m1", "--timeline", "0"}, "non-zero --timeline"},
		{"no uri", []string{"timeline-override", "--member", "m1", "--timeline", "3"}, "--postgres-uri"},
		{"no member", []string{"timeline-override", "--postgres-uri", "postgres://x@127.0.0.1:1/db", "--timeline", "3"}, "member"},
		{"unreachable server", []string{"timeline-override", "--postgres-uri", "postgres://x@127.0.0.1:1/db?connect_timeout=1", "--member", "m1", "--timeline", "3"}, ""},
		{"positional argument", []string{"timeline-override", "extra"}, "unknown command"},
	} {
		root := rootCmd()
		var out, errb bytes.Buffer
		root.SetOut(&out)
		root.SetErr(&errb)
		root.SetArgs(tc.args)
		err := root.ExecuteContext(context.Background())
		if err == nil {
			t.Errorf("%s: accepted", tc.name)
			continue
		}
		if tc.want != "" && !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %q, want it to mention %q", tc.name, err, tc.want)
		}
		if strings.Contains(out.String(), "recorded") {
			t.Errorf("%s: printed a success line: %q", tc.name, out.String())
		}
	}
}

// The command is registered on the root, with its three flags.
func TestTimelineOverrideIsRegistered(t *testing.T) {
	c, _, err := rootCmd().Find([]string{"timeline-override"})
	if err != nil || c.Name() != "timeline-override" {
		t.Fatalf("not registered: %v", err)
	}
	for _, f := range []string{"postgres-uri", "member", "timeline"} {
		if c.Flags().Lookup(f) == nil {
			t.Errorf("flag --%s missing", f)
		}
	}
}

// A reconciler error is reported while the agent runs, and is the shutdown
// itself once the context is cancelled.
func TestRunResult(t *testing.T) {
	boom := errors.New("boom")
	if err := runResult(context.Background(), boom); !errors.Is(err, boom) {
		t.Errorf("live context: %v; want the error", err)
	}
	if err := runResult(context.Background(), nil); err != nil {
		t.Errorf("no error: %v", err)
	}
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := runResult(cctx, boom); err != nil {
		t.Errorf("cancelled context: %v; want nil", err)
	}
}

// The election starts only after the role check passed.
func TestStartElectionRunsOnlyAfterTheRoleCheck(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second) // a missing guard retries; it must not hang
	defer stop()
	ran := 0
	run := func() error { ran++; return nil }
	ok := func(context.Context) error { return nil }
	if err := startElection(ctx, ok, time.Millisecond, log, run); err != nil || ran != 1 {
		t.Fatalf("healthy role: err=%v ran=%d; want nil, 1", err, ran)
	}
	want := errors.New("boom")
	if err := startElection(ctx, ok, time.Millisecond, log, func() error { return want }); !errors.Is(err, want) {
		t.Errorf("run error not returned: %v", err)
	}
	refused := func(context.Context) error { return fmt.Errorf("%w: no", postgres.ErrPrivileges) }
	ran = 0
	if err := startElection(ctx, refused, time.Millisecond, log, run); err == nil || ran != 0 {
		t.Errorf("refused role: err=%v ran=%d; want an error and no run", err, ran)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := startElection(cctx, ok, time.Millisecond, log, run); err != nil || ran != 0 {
		t.Errorf("cancelled: err=%v ran=%d; want nil and no run", err, ran)
	}
}

// A refused role ends the start with an error; a cancelled context is a normal
// shutdown; a healthy role passes.
func TestRequirePrivileges(t *testing.T) {
	log := slog.New(slog.DiscardHandler)
	ctx, stop := context.WithTimeout(context.Background(), 10*time.Second) // a missing guard retries; it must not hang
	defer stop()
	if err := requirePrivileges(ctx, func(context.Context) error { return nil }, time.Millisecond, log); err != nil {
		t.Errorf("healthy role: %v", err)
	}
	refused := fmt.Errorf("%w: no pg_monitor", postgres.ErrPrivileges)
	err := requirePrivileges(ctx, func(context.Context) error { return refused }, time.Millisecond, log)
	if err == nil || !errors.Is(err, postgres.ErrPrivileges) || !strings.Contains(err.Error(), "cannot take part in the election") {
		t.Errorf("refused role: %v; want a wrapped ErrPrivileges", err)
	}
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if err := requirePrivileges(cctx, func(context.Context) error { return errors.New("down") }, time.Millisecond, log); err != nil {
		t.Errorf("cancelled while waiting: %v; want nil (normal shutdown)", err)
	}
	// Cancelled AND refused: still a refusal only if the context is alive.
	if err := requirePrivileges(cctx, func(context.Context) error { return refused }, time.Millisecond, log); err != nil {
		t.Errorf("cancelled context with a refusal: %v; want nil", err)
	}
}
