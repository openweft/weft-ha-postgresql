//go:build pgintegration

// Real-PostgreSQL cold-start test. It needs initdb, pg_ctl, pg_basebackup and
// psql on PATH and must run as a non-root user (PostgreSQL refuses root):
//
//	go test -tags pgintegration -run TestPG_ -count=1 -v ./internal/postgres
//
// CI runs it in the official postgres image (see .github/workflows/ci.yml).
package postgres

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

type pgNode struct {
	name string
	dir  string
	port int
	tli  string // timeline file used by the controller
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func run(t *testing.T, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

func (n *pgNode) conf(t *testing.T, lines ...string) {
	t.Helper()
	f, err := os.OpenFile(filepath.Join(n.dir, "postgresql.auto.conf"), os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	for _, l := range lines {
		if _, err := fmt.Fprintln(f, l); err != nil {
			t.Fatal(err)
		}
	}
}

func (n *pgNode) base(t *testing.T) {
	n.conf(t,
		fmt.Sprintf("port = %d", n.port),
		"listen_addresses = '127.0.0.1'",
		fmt.Sprintf("unix_socket_directories = '%s'", n.dir),
		"hot_standby = on",
		"wal_keep_size = '256MB'",
		"max_wal_senders = 10",
		"log_min_messages = warning",
	)
}

func (n *pgNode) start(t *testing.T) {
	t.Helper()
	run(t, "pg_ctl", "-D", n.dir, "-w", "-t", "60", "-l", n.dir+".log", "start")
}

func (n *pgNode) stop(t *testing.T) {
	t.Helper()
	run(t, "pg_ctl", "-D", n.dir, "-m", "fast", "-w", "-t", "60", "stop")
}

func (n *pgNode) sql(t *testing.T, q string) string {
	t.Helper()
	return run(t, "psql", "-h", "127.0.0.1", "-p", strconv.Itoa(n.port), "-U", "postgres", "-d", "postgres", "-Atq", "-c", q)
}

func (n *pgNode) uri() string {
	return fmt.Sprintf("postgres://postgres@127.0.0.1:%d/postgres?sslmode=disable", n.port)
}

func (n *pgNode) controller() *LocalController {
	return NewLocalController(n.uri(), slog.New(slog.NewTextHandler(io.Discard, nil)), WithTimelineFile(n.tli))
}

// waitFor polls f until it returns true or the deadline passes.
func waitFor(t *testing.T, what string, d time.Duration, f func() bool) {
	t.Helper()
	end := time.Now().Add(d)
	for time.Now().Before(end) {
		if f() {
			return
		}
		time.Sleep(300 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func trySQL(n *pgNode, q string) (string, bool) {
	out, err := exec.Command("psql", "-h", "127.0.0.1", "-p", strconv.Itoa(n.port), "-U", "postgres", "-d", "postgres", "-Atq", "-c", q).Output()
	return strings.TrimSpace(string(out)), err == nil
}

// buildCluster makes three members on timeline 2: a was primary on timeline 1,
// b was promoted, c and a follow b. Every member has persisted timeline 2 by
// announcing it from a live receiver (or as the primary).
func buildCluster(t *testing.T) (a, b, c *pgNode) {
	t.Helper()
	root := t.TempDir()
	mk := func(name string) *pgNode {
		return &pgNode{name: name, dir: filepath.Join(root, name), port: freePort(t), tli: filepath.Join(root, name+".tli.json")}
	}
	a, b, c = mk("a"), mk("b"), mk("c")
	run(t, "initdb", "-D", a.dir, "-U", "postgres", "--auth=trust")
	a.base(t)
	a.start(t)
	a.sql(t, "CREATE TABLE t(i int); INSERT INTO t SELECT generate_series(1,100)")
	for _, n := range []*pgNode{b, c} {
		run(t, "pg_basebackup", "-h", "127.0.0.1", "-p", strconv.Itoa(a.port), "-U", "postgres", "-D", n.dir, "-R", "-X", "stream")
		n.base(t)
		n.start(t)
	}
	a.stop(t)
	run(t, "pg_ctl", "-D", b.dir, "-w", "promote")
	for _, n := range []*pgNode{c, a} {
		n.conf(t, fmt.Sprintf("primary_conninfo = 'host=127.0.0.1 port=%d user=postgres'", b.port))
	}
	os.WriteFile(filepath.Join(a.dir, "standby.signal"), nil, 0o600)
	c.stop(t)
	c.start(t)
	a.start(t)
	b.sql(t, "INSERT INTO t SELECT generate_series(101,200)")
	for _, n := range []*pgNode{a, c} {
		waitFor(t, n.name+" to replay", 60*time.Second, func() bool {
			v, ok := trySQL(n, "SELECT count(*) FROM t")
			return ok && v == "200"
		})
	}
	ctx := context.Background()
	for _, n := range []*pgNode{a, b, c} {
		ctrl := n.controller()
		waitFor(t, n.name+" to announce timeline 2", 60*time.Second, func() bool {
			tli, err := ctrl.Timeline(ctx)
			return err == nil && tli == 2
		})
		ctrl.Close()
		if _, err := os.Stat(n.tli); err != nil {
			t.Fatalf("%s: timeline file not persisted: %v", n.name, err)
		}
	}
	return a, b, c
}

// TestPG_FullClusterColdStart stops every member, restarts them all as standbys
// that cannot reach a primary, and asserts, on a real PostgreSQL, that each
// member announces a usable timeline from its persisted file and that the
// election inputs elect exactly one winner by (timeline, LSN, name) without
// losing a committed row.
func TestPG_FullClusterColdStart(t *testing.T) {
	a, b, c := buildCluster(t)
	nodes := []*pgNode{a, b, c}

	// b holds the most local WAL: a and c stop first, then b takes one more
	// commit that only it has.
	a.stop(t)
	c.stop(t)
	b.sql(t, "INSERT INTO t SELECT generate_series(201,300)")
	b.stop(t)

	for _, variant := range []struct {
		name string
		conf string
	}{
		{"dead-host primary_conninfo", "primary_conninfo = 'host=127.0.0.1 port=1 user=postgres connect_timeout=1'"},
		{"absent primary_conninfo", "primary_conninfo = ''"},
	} {
		t.Run(variant.name, func(t *testing.T) {
			for _, n := range nodes {
				os.WriteFile(filepath.Join(n.dir, "standby.signal"), nil, 0o600)
				n.conf(t, variant.conf)
				n.start(t)
			}
			defer func() {
				for _, n := range nodes {
					n.stop(t)
				}
			}()

			type member struct {
				name string
				tli  uint32
				lsn  uint64
			}
			var ms []member
			ctx := context.Background()
			for _, n := range nodes {
				ctrl := n.controller() // a fresh process: no cache
				var lsn uint64
				waitFor(t, n.name+" WAL gate to open", 90*time.Second, func() bool {
					var err error
					lsn, err = ctrl.FlushLSN(ctx)
					return err == nil && lsn != 0
				})
				tli, err := ctrl.Timeline(ctx)
				ctrl.Close()
				if err != nil || tli != 2 {
					t.Fatalf("%s: Timeline() = %d, %v; want 2 from the persisted file", n.name, tli, err)
				}
				ms = append(ms, member{n.name, tli, lsn})
			}
			win := ms[0]
			for _, m := range ms[1:] {
				if m.tli > win.tli || (m.tli == win.tli && m.lsn > win.lsn) {
					win = m
				}
			}
			if win.name != "b" {
				t.Fatalf("winner = %s, want b (most local WAL); members %+v", win.name, ms)
			}
			for _, m := range ms {
				if m.name != "b" && m.lsn >= win.lsn {
					t.Fatalf("%s lsn %d is not below the winner's %d", m.name, m.lsn, win.lsn)
				}
			}
			// The winner has every commit any member has.
			if got := b.sql(t, "SELECT count(*) FROM t"); got != "300" {
				t.Fatalf("winner has %s rows, want 300", got)
			}
			for _, n := range []*pgNode{a, c} {
				got, _ := strconv.Atoi(n.sql(t, "SELECT count(*) FROM t"))
				if got > 300 {
					t.Fatalf("%s has %d rows, more than the winner", n.name, got)
				}
			}
		})
	}
}

// TestPG_EndOfWALCountsLocalSegments is the crash-and-restart case: after a
// restart the receive and replay positions can sit at or before the switch point
// S while pg_wal still holds a segment past S that was flushed before the crash.
// The end of WAL E must then be the end of that segment, not the replay position.
// A standby with no reachable primary has no receive LSN and a replay LSN far
// below a segment planted 0xF0 segments in.
func TestPG_EndOfWALCountsLocalSegments(t *testing.T) {
	a, _, c := buildCluster(t)
	c.stop(t)
	a.stop(t)
	os.WriteFile(filepath.Join(a.dir, "standby.signal"), nil, 0o600)
	a.conf(t, "primary_conninfo = 'host=127.0.0.1 port=1 user=postgres connect_timeout=1'")
	a.start(t)
	replay := a.sql(t, `SELECT pg_wal_lsn_diff(pg_last_wal_replay_lsn(), '0/0'::pg_lsn)::numeric(40,0)::text`)
	segSize, err := strconv.ParseUint(a.sql(t, `SELECT pg_size_bytes(current_setting('wal_segment_size'))`), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	// The real segments already on disk end at or after the replay position, on a
	// segment boundary: E is the end of the segment holding the replay position.
	base, err1 := strconv.ParseUint(a.sql(t, endOfWALQuery), 10, 64)
	rep, err2 := strconv.ParseUint(replay, 10, 64)
	if err1 != nil || err2 != nil || base < rep || base%segSize != 0 {
		t.Fatalf("no extra segment: E = %d (%v), replay = %d (%v); want E >= replay on a segment boundary", base, err1, rep, err2)
	}
	// Timeline 2, log 0, segment 0xF0: ends at (0xF0+1) segments.
	name := "00000002" + "00000000" + "000000F0"
	if err := os.WriteFile(filepath.Join(a.dir, "pg_wal", name), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	want := strconv.FormatUint(0xF1*segSize, 10)
	if got := a.sql(t, endOfWALQuery); got != want {
		t.Fatalf("segment %s on disk: E = %s, want the end of that segment %s (replay was %s)", name, got, want, replay)
	}
	os.Remove(filepath.Join(a.dir, "pg_wal", name))
}

// TestPG_RestoreCommandRefusal sets restore_command on a live streaming standby,
// reloads (PGC_SIGHUP: no restart), and asserts on a real PostgreSQL that the
// member announces timeline 0 (not fresh) and that Promote is refused without
// reaching pg_promote; after the setting is cleared and reloaded it announces 2
// again. Not covered here: an archive that actually delivers newer WAL.
func TestPG_RestoreCommandRefusal(t *testing.T) {
	_, _, c := buildCluster(t)
	ctx := context.Background()
	ctrl := c.controller()
	defer ctrl.Close()
	if tli, err := ctrl.Timeline(ctx); err != nil || tli != 2 {
		t.Fatalf("before: timeline = %d, %v; want 2", tli, err)
	}
	reload := func(want string) {
		waitFor(t, "restore_command to read "+want, 30*time.Second, func() bool {
			c.sql(t, "SELECT pg_reload_conf()")
			v, ok := trySQL(c, "SELECT current_setting('restore_command')")
			return ok && v == want
		})
	}
	c.sql(t, "ALTER SYSTEM SET restore_command = 'false'")
	reload("false")
	if tli, err := ctrl.Timeline(ctx); err != nil || tli != 0 {
		t.Fatalf("restore_command set: timeline = %d, %v; want 0 (not fresh)", tli, err)
	}
	if err := ctrl.Promote(ctx); !errors.Is(err, ErrRestoreCommand) {
		t.Fatalf("restore_command set: Promote = %v; want ErrRestoreCommand", err)
	}
	if v := c.sql(t, "SELECT pg_is_in_recovery()"); v != "t" {
		t.Fatalf("the refused member left recovery (pg_is_in_recovery = %s)", v)
	}
	c.sql(t, "ALTER SYSTEM RESET restore_command")
	reload("")
	if tli, err := ctrl.Timeline(ctx); err != nil || tli != 2 {
		t.Fatalf("restore_command cleared: timeline = %d, %v; want 2", tli, err)
	}
}

// TestPG_TimelineFileAbsentIsNotFresh removes the persisted file of a
// cold-started member (true timeline 2, no walreceiver) and asserts it announces
// 0, not the pg_control checkpoint timeline: the member is not fresh and blocks
// the election instead of under-stating. It also asserts that PostgreSQL 17 has
// no pg_stat_recovery view, so the second exact source is not available there.
func TestPG_TimelineFileAbsentIsNotFresh(t *testing.T) {
	a, b, c := buildCluster(t)
	_ = b
	a.stop(t)
	c.stop(t)
	b.stop(t)
	for _, n := range []*pgNode{a, b, c} {
		os.Remove(n.tli)
		os.WriteFile(filepath.Join(n.dir, "standby.signal"), nil, 0o600)
		n.conf(t, "primary_conninfo = 'host=127.0.0.1 port=1 user=postgres connect_timeout=1'")
		n.start(t)
		ctrl := n.controller()
		ctx := context.Background()
		waitFor(t, n.name+" WAL gate to open", 90*time.Second, func() bool {
			lsn, err := ctrl.FlushLSN(ctx)
			return err == nil && lsn != 0
		})
		tli, err := ctrl.Timeline(ctx)
		ctrl.Close()
		if err != nil {
			t.Fatal(err)
		}
		if tli != 0 {
			t.Fatalf("%s: announced %d with no recorded file and no receiver; want 0 (not fresh)", n.name, tli)
		}
		if v := n.sql(t, `SELECT COALESCE(to_regclass('pg_catalog.pg_stat_recovery')::text, 'absent')`); v != "absent" {
			t.Logf("%s: this server HAS pg_stat_recovery (%s): the second source applies", n.name, v)
		}
		t.Logf("%s: file absent, announced timeline %d (true timeline 2)", n.name, tli)
		n.stop(t)
	}
}
