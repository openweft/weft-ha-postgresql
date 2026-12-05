package postgres

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// guarded runs f and reports a panic as a test failure, so that a guard whose
// removal crashes the code is caught by an assertion that names it, not by
// luck.
func guarded(t *testing.T, what string, f func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("%s: panicked: %v", what, r)
		}
	}()
	f()
}

// Each input is its own assertion: a malformed row must be refused, never
// indexed into.
func TestParseControl_EveryMalformedRowIsRefusedWithoutPanicking(t *testing.T) {
	for _, bad := range []string{"", "1", "1 2 3 4", "1 2 3 4 5 6"} {
		guarded(t, fmt.Sprintf("parseControl(%q)", bad), func() {
			if _, err := parseControl(bad); err == nil {
				t.Errorf("parseControl(%q) accepted", bad)
			}
		})
	}
}

// A failing step ends the write, leaves no temporary file, and leaves the
// previous content alone.
func TestWriteTLIFile_FailureLeavesNoTemporaryFile(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tli.json")
	// The rename onto a non-empty directory fails after the temporary file was
	// written and synced.
	if err := os.MkdirAll(filepath.Join(p, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeTLIFile(p, rec(ctlSysID, 1, 1)); err == nil {
		t.Fatal("rename over a directory reported success")
	}
	ents, err := os.ReadDir(dir)
	if err != nil || len(ents) != 1 || ents[0].Name() != "tli.json" {
		t.Errorf("directory after the failed write = %v, %v; want only the pre-existing entry", ents, err)
	}
	// A missing directory fails at the first filesystem step.
	err = writeTLIFile(filepath.Join(dir, "absent", "tli.json"), rec(ctlSysID, 1, 1))
	if !errors.Is(err, os.ErrNotExist) {
		t.Errorf("write into a missing directory: %v; want ErrNotExist", err)
	}
}

func TestSyncDir_MissingDirectoryReportsTheOpenError(t *testing.T) {
	if err := syncDir(t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if err := syncDir(filepath.Join(t.TempDir(), "absent")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("syncDir of a missing directory: %v; want ErrNotExist", err)
	}
}

// The size bound is exact: tliStateMaxBytes is read, one more is refused, even
// when the content is a valid record followed by whitespace.
func TestReadTLIFile_SizeBoundAndUnreadableFile(t *testing.T) {
	dir := t.TempDir()
	base := `{"version":1,"system_identifier":"1","checkpoint_lsn":1,"timeline":1}`
	write := func(size int) string {
		p := filepath.Join(dir, fmt.Sprintf("f%d.json", size))
		if err := os.WriteFile(p, []byte(base+strings.Repeat(" ", size-len(base))), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	if _, err := readTLIFile(write(tliStateMaxBytes)); err != nil {
		t.Errorf("a file of exactly the bound: %v; want accepted", err)
	}
	if _, err := readTLIFile(write(tliStateMaxBytes + 1)); err == nil {
		t.Error("a valid record one byte over the bound was accepted")
	}
	// A directory opens but cannot be read: an error that is not "absent", so the
	// caller counts it as unreadable.
	if _, err := readTLIFile(dir); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Errorf("reading a directory: %v; want a read error that is not ErrNotExist", err)
	}
}

func TestRemoveTLIFile_FailureIsReported(t *testing.T) {
	p := filepath.Join(t.TempDir(), "tli.json")
	if err := os.MkdirAll(filepath.Join(p, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := removeTLIFile(p); err == nil {
		t.Fatal("removing a non-empty directory reported success")
	}
}

// persistTimeline writes only a non-zero timeline that differs from the last
// one written, and records it as written only when the write succeeded.
func TestPersistTimeline_WritesOnlyChangesAndRecordsOnlySuccess(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "tli.json")
	c := NewLocalController(startMockPostgres(t, []mockQuery{ctlAnswer(ctlSysID, 100, 1, 0, 0)}), slogDiscard(), WithTimelineFile(p))
	t.Cleanup(c.Close)
	ctx := newCtx(t)
	pool, err := c.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	exists := func() bool { _, err := os.Stat(p); return err == nil }

	c.persistTimeline(ctx, pool, 0)
	if exists() || c.persistedTLI != 0 {
		t.Fatalf("timeline 0 was persisted (file %v, persistedTLI %d)", exists(), c.persistedTLI)
	}
	c.persistTimeline(ctx, pool, 3)
	if !exists() || c.persistedTLI != 3 {
		t.Fatalf("timeline 3 not persisted (file %v, persistedTLI %d)", exists(), c.persistedTLI)
	}
	// An intact, valid record is left alone (no rewrite, so no fsync per period).
	before, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	c.persistTimeline(ctx, pool, 3)
	if after, err := os.Stat(p); err != nil || !os.SameFile(before, after) {
		t.Fatalf("an intact record was rewritten (%v)", err)
	}
	// A LOST record is re-established on the next period, with the exact value
	// (the next failover must not wait for a timeline switch).
	if err := os.Remove(p); err != nil {
		t.Fatal(err)
	}
	c.persistTimeline(ctx, pool, 3)
	if r, err := readTLIFile(p); err != nil || r.Timeline != 3 {
		t.Fatalf("lost record while streaming: %+v, %v; want it rewritten with 3", r, err)
	}
	// A REFUSED record (another cluster's, or a wrong timeline) is replaced too.
	for name, bad := range map[string]tliRecord{
		"another cluster":  rec("999", 100, 3),
		"another timeline": rec(ctlSysID, 100, 2),
	} {
		if err := writeTLIFile(p, bad); err != nil {
			t.Fatal(err)
		}
		c.persistTimeline(ctx, pool, 3)
		if r, err := readTLIFile(p); err != nil || r != rec(ctlSysID, 100, 3) {
			t.Fatalf("%s: record %+v, %v; want it rewritten bound to this cluster with 3", name, r, err)
		}
	}
	if err := os.WriteFile(p, []byte("torn"), 0o600); err != nil {
		t.Fatal(err)
	}
	c.persistTimeline(ctx, pool, 3)
	if r, err := readTLIFile(p); err != nil || r.Timeline != 3 {
		t.Fatalf("torn record: %+v, %v; want it rewritten", r, err)
	}
	c.persistTimeline(ctx, pool, 4)
	if r, err := readTLIFile(p); err != nil || r.Timeline != 4 {
		t.Fatalf("changed timeline: %+v, %v; want 4", r, err)
	}

	// A failed write is not recorded, so the next announcement tries again.
	c2 := NewLocalController(startMockPostgres(t, []mockQuery{ctlAnswer(ctlSysID, 100, 1, 0, 0)}), slogDiscard(),
		WithTimelineFile(filepath.Join(dir, "later", "tli.json")))
	t.Cleanup(c2.Close)
	pool2, err := c2.connect(ctx)
	if err != nil {
		t.Fatal(err)
	}
	c2.persistTimeline(ctx, pool2, 5)
	if c2.persistedTLI != 0 {
		t.Fatalf("persistedTLI = %d after a failed write; want 0", c2.persistedTLI)
	}
	if err := os.Mkdir(filepath.Join(dir, "later"), 0o700); err != nil {
		t.Fatal(err)
	}
	c2.persistTimeline(ctx, pool2, 5)
	if r, err := readTLIFile(filepath.Join(dir, "later", "tli.json")); err != nil || r.Timeline != 5 || c2.persistedTLI != 5 {
		t.Fatalf("retry after the failure: %+v, %v, persistedTLI %d; want 5", r, err, c2.persistedTLI)
	}
}

// With no usable file path the node is not fresh: it announces 0, never the
// pg_control checkpoint timeline, and the refusal is counted under its own
// reason and logged with it.
func TestTimeline_NoUsablePathIsNotFresh(t *testing.T) {
	var buf lockedBuf
	c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 0, 0),
		{match: "data_directory", colName: "d", colOID: 25, value: "relative/dir"},
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}}), slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(c.Close)
	before := refusals(t, "no-path")
	got, err := c.Timeline(newCtx(t))
	if err != nil || got != 0 {
		t.Fatalf("timeline = %d, %v; want 0 (not fresh)", got, err)
	}
	if refusals(t, "no-path") != before+1 {
		t.Error("the no-path refusal was not counted")
	}
	if !strings.Contains(buf.String(), "reason=no-path") {
		t.Errorf("the refusal was not logged with its reason:\n%s", buf.String())
	}
}

// The hazard the rule exists for. The member really ran on timeline 3 but its
// pg_control checkpoint still names timeline 2 (a switch after the last
// checkpoint) and its file is lost: announcing the checkpoint's 2 would let a
// peer on 3 that holds less out-rank it. It announces 0 instead, for every way
// the file can be missing or refused.
func TestTimeline_NeverAnnouncesALowerTimelineThanItsOwn(t *testing.T) {
	for _, tc := range []struct {
		name string
		file func(p string)
	}{
		{"file lost", nil},
		{"file refused (restored from an older backup)", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 5000, 3)) }},
		{"file unreadable", func(p string) { _ = os.WriteFile(p, []byte("not json"), 0o600) }},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 0),
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}}), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != 0 {
			t.Errorf("%s: timeline = %d, %v; want 0 (the checkpoint's 2 would under-state the real 3)", tc.name, got, err)
		}
	}
}

// pg_stat_recovery.last_replayed_tli is the second exact source: used only when
// the recorded value is absent or refused, checked against the lower bounds, and
// recorded for the next start. Where the server lacks the view (17) it is not
// used and the member stays not fresh.
func TestTimeline_ReplayedTimelineIsTheSecondSource(t *testing.T) {
	view := func(v string) []mockQuery {
		return []mockQuery{
			{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"},
			{match: "last_replayed_tli", colName: "t", colOID: 25, value: v},
		}
	}
	for _, tc := range []struct {
		name  string
		ctl   mockQuery
		extra []mockQuery
		file  func(p string)
		want  uint32
	}{
		{"file absent, view answers 3", ctlAnswer(ctlSysID, 100, 2, 0, 0), view("3"), nil, 3},
		{"file refused, view answers 3", ctlAnswer(ctlSysID, 100, 2, 0, 0), view("3"), func(p string) { _ = writeTLIFile(p, rec("1", 90, 9)) }, 3},
		{"valid file wins, the view is not asked", ctlAnswer(ctlSysID, 100, 2, 0, 0), view("5"), func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 90, 4)) }, 4},
		{"view answer below pg_control's bound", ctlAnswer(ctlSysID, 100, 4, 0, 0), view("3"), nil, 0},
		{"view answers nothing", ctlAnswer(ctlSysID, 100, 2, 0, 0), view(""), nil, 0},
		{"view answers garbage", ctlAnswer(ctlSysID, 100, 2, 0, 0), view("x"), nil, 0},
		{"server without the view (to_regclass NULL)", ctlAnswer(ctlSysID, 100, 2, 0, 0),
			[]mockQuery{{match: "to_regclass", colName: "r", colOID: 25, value: ""},
				{match: "last_replayed_tli", colName: "t", colOID: 25, value: "3"}}, nil, 0},
		{"view unreadable", ctlAnswer(ctlSysID, 100, 2, 0, 0),
			[]mockQuery{{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"}, {match: "last_replayed_tli", queryErr: "boom"}}, nil, 0},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		qs := append([]mockQuery{walGate("t"), tc.ctl, {match: "received_tli", colName: "tli", colOID: 25, value: "n"}}, tc.extra...)
		c := NewLocalController(startMockPostgres(t, qs), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
		if tc.want != 0 && tc.file == nil {
			if r, err := readTLIFile(p); err != nil || r.Timeline != tc.want {
				t.Errorf("%s: the exact value was not recorded: %+v, %v", tc.name, r, err)
			}
		}
	}
}

// The operator override records a timeline bound to the cluster and logs the
// member; a value below pg_control's bounds, or no member, is refused. After it,
// a node that had no file announces the value.
func TestOverrideTimeline(t *testing.T) {
	dd := filepath.Join(t.TempDir(), "data")
	q := func() string {
		return startMockPostgres(t, []mockQuery{ctlAnswer(ctlSysID, 100, 2, 2, 0),
			{match: "data_directory", colName: "d", colOID: 25, value: dd}})
	}
	var buf lockedBuf
	log := slog.New(slog.NewTextHandler(&buf, nil))
	if err := OverrideTimeline(newCtx(t), q(), "", 3, log); err == nil {
		t.Error("an override without a member was accepted")
	}
	if err := OverrideTimeline(newCtx(t), q(), "m1", 1, log); err == nil {
		t.Error("an override below the checkpoint timeline was accepted")
	}
	if _, err := readTLIFile(dd + ".weft-timeline.json"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused override wrote the file: %v", err)
	}
	if err := OverrideTimeline(newCtx(t), q(), "m1", 3, log); err != nil {
		t.Fatal(err)
	}
	r, err := readTLIFile(dd + ".weft-timeline.json")
	if err != nil || r != rec(ctlSysID, 100, 3) {
		t.Fatalf("override file = %+v, %v; want %+v", r, err, rec(ctlSysID, 100, 3))
	}
	if s := buf.String(); !strings.Contains(s, "OPERATOR OVERRIDE") || !strings.Contains(s, "member=m1") {
		t.Errorf("the override was not logged naming the member:\n%s", s)
	}
	// The node that lost its file now announces the asserted timeline.
	c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 0),
		{match: "data_directory", colName: "d", colOID: 25, value: dd},
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}}), slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.Timeline(newCtx(t)); err != nil || got != 3 {
		t.Fatalf("after the override: timeline = %d, %v; want 3", got, err)
	}
	// An unreachable server is an error, not a write.
	guarded(t, "unparsable URI", func() {
		if err := OverrideTimeline(newCtx(t), "postgres://%zz", "m1", 3, log); err == nil {
			t.Error("an unparsable URI was accepted")
		}
	})
}

// Every step of the override that can fail ends it with an error naming the
// step, and writes nothing.
func TestOverrideTimeline_EachFailureIsReported(t *testing.T) {
	log := slogDiscard()
	dd := filepath.Join(t.TempDir(), "data")
	dir := filepath.Join(t.TempDir(), "absent", "data")
	ctl := ctlAnswer(ctlSysID, 100, 2, 2, 0)
	for _, tc := range []struct {
		name string
		qs   []mockQuery
		want string
	}{
		{"no pg_control answer", []mockQuery{{match: "data_directory", colName: "d", colOID: 25, value: dd}}, "read pg_control"},
		{"no data_directory answer", []mockQuery{ctl}, "data_directory"},
		{"data directory cannot be written", []mockQuery{ctl, {match: "data_directory", colName: "d", colOID: 25, value: dir}}, "timeline override:"},
	} {
		guarded(t, tc.name, func() {
			err := OverrideTimeline(newCtx(t), startMockPostgres(t, tc.qs), "m1", 3, log)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: err = %v; want one containing %q", tc.name, err, tc.want)
			}
		})
	}
	if _, err := os.Stat(dd + ".weft-timeline.json"); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a failed override left a file: %v", err)
	}
}

// A read error that is not "absent" is reported with the path, not as EOF.
func TestReadTLIFile_ReadErrorNamesThePath(t *testing.T) {
	dir := t.TempDir() // opening a directory succeeds; reading it fails
	_, err := readTLIFile(dir)
	if err == nil || !strings.Contains(err.Error(), "read "+dir) {
		t.Errorf("err = %v; want one naming the path read", err)
	}
}

func TestCheckPrivileges_ConnectAndRoleQueryFailures(t *testing.T) {
	guarded(t, "unparsable URI", func() {
		c := NewLocalController("postgres://%zz", slogDiscard())
		err := c.CheckPrivileges(newCtx(t))
		if err == nil || errors.Is(err, ErrPrivileges) {
			t.Errorf("unparsable URI: %v; want a connection error that is not a privilege refusal", err)
		}
	})
	c := NewLocalController(startMockPostgres(t, []mockQuery{{match: "pg_has_role", queryErr: "boom"}}), slogDiscard())
	t.Cleanup(c.Close)
	err := c.CheckPrivileges(newCtx(t))
	if err == nil || !strings.Contains(err.Error(), "role membership") || errors.Is(err, ErrPrivileges) {
		t.Errorf("role query failure: %v; want an error naming the role membership read, not a refusal", err)
	}
}

type lockedBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedBuf) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *lockedBuf) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// The gate's state is logged on each transition, not on every poll.
func TestNoteGate_LogsOnTransitionsOnly(t *testing.T) {
	var buf lockedBuf
	c := NewLocalController("postgres://unused", slog.New(slog.NewTextHandler(&buf, nil)))
	lines := func() int { return strings.Count(buf.String(), "\n") }
	step := func(ended bool, want int, why string) {
		t.Helper()
		c.noteGate(ended)
		if got := lines(); got != want {
			t.Fatalf("%s: %d log lines, want %d\n%s", why, got, want, buf.String())
		}
	}
	step(true, 0, "first call, open (the initial state is open)")
	step(true, 0, "open again")
	step(false, 1, "closed")
	step(false, 1, "closed again")
	step(true, 2, "reopened")
	step(true, 2, "open again after reopening")
	step(false, 3, "closed a second time")
}

// A read error is reported as the read error, not as an empty or malformed
// file: a directory opens, then fails on Read, and the error must be the
// operating system's.
func TestReadTLIFile_ReadErrorIsReported(t *testing.T) {
	_, err := readTLIFile(t.TempDir())
	if err == nil {
		t.Fatal("a directory was read as a record")
	}
	var syn *json.SyntaxError
	if errors.Is(err, os.ErrNotExist) || errors.As(err, &syn) || strings.Contains(err.Error(), "unexpected end of JSON") {
		t.Fatalf("the read error was lost: %v", err)
	}
}

// While the receiver is streaming, every period re-establishes a lost record
// from received_tli, so the NEXT failover does not wait for a timeline switch.
func TestTimeline_StreamingReestablishesALostRecord(t *testing.T) {
	p := filepath.Join(t.TempDir(), "tli.json")
	var buf lockedBuf
	c := NewLocalController(startMockPostgres(t, []mockQuery{ctlAnswer(ctlSysID, 100, 2, 0, 0),
		{match: "received_tli", colName: "tli", colOID: 25, value: "r3"}}), slog.New(slog.NewTextHandler(&buf, nil)), WithTimelineFile(p))
	t.Cleanup(c.Close)
	ctx := newCtx(t)
	for i, setup := range []func(){
		func() {},                   // first start after an upgrade: no record at all
		func() { _ = os.Remove(p) }, // lost
		func() { _ = os.WriteFile(p, []byte("x"), 0o600) }, // torn by a crash between write and fsync
		func() { _ = writeTLIFile(p, rec("999", 100, 3)) }, // another cluster's
	} {
		setup()
		got, err := c.Timeline(ctx)
		if err != nil || got != 3 {
			t.Fatalf("period %d: timeline = %d, %v; want 3", i, got, err)
		}
		if r, err := readTLIFile(p); err != nil || r != rec(ctlSysID, 100, 3) {
			t.Fatalf("period %d: record %+v, %v; want it re-established with 3, bound to this cluster", i, r, err)
		}
	}
	if !strings.Contains(buf.String(), "reason=rewritten") {
		t.Errorf("the lost record was not alerted:\n%s", buf.String())
	}
}

// parseHistory follows readTimeLineHistory (REL_17_STABLE timeline.c): leading
// white space skipped, blank and '#' lines ignored, "%u\t%X/%X" per line with the
// reason text ignored, parents strictly increasing and below the child.
func TestParseHistory(t *testing.T) {
	for _, tc := range []struct {
		name  string
		data  string
		child uint32
		want  []historyEntry
		bad   bool
	}{
		{"one parent", "2\t0/5000000\tno recovery target specified\n", 3, []historyEntry{{2, 0x5000000}}, false},
		{"two parents, comment, blank, indent", "# c\n\n  1\t0/3000028\tx\n2\t1/A0000000\ty\n", 3, []historyEntry{{1, 0x3000028}, {2, 0x1A0000000}}, false},
		{"empty file", "", 3, nil, false},
		{"not a number", "x\t0/5\n", 3, nil, true},
		{"no switch point", "2\n", 3, nil, true},
		{"bad switch point", "2\tzz/5\n", 3, nil, true},
		{"not increasing", "2\t0/5\n2\t0/6\n", 3, nil, true},
		{"decreasing", "2\t0/5\n1\t0/6\n", 3, nil, true},
		{"parent not below the child", "3\t0/5\n", 3, nil, true},
	} {
		guarded(t, tc.name, func() {
			got, err := parseHistory([]byte(tc.data), tc.child)
			if (err != nil) != tc.bad {
				t.Errorf("%s: err = %v; want error %v", tc.name, err, tc.bad)
			}
			if !tc.bad && fmt.Sprint(got) != fmt.Sprint(tc.want) {
				t.Errorf("%s: entries = %v; want %v", tc.name, got, tc.want)
			}
		})
	}
}

// A member is admitted on T only while its end of WAL is at or before the switch
// point the higher timeline's history records for T; past it, or with nothing
// known, it is refused.
func TestLowerBound_AncestorTimelineAdmission(t *testing.T) {
	mk := func(end uint64, sw map[uint32]uint64) controlFacts {
		return controlFacts{SystemID: ctlSysID, CheckpointLSN: 100, CheckpointTLI: 2, WaldirMaxTLI: 3, Lineage: lineage{Switch: sw, End: end, scan: noWAL}}
	}
	for _, tc := range []struct {
		name  string
		facts controlFacts
		tli   uint32
		ok    bool
	}{
		{"end before the switch point", mk(40, map[uint32]uint64{2: 50}), 2, true},
		{"end exactly at the switch point", mk(50, map[uint32]uint64{2: 50}), 2, true},
		{"end past the switch point", mk(51, map[uint32]uint64{2: 50}), 2, false},
		{"end unknown", mk(0, map[uint32]uint64{2: 50}), 2, false},
		{"T is not a parent in the history", mk(40, map[uint32]uint64{1: 50}), 2, false},
		{"no lineage", controlFacts{SystemID: ctlSysID, CheckpointTLI: 2, WaldirMaxTLI: 3}, 2, false},
		{"still refused below the checkpoint", controlFacts{CheckpointTLI: 3, WaldirMaxTLI: 4, Lineage: lineage{Switch: map[uint32]uint64{2: 50}, End: 1, scan: noWAL}}, 2, false},
		{"WAL of T at or after the switch point", controlFacts{SystemID: ctlSysID, CheckpointLSN: 100, CheckpointTLI: 2, WaldirMaxTLI: 3, Lineage: lineage{Switch: map[uint32]uint64{2: 50}, End: 40, scan: func(string, uint32, uint64, walGeom) (bool, error) { return true, nil }}}, 2, false},
		{"the highest timeline needs no proof", mk(99, nil), 3, true},
	} {
		if err := tc.facts.lowerBound(tc.tli); (err == nil) != tc.ok {
			t.Errorf("%s: lowerBound(%d) = %v; want ok=%v", tc.name, tc.tli, err, tc.ok)
		}
	}
}

// End to end: the history file is read from pg_wal under the data directory and
// the end of WAL from the server. A segment on T+1 without its history file stays
// refused. A file of T past S in pg_wal refuses the member although its received
// and replayed positions are before S.
func TestTimeline_CatchingUpMemberKeepsItsTimelineUntilItCrossesTheSwitchPoint(t *testing.T) {
	const history = "2\t0/5000000\tno recovery target specified\n"
	for _, tc := range []struct {
		name    string
		history string // "" = no file
		end     string
		later   bool // a valid first page of segment 6 of timeline 2
		want    uint32
	}{
		{"parent, end before S", history, "67108864", false, 2}, // 0x4000000 <= 0x5000000
		{"parent, end past S", history, "100663296", false, 0},  // 0x6000000 > 0x5000000
		{"end unknown", history, "0", false, 0},
		{"segment on T+1 without T+1.history", "", "67108864", false, 0},
		{"unreadable history", "garbage\n", "67108864", false, 0},
		{"parent, end before S, WAL of T past S on disk", history, "67108864", true, 0},
	} {
		dd := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		if tc.later {
			g := walGeom{Seg: 16 << 20, Blk: 8192}
			if err := os.WriteFile(filepath.Join(dd, "pg_wal", walFileName(2, 6, g.Seg)), newSeg(g, 2, 6).bytes(), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if tc.history != "" {
			if err := os.WriteFile(filepath.Join(dd, "pg_wal", "00000003.history"), []byte(tc.history), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		p := filepath.Join(t.TempDir(), "tli.json")
		if err := writeTLIFile(p, rec(ctlSysID, 100, 2)); err != nil {
			t.Fatal(err)
		}
		c := NewLocalController(startMockPostgres(t, []mockQuery{
			{match: "weft-end-of-wal", colName: "e", colOID: 25, value: tc.end},
			{match: "weft-wal-geometry", colName: "g", colOID: 25, value: "16777216 8192"},
			walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 3),
			{match: "data_directory", colName: "d", colOID: 25, value: dd},
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}}), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
	}
}

// The end of WAL E compared with the switch point is the greater of the receive
// and the replay position, and nothing derived from the NAMES of the files in
// pg_wal: PostgreSQL recycles old segments under future names, so the highest
// name over-states what the member holds (the files are read by walscan.go
// instead). The mock cannot run SQL, so the terms are pinned in the text and the
// recycled-file case is measured on a real server (pgintegration).
func TestEndOfWALQuery_HasEveryTerm(t *testing.T) {
	for _, term := range []string{"pg_last_wal_receive_lsn()", "pg_last_wal_replay_lsn()", "GREATEST"} {
		if !strings.Contains(endOfWALQuery, term) {
			t.Errorf("endOfWALQuery lacks %q", term)
		}
	}
	for _, term := range []string{"pg_ls_waldir", "wal_segment_size", "{24}", "max("} {
		if strings.Contains(endOfWALQuery, term) {
			t.Errorf("endOfWALQuery uses %q: a recycled segment's future name would refuse a fresh member", term)
		}
	}
	for _, term := range []string{"wal_segment_size", "wal_block_size", "pg_size_bytes"} {
		if !strings.Contains(walGeometryQuery, term) {
			t.Errorf("walGeometryQuery lacks %q", term)
		}
	}
}

// PostgreSQL creates the first segment of the new timeline BEFORE writing its
// .history file (xlog.c, REL_17_STABLE). After a crash in that window pg_wal holds
// a segment on T+1 and no T+1.history: the member must be refused (not fresh),
// never announced as T+1 and never as T.
func TestTimeline_SegmentOnNextTimelineWithoutHistoryIsNotFresh(t *testing.T) {
	for _, tc := range []struct {
		name string
		file func(p string)
	}{
		{"record names T", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 100, 2)) }},
		{"no record", nil},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		// waldirMax 3: pg_ls_waldir names a segment on timeline 3 (the query counts
		// segment names as well as .history files); the checkpoint is on 2.
		c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 3),
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}}), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != 0 {
			t.Errorf("%s: timeline = %d, %v; want 0 (refused, not fresh): neither 2 nor 3", tc.name, got, err)
		}
	}
	if !strings.Contains(controlQuery, `[.]history`) || !strings.Contains(controlQuery, `{24}`) {
		t.Error("the pg_wal scan must name segments as well as .history files")
	}
}
