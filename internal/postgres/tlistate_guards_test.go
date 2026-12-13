package postgres

import (
	"bytes"
	"context"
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

// Each input is its own assertion: a malformed row must be refused, never
// indexed into.
func TestParseControl_EveryMalformedRowIsRefusedWithoutPanicking(t *testing.T) {
	for _, bad := range []string{"", "1", "1 2 3 4", "1 2 3 4 5 6"} {
		if _, err := parseControl(bad); err == nil {
			t.Errorf("parseControl(%q) accepted", bad)
		}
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
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slog.New(slog.NewTextHandler(&buf, nil)))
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
		name, reason string
		file         func(p string)
	}{
		{"file lost", "absent", nil},
		{"file refused (restored from an older backup)", "mismatch", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 5000, 3)) }},
		{"file unreadable", "unreadable", func(p string) { _ = os.WriteFile(p, []byte("not json"), 0o600) }},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 0),
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard(), WithTimelineFile(p))
		before := refusals(t, tc.reason)
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != 0 {
			t.Errorf("%s: timeline = %d, %v; want 0 (the checkpoint's 2 would under-state the real 3)", tc.name, got, err)
		}
		if refusals(t, tc.reason) != before+1 {
			t.Errorf("%s: the %q refusal was not counted: refused by another gate", tc.name, tc.reason)
		}
	}
}

// pg_stat_recovery.last_replayed_tli (R) only REFUSES: it is never announced and
// never persisted. A member whose record is absent or refused stays not fresh
// even when the view answers (B-F4).
func TestTimeline_ReplayedTimelineNeverAnnounces(t *testing.T) {
	view := func(v string) []mockQuery {
		return []mockQuery{
			{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"},
			{match: "last_replayed_tli", colName: "t", colOID: 25, value: v},
		}
	}
	for _, tc := range []struct {
		name string
		file func(p string)
	}{
		{"file absent, view answers 3", nil},
		{"file refused, view answers 3", func(p string) { _ = writeTLIFile(p, rec("1", 90, 9)) }},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		qs := append([]mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 0, 0), {match: "received_tli", colName: "tli", colOID: 25, value: "n"}}, view("3")...)
		c := NewLocalController(startMockPostgres(t, qs), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != 0 {
			t.Errorf("%s: timeline = %d, %v; want 0 (the view never announces)", tc.name, got, err)
		}
		if tc.file == nil {
			if _, err := readTLIFile(p); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s: the view's value was persisted: %v", tc.name, err)
			}
		}
	}
}

// crossCheckReplayed: the lineage of h*, the race between the view read and the
// pg_wal listing, and every "no cross-check" case.
func TestCrossCheckReplayed(t *testing.T) {
	const hist3 = "1\t0/100\tno reason\n2\t0/200\tno reason\n" // lineage of 3: 1, 2, 3
	const hist3sib = "1\t0/100\tno reason\n"                   // lineage of 3: 1, 3 (2 is a sibling)
	const hist2 = "1\t0/100\tno reason\n"                      // lineage of 2: 1, 2
	view := func(v string) []mockQuery {
		return []mockQuery{
			{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"},
			{match: "last_replayed_tli", colName: "t", colOID: 25, value: v},
		}
	}
	for _, tc := range []struct {
		name  string
		t     uint32
		view  []mockQuery
		lists [][]uint32 // successive listings; the last repeats
		files map[uint32]string
		want  bool // refused
		// failList is the 1-based listing that errors; noDD makes data_directory
		// fail while a relative pg_wal holds the files, so an ignored error would
		// read them.
		failList int
		noDD     bool
	}{
		{"no history above T, R = T", 2, view("2"), [][]uint32{{2}}, map[uint32]string{2: hist2}, false, 0, false},
		{"timeline 1 alone, R = 1", 1, view("1"), [][]uint32{{}}, nil, false, 0, false},
		{"timeline 1 alone, R above it and still unknown", 1, view("3"), [][]uint32{{}, {}}, nil, true, 0, false},
		{"R an ancestor of T", 2, view("1"), [][]uint32{{2}}, map[uint32]string{2: hist2}, false, 0, false},
		{"R a descendant in the lineage", 2, view("3"), [][]uint32{{2, 3}}, map[uint32]string{3: hist3}, false, 0, false},
		{"R an ancestor under h*", 3, view("2"), [][]uint32{{2, 3}}, map[uint32]string{3: hist3}, false, 0, false},
		{"R a sibling of the lineage", 2, view("2"), [][]uint32{{2, 3}}, map[uint32]string{3: hist3sib}, true, 0, false},
		{"R above h* and still unknown after the second listing", 2, view("4"), [][]uint32{{2}, {2}}, map[uint32]string{2: hist2}, true, 0, false},
		{"race: R = h*+1, the second listing has it", 2, view("3"), [][]uint32{{2}, {2, 3}}, map[uint32]string{2: hist2, 3: hist3}, false, 0, false},
		{"view absent", 2, []mockQuery{{match: "to_regclass", colName: "r", colOID: 25, value: ""}}, [][]uint32{{2}}, map[uint32]string{2: hist2}, false, 0, false},
		{"no row or NULL R", 2, view(""), [][]uint32{{2}}, map[uint32]string{2: hist2}, false, 0, false},
		{"R zero", 2, view("0"), [][]uint32{{2}}, map[uint32]string{2: hist2}, false, 0, false},
		// From here R is known and a read fails: not fresh, never a skipped check
		// (a failed read is not an empty result).
		{"R garbage", 2, view("x"), [][]uint32{{2}}, map[uint32]string{2: hist2}, true, 0, false},
		{"view unreadable", 2, []mockQuery{{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"}, {match: "last_replayed_tli", queryErr: "boom"}}, [][]uint32{{2}}, map[uint32]string{2: hist2}, true, 0, false},
		{"view probe unreadable", 2, []mockQuery{{match: "to_regclass", queryErr: "boom"}}, [][]uint32{{2}}, map[uint32]string{2: hist2}, true, 0, false},
		{"history of h* unreadable", 2, view("9"), [][]uint32{{2}}, nil, true, 0, false},
		{"history of h* malformed", 2, view("9"), [][]uint32{{2}}, map[uint32]string{2: "garbage\n"}, true, 0, false},
		{"R below h*, history of h* malformed", 2, view("1"), [][]uint32{{2, 3}}, map[uint32]string{3: "garbage\n"}, true, 0, false},
		{"R below h*, history of h* unreadable", 2, view("1"), [][]uint32{{2, 3}}, nil, true, 0, false},
		{"sibling R, history of h* transiently unreadable", 2, view("2"), [][]uint32{{2, 3}}, nil, true, 0, false},
		{"history of h* over the size bound", 2, view("9"), [][]uint32{{2}}, map[uint32]string{2: "BIG"}, true, 0, false},
		{"first listing fails", 2, view("9"), [][]uint32{{2}}, map[uint32]string{2: hist2}, true, 1, false},
		{"second listing fails", 2, view("9"), [][]uint32{{2}}, map[uint32]string{2: hist2}, true, 2, false},
		{"second listing names a timeline whose history is missing", 2, view("9"), [][]uint32{{2}, {2, 3}}, map[uint32]string{2: hist2}, true, 0, false},
		{"data_directory unreadable", 2, view("9"), [][]uint32{{2}}, map[uint32]string{2: hist2}, true, 0, true},
	} {
		dd := filepath.Join(t.TempDir(), "data")
		if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		for m, body := range tc.files {
			if body == "BIG" {
				body = "# " + strings.Repeat("x", historyMaxBytes) + "\n" + hist2
			}
			if err := os.WriteFile(filepath.Join(dd, "pg_wal", fmt.Sprintf("%08X.history", m)), []byte(body), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		ddq := mockQuery{match: "data_directory", colName: "d", colOID: 25, value: dd}
		if tc.noDD {
			ddq = mockQuery{match: "data_directory", queryErr: "boom"}
			t.Chdir(dd)
		}
		qs := append([]mockQuery{ddq}, tc.view...)
		c := NewLocalController(startMockPostgres(t, qs), slogDiscard())
		pool, err := c.connect(newCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		calls := 0
		old := listHistories
		listHistories = func(context.Context, rowQuerier) ([]uint32, error) {
			i := calls
			if i >= len(tc.lists) {
				i = len(tc.lists) - 1
			}
			calls++
			if calls == tc.failList {
				return nil, errors.New("boom")
			}
			return tc.lists[i], nil
		}
		err = c.crossCheckReplayed(newCtx(t), pool, tc.t)
		listHistories = old
		c.Close()
		if (err != nil) != tc.want {
			t.Errorf("%s: err = %v, want refusal %v", tc.name, err, tc.want)
		}
		// A refusal is either a sibling (R outside the lineage) or a read that
		// failed; both refuse, but only the second is errCrossCheckUnread. A guard
		// that swallowed a read error would still refuse as a sibling, so the kind
		// is asserted too.
		sibling := map[string]bool{
			"timeline 1 alone, R above it and still unknown":        true,
			"R a sibling of the lineage":                            true,
			"R above h* and still unknown after the second listing": true,
		}
		if wantUnread := tc.want && !sibling[tc.name]; err != nil && errors.Is(err, errCrossCheckUnread) != wantUnread {
			t.Errorf("%s: unreadable = %v, want %v: %v", tc.name, !wantUnread, wantUnread, err)
		}
		if err != nil {
			for _, w := range []string{"last_replayed_tli", "timeline"} {
				if !strings.Contains(err.Error(), w) {
					t.Errorf("%s: alert %q does not name %q", tc.name, err, w)
				}
			}
		}
	}
}

// A sibling R refuses the recorded timeline end to end: the member is not fresh.
func TestTimeline_SiblingReplayedTimelineRefuses(t *testing.T) {
	dd := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "pg_wal", "00000003.history"), []byte("1\t0/100\tx\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := listHistories
	listHistories = func(context.Context, rowQuerier) ([]uint32, error) { return []uint32{3}, nil }
	defer func() { listHistories = old }()
	p := filepath.Join(t.TempDir(), "tli.json")
	if err := writeTLIFile(p, rec(ctlSysID, 90, 3)); err != nil {
		t.Fatal(err)
	}
	qs := []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 0), {match: "received_tli", colName: "tli", colOID: 25, value: "n"},
		{match: "data_directory", colName: "d", colOID: 25, value: dd},
		{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"},
		{match: "last_replayed_tli", colName: "t", colOID: 25, value: "2"}}
	c := NewLocalController(startMockPostgres(t, qs), slogDiscard(), WithTimelineFile(p))
	got, err := c.Timeline(newCtx(t))
	c.Close()
	if err != nil || got != 0 {
		t.Errorf("timeline = %d, %v; want 0 (R=2 is a sibling of 1,3)", got, err)
	}
}

// viewAbsent answers the pg_stat_recovery probe as a 16 or 17 server does, for
// the no-receiver tests that reach the cross-check: an unanswered probe is a
// failed read, which refuses.
var viewAbsent = mockQuery{match: "to_regclass", colName: "r", colOID: 25, value: ""}

// R known but the history of h* unreadable: the member is NOT fresh, with a
// distinct refusal reason in the log, never a skipped check.
func TestTimeline_UnreadableCrossCheckRefuses(t *testing.T) {
	dd := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	old := listHistories
	listHistories = func(context.Context, rowQuerier) ([]uint32, error) { return []uint32{3}, nil }
	defer func() { listHistories = old }()
	p := filepath.Join(t.TempDir(), "tli.json")
	if err := writeTLIFile(p, rec(ctlSysID, 90, 3)); err != nil {
		t.Fatal(err)
	}
	qs := []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 1, 0, 0), {match: "received_tli", colName: "tli", colOID: 25, value: "n"},
		{match: "data_directory", colName: "d", colOID: 25, value: dd},
		{match: "to_regclass", colName: "r", colOID: 25, value: "pg_stat_recovery"},
		{match: "last_replayed_tli", colName: "t", colOID: 25, value: "2"}}
	var buf lockedBuf
	c := NewLocalController(startMockPostgres(t, qs), slog.New(slog.NewTextHandler(&buf, nil)), WithTimelineFile(p))
	got, err := c.Timeline(newCtx(t))
	c.Close()
	if err != nil || got != 0 {
		t.Errorf("timeline = %d, %v; want 0 (00000003.history is missing, R=2 cannot be placed)", got, err)
	}
	if s := buf.String(); !strings.Contains(s, "replayed-unreadable") || !strings.Contains(s, "level=WARN") {
		t.Errorf("the refusal was not logged at WARN with its reason:\n%s", s)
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
		{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard())
	t.Cleanup(c.Close)
	if got, err := c.Timeline(newCtx(t)); err != nil || got != 3 {
		t.Fatalf("after the override: timeline = %d, %v; want 3", got, err)
	}
	// An unreachable server is an error, not a write.
	if err := OverrideTimeline(newCtx(t), "postgres://%zz", "m1", 3, log); err == nil {
		t.Error("an unparsable URI was accepted")
	}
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
		err := OverrideTimeline(newCtx(t), startMockPostgres(t, tc.qs), "m1", 3, log)
		if err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%s: err = %v; want one containing %q", tc.name, err, tc.want)
		}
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
	bad := NewLocalController("postgres://%zz", slogDiscard())
	if err := bad.CheckPrivileges(newCtx(t)); err == nil || errors.Is(err, ErrPrivileges) {
		t.Errorf("unparsable URI: %v; want a connection error that is not a privilege refusal", err)
	}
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
		got, err := parseHistory([]byte(tc.data), tc.child)
		if (err != nil) != tc.bad {
			t.Errorf("%s: err = %v; want error %v", tc.name, err, tc.bad)
		}
		if !tc.bad && fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%s: entries = %v; want %v", tc.name, got, tc.want)
		}
	}
}

// A member is admitted on T only while the files of pg_wal hold no valid WAL
// past the switch point the higher timeline's history records for T; with WAL
// there, with a scan that cannot decide, or with nothing known, it is refused.
func TestLowerBound_TimelineZeroIsRefusedWhenEveryFactIsZero(t *testing.T) {
	// parseControlFacts accepts 0 for all three lower bounds, so no other case
	// of lowerBound can refuse timeline 0 here: only its own case does.
	f := controlFacts{SystemID: ctlSysID}
	err := f.lowerBound(0)
	if err == nil || !strings.Contains(err.Error(), "timeline 0") {
		t.Fatalf("lowerBound(0) with all-zero facts = %v; want a refusal naming timeline 0", err)
	}
	if err := f.lowerBound(1); err != nil {
		t.Errorf("lowerBound(1) with all-zero facts = %v; want nil", err)
	}
}

func TestLowerBound_AncestorTimelineAdmission(t *testing.T) {
	mk := func(sw map[uint32]uint64) controlFacts {
		return controlFacts{SystemID: ctlSysID, CheckpointLSN: 100, CheckpointTLI: 2, WaldirMaxTLI: 3, Lineage: lineage{Switch: sw, scan: noWAL}}
	}
	scanning := func(holds bool, err error) controlFacts {
		return controlFacts{SystemID: ctlSysID, CheckpointLSN: 100, CheckpointTLI: 2, WaldirMaxTLI: 3, Lineage: lineage{Switch: map[uint32]uint64{2: 50}, scan: func(string, uint32, []uint32, uint64, walGeom) (bool, error) { return holds, err }}}
	}
	for _, tc := range []struct {
		name  string
		facts controlFacts
		tli   uint32
		ok    bool
	}{
		{"no WAL past the switch point", mk(map[uint32]uint64{2: 50}), 2, true},
		{"T is not a parent in the history", mk(map[uint32]uint64{1: 50}), 2, false},
		{"no lineage", controlFacts{SystemID: ctlSysID, CheckpointTLI: 2, WaldirMaxTLI: 3}, 2, false},
		{"still refused below the checkpoint", controlFacts{CheckpointTLI: 3, WaldirMaxTLI: 4, Lineage: lineage{Switch: map[uint32]uint64{2: 50}, scan: noWAL}}, 2, false},
		{"WAL past the switch point", scanning(true, nil), 2, false},
		{"a scan that cannot decide", scanning(false, errWalShort), 2, false},
		{"the highest timeline needs no proof", mk(nil), 3, true},
	} {
		if err := tc.facts.lowerBound(tc.tli); (err == nil) != tc.ok {
			t.Errorf("%s: lowerBound(%d) = %v; want ok=%v", tc.name, tc.tli, err, tc.ok)
		}
	}
}

// End to end: the history file and the WAL files are read from pg_wal under the
// data directory. A segment on T+1 without its history file stays refused. A
// valid file of T (rule 1) or of T+1 (rule 0) past S refuses the member; S is
// here at the start of segment 5, so segment 5 is already at or after S and
// segment 4 is below it.
func TestTimeline_CatchingUpMemberKeepsItsTimelineUntilItCrossesTheSwitchPoint(t *testing.T) {
	const history = "2\t0/5000000\tno recovery target specified\n"
	for _, tc := range []struct {
		name    string
		history string      // "" = no file
		files   [][2]uint64 // {timeline named, segment}: a valid first page of that timeline
		want    uint32
	}{
		{"parent, no WAL past S", history, nil, 2},
		{"parent, a T file below S", history, [][2]uint64{{2, 4}}, 2},
		{"parent, a T file at S", history, [][2]uint64{{2, 5}}, 0},
		{"parent, a T file past S", history, [][2]uint64{{2, 6}}, 0},
		{"parent, a T+1 file past S", history, [][2]uint64{{3, 6}}, 0},
		{"segment on T+1 without T+1.history", "", nil, 0},
		{"unreadable history", "garbage\n", nil, 0},
	} {
		dd := t.TempDir()
		useGeometry(t, dd, "17", 16<<20, 8192)
		if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
			t.Fatal(err)
		}
		for _, f := range tc.files {
			g := walGeom{Seg: 16 << 20, Blk: 8192, Magic: xlogPageMagic}
			if err := os.WriteFile(filepath.Join(dd, "pg_wal", walFileName(uint32(f[0]), f[1], g.Seg)), newSeg(g, uint32(f[0]), f[1]).bytes(), 0o600); err != nil {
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
			{match: "weft-server-major", colName: "g", colOID: 25, value: "170000"},
			walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 3),
			{match: "data_directory", colName: "d", colOID: 25, value: dd},
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard(), WithTimelineFile(p))
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != tc.want {
			t.Errorf("%s: timeline = %d, %v; want %d", tc.name, got, err, tc.want)
		}
	}
}

// PostgreSQL creates the first segment of the new timeline BEFORE writing its
// .history file (xlog.c, REL_17_STABLE). After a crash in that window pg_wal holds
// a segment on T+1 and no T+1.history: the member must be refused (not fresh),
// never announced as T+1 and never as T.
func TestTimeline_SegmentOnNextTimelineWithoutHistoryIsNotFresh(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		file         func(p string)
	}{
		{"record names T", "mismatch", func(p string) { _ = writeTLIFile(p, rec(ctlSysID, 100, 2)) }},
		{"no record", "absent", nil},
	} {
		p := filepath.Join(t.TempDir(), "tli.json")
		if tc.file != nil {
			tc.file(p)
		}
		// waldirMax 3: pg_ls_waldir names a segment on timeline 3 (the query counts
		// segment names as well as .history files); the checkpoint is on 2.
		c := NewLocalController(startMockPostgres(t, []mockQuery{walGate("t"), ctlAnswer(ctlSysID, 100, 2, 2, 3),
			{match: "received_tli", colName: "tli", colOID: 25, value: "n"}, viewAbsent}), slogDiscard(), WithTimelineFile(p))
		before := refusals(t, tc.reason)
		got, err := c.Timeline(newCtx(t))
		c.Close()
		if err != nil || got != 0 {
			t.Errorf("%s: timeline = %d, %v; want 0 (refused, not fresh): neither 2 nor 3", tc.name, got, err)
		}
		if refusals(t, tc.reason) != before+1 {
			t.Errorf("%s: the %q refusal was not counted: refused by another gate", tc.name, tc.reason)
		}
	}
	if !strings.Contains(controlQuery, `[.]history`) || !strings.Contains(controlQuery, `{24}`) {
		t.Error("the pg_wal scan must name segments as well as .history files")
	}
}

// listHistories reads the history timelines from pg_wal, in hex, and refuses an
// unreadable answer or a name that is not a timeline.
func TestListHistories(t *testing.T) {
	for _, tc := range []struct {
		name string
		q    mockQuery
		want []uint32
		bad  bool
	}{
		{"none", mockQuery{match: "pg_ls_waldir", colName: "h", colOID: 25, value: ""}, nil, false},
		{"two", mockQuery{match: "pg_ls_waldir", colName: "h", colOID: 25, value: "00000002 0000000A"}, []uint32{2, 10}, false},
		{"not hex", mockQuery{match: "pg_ls_waldir", colName: "h", colOID: 25, value: "0000000Z"}, nil, true},
		{"query error", mockQuery{match: "pg_ls_waldir", queryErr: "boom"}, nil, true},
	} {
		c := NewLocalController(startMockPostgres(t, []mockQuery{tc.q}), slogDiscard())
		pool, err := c.connect(newCtx(t))
		if err != nil {
			t.Fatal(err)
		}
		got, err := listHistories(newCtx(t), pool)
		c.Close()
		if (err != nil) != tc.bad || fmt.Sprint(got) != fmt.Sprint(tc.want) {
			t.Errorf("%s: %v, %v; want %v, error %v", tc.name, got, err, tc.want, tc.bad)
		}
	}
}
