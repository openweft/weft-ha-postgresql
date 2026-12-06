package postgres

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"syscall"
	"testing"

	lin "github.com/openweft/weft-ha-postgresql/internal/lineage"
)

// Guards of the lineage binding on the node (SUPERVISOR.md:2819-2843 @
// 0690cd189709dc39830b268e71a2a889bf9bbcc3): every refusal below is driven by a
// real fault (an unparsable URI, a damaged file, a read-only directory, a refusing
// server) and asserted on the returned error and on the state left behind.

const dirMarker = "\x00dir" // a pg_wal entry that is a directory, not a file

// noConn is a controller that cannot reach any server and has no data directory.
func noConn() *LocalController {
	return &LocalController{log: slogDiscard(), connURI: "postgres://h:badport/db"}
}

// mockCtl is a controller on a mock server answering `answers`, with the given data directory.
func mockCtl(t *testing.T, answers []mockQuery, dd string) *LocalController {
	t.Helper()
	c := NewLocalController(startMockPostgres(t, answers), slogDiscard())
	t.Cleanup(c.Close)
	c.dataDirPath = dd
	return c
}

func readOnlyDir(t *testing.T, dir string) {
	t.Helper()
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("needs a non-root POSIX user to make a directory unwritable")
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })
}

func walDir(t *testing.T, wal map[string]string) string {
	t.Helper()
	dd := filepath.Join(t.TempDir(), "pgdata")
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	for n, body := range wal {
		p := filepath.Join(dd, "pg_wal", n)
		if body == dirMarker {
			if err := os.Mkdir(p, 0o700); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dd
}

func damageLineage(t *testing.T, dd string) {
	t.Helper()
	if err := os.WriteFile(lin.Path(dd), []byte("not a lineage list\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

func tokens(t *testing.T) (lin.Token, lin.Token) {
	t.Helper()
	a, err := lin.NewToken("n1", 3)
	if err != nil {
		t.Fatal(err)
	}
	b, err := lin.NewToken("n2", 4)
	if err != nil {
		t.Fatal(err)
	}
	return a, b
}

func listOf(t *testing.T, dd string) lin.List {
	t.Helper()
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func wantErr(t *testing.T, what string, err error) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: no error", what)
	}
}

func TestNoDataDirectory_EveryEntryPointRefuses(t *testing.T) {
	ctx := context.Background()
	c := noConn()
	tok, _ := tokens(t)
	_, err := c.dataDirectory(ctx)
	wantErr(t, "dataDirectory", err)
	_, err = c.Lineage(ctx)
	wantErr(t, "Lineage", err)
	_, err = c.BindLineage(ctx)
	wantErr(t, "BindLineage", err)
	// The refusal is the data directory's own, not the "pending entry changed"
	// verdict an empty path would reach.
	for _, k := range []BindKind{BindBound, BindCancelled} {
		err := c.CommitLineage(ctx, BindResult{Kind: k, Token: tok, TLI: 2})
		wantErr(t, "CommitLineage", err)
		if errors.Is(err, ErrLineageUncertain) {
			t.Errorf("CommitLineage kind %v: err = %v; want the data directory error", k, err)
		}
	}
	_, err = c.Holes(ctx)
	wantErr(t, "Holes", err)
	_, _, _, err = c.CurrentSwitch(ctx)
	wantErr(t, "CurrentSwitch", err)
	wantErr(t, "AdoptToken", c.AdoptToken(ctx, 2, tok))
	_, err = c.AdoptLineage(ctx, nil)
	wantErr(t, "AdoptLineage", err)
	wantErr(t, "RecordPending", c.RecordPending(ctx, tok, 1, 1))
	// The connection failure itself, not the statement that would follow it.
	if err := c.StopStreaming(ctx); err == nil || !strings.Contains(err.Error(), "parse postgres uri") {
		t.Errorf("StopStreaming: err = %v; want the connection error", err)
	}
}

func TestDataDirectory_AskedOfTheServerWhenNotNamed(t *testing.T) {
	dd := walDir(t, nil)
	c := mockCtl(t, []mockQuery{{match: "data_directory", colName: "current_setting", colOID: 25, value: dd}}, "")
	got, err := c.dataDirectory(newCtx(t))
	if err != nil || got != dd {
		t.Fatalf("dataDirectory = %q, %v; want %q", got, err, dd)
	}
	refusing := mockCtl(t, nil, "")
	if _, err := refusing.dataDirectory(newCtx(t)); err == nil {
		t.Fatal("a server that refuses data_directory gave a path")
	}
}

func TestPgState(t *testing.T) {
	ctx := newCtx(t)
	for _, v := range []string{"t", "f"} {
		c := mockCtl(t, []mockQuery{{match: "SELECT pg_is_in_recovery()", colName: "pg_is_in_recovery", colOID: 16, value: v}}, "")
		up, rec, err := c.pgState(ctx, t.TempDir())
		if err != nil || !up || rec != (v == "t") {
			t.Errorf("answer %q: pgState = %v, %v, %v", v, up, rec, err)
		}
	}
	// A server that does not answer, with no postmaster.pid: down. Unreachable too.
	for name, c := range map[string]*LocalController{"refusing": mockCtl(t, nil, ""), "unreachable": noConn()} {
		up, rec, err := c.pgState(ctx, t.TempDir())
		if err != nil || up || rec {
			t.Errorf("%s, no postmaster.pid: pgState = %v, %v, %v; want down", name, up, rec, err)
		}
	}
	// A server that does not answer while the postmaster is alive is uncertain.
	alive := t.TempDir()
	if err := os.WriteFile(filepath.Join(alive, "postmaster.pid"), []byte(itoa(os.Getpid())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mockCtl(t, nil, "").pgState(ctx, alive); !errors.Is(err, ErrLineageUncertain) {
		t.Errorf("live postmaster, SQL refused: err = %v; want ErrLineageUncertain", err)
	}
	// An unreadable postmaster.pid is uncertain too.
	unreadable := t.TempDir()
	if err := os.Mkdir(filepath.Join(unreadable, "postmaster.pid"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := mockCtl(t, nil, "").pgState(ctx, unreadable); !errors.Is(err, ErrLineageUncertain) {
		t.Errorf("unreadable postmaster.pid: err = %v; want ErrLineageUncertain", err)
	}
}

func itoa(n int) string {
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{byte('0' + n%10)}, b...)
	}
	return string(b)
}

func TestPostmasterAlive(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("POSIX signals")
	}
	dead := exec.Command("true")
	if err := dead.Run(); err != nil {
		t.Skipf("no true(1): %v", err)
	}
	for _, tc := range []struct {
		name, content string
		dir           bool
		alive, fail   bool
	}{
		{name: "absent"},
		{name: "unreadable", dir: true, fail: true},
		{name: "not a number", content: "abc\n", fail: true},
		{name: "empty", content: "", fail: true},
		{name: "zero", content: "0\n", fail: true},
		{name: "negative", content: "-5\n", fail: true},
		{name: "own process", content: itoa(os.Getpid()) + "\n/data\n", alive: true},
		{name: "init: signal refused, still alive", content: "1\n", alive: true},
		{name: "reaped process", content: itoa(dead.Process.Pid) + "\n"},
	} {
		dd := t.TempDir()
		switch {
		case tc.dir:
			if err := os.Mkdir(filepath.Join(dd, "postmaster.pid"), 0o700); err != nil {
				t.Fatal(err)
			}
		case tc.name != "absent":
			if err := os.WriteFile(filepath.Join(dd, "postmaster.pid"), []byte(tc.content), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		alive, err := postmasterAlive(dd)
		if (err != nil) != tc.fail || alive != tc.alive {
			t.Errorf("%s: postmasterAlive = %v, %v; want alive=%v, fail=%v", tc.name, alive, err, tc.alive, tc.fail)
		}
	}

	// An unreadable file is reported as the read error itself, not as a pid
	// that could not be parsed.
	dd := t.TempDir()
	if err := os.Mkdir(filepath.Join(dd, "postmaster.pid"), 0o700); err != nil {
		t.Fatal(err)
	}
	var pe *os.PathError
	if _, err := postmasterAlive(dd); !errors.As(err, &pe) {
		t.Errorf("unreadable postmaster.pid: err = %v; want the read error", err)
	}

	// Every answer of the probe, through the seam.
	dd = t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "postmaster.pid"), []byte("4242\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	saved := killFn
	defer func() { killFn = saved }()
	boom := errors.New("probe broke")
	for _, tc := range []struct {
		name  string
		probe error
		alive bool
		err   error
	}{
		{"delivered", nil, true, nil},
		{"no such process", syscall.ESRCH, false, nil},
		{"not ours to signal", syscall.EPERM, true, nil},
		{"anything else", boom, false, boom},
	} {
		killFn = func(pid int, sig syscall.Signal) error {
			if pid != 4242 || sig != 0 {
				t.Errorf("%s: probed pid %d with signal %d; want 4242 and 0", tc.name, pid, sig)
			}
			return tc.probe
		}
		alive, err := postmasterAlive(dd)
		if alive != tc.alive || !errors.Is(err, tc.err) {
			t.Errorf("%s: postmasterAlive = %v, %v; want %v, %v", tc.name, alive, err, tc.alive, tc.err)
		}
	}
}

func TestWalTLI(t *testing.T) {
	for _, tc := range []struct {
		name, suffix string
		hexLen       int
		want         uint32
		ok           bool
	}{
		{"00000002.history", ".history", 8, 2, true},
		{"0000000F.history", ".history", 8, 15, true},
		{"FFFFFFFF.history", ".history", 8, 0xFFFFFFFF, true},
		{"00000000.history", ".history", 8, 0, true},
		{"000000020000000000000004", "", 24, 2, true},
		{"00000002000000000000000A.partial", ".partial", 24, 2, true},
		{"00000002.history", "", 24, 0, false},
		{"0000000a.history", ".history", 8, 0, false},
		{"0000000G.history", ".history", 8, 0, false},
		{"0000000/.history", ".history", 8, 0, false},
		{"0000000:.history", ".history", 8, 0, false},
		{"0000000@.history", ".history", 8, 0, false},
		{"0000000.history", ".history", 8, 0, false},
		{"000000002.history", ".history", 8, 0, false},
		{"00000002.partial", ".history", 8, 0, false},
		{"00000002", ".history", 8, 0, false},
		{"00000002000000000000000g", "", 24, 0, false},
		{"0000000200000000000000044", "", 24, 0, false},
		{"00000002000000000000004", "", 24, 0, false},
	} {
		got, ok := walTLI(tc.name, tc.suffix, tc.hexLen)
		if got != tc.want || ok != tc.ok {
			t.Errorf("walTLI(%q, %q, %d) = %d, %v; want %d, %v", tc.name, tc.suffix, tc.hexLen, got, ok, tc.want, tc.ok)
		}
	}
}

func TestScanBind(t *testing.T) {
	const hist2 = "1\t0/4000000\tno recovery target specified\n"
	for _, tc := range []struct {
		name      string
		wal       map[string]string
		bound     bool
		tli       uint32
		sw        uint64
		stray     int
		uncertain bool
	}{
		{name: "nothing above the parent", wal: map[string]string{"000000010000000000000004": "x", "00000001.history": "x"}},
		{name: "segment and partial without history are stray", wal: map[string]string{seg2: "x", seg2 + ".partial": "x", "000000010000000000000004": "x"}, stray: 2},
		{name: "history and segment bind", wal: map[string]string{"00000002.history": hist2, seg2: "x"}, bound: true, tli: 2, sw: 0x4000000},
		{name: "switch exactly at P binds", wal: map[string]string{"00000002.history": "1\t0/5000000\tx\n", seg2: "x"}, bound: true, tli: 2, sw: 0x5000000},
		{name: "switch beyond P", wal: map[string]string{"00000002.history": "1\t0/5000001\tx\n", seg2: "x"}, uncertain: true},
		{name: "two histories", wal: map[string]string{"00000002.history": hist2, "00000003.history": "1\t0/4000000\tx\n2\t0/4000100\tx\n"}, uncertain: true},
		{name: "history of another parent", wal: map[string]string{"00000003.history": "2\t0/4000000\tx\n"}, uncertain: true},
		{name: "segment of another timeline", wal: map[string]string{"00000002.history": hist2, seg3: "x"}, uncertain: true},
		{name: "partial of another timeline", wal: map[string]string{"00000002.history": hist2, seg3 + ".partial": "x"}, uncertain: true},
		{name: "empty history", wal: map[string]string{"00000002.history": ""}, uncertain: true},
		{name: "unreadable history", wal: map[string]string{"00000002.history": dirMarker}, uncertain: true},
		{name: "damaged history", wal: map[string]string{"00000002.history": "garbage\n"}, uncertain: true},
	} {
		sc, err := scanBind(walDir(t, tc.wal), 1, pendingP)
		if tc.uncertain {
			if !errors.Is(err, ErrLineageUncertain) {
				t.Errorf("%s: err = %v; want ErrLineageUncertain", tc.name, err)
			}
			continue
		}
		if err != nil || sc.bound != tc.bound || sc.tli != tc.tli || sc.switchPoint != tc.sw || len(sc.stray) != tc.stray {
			t.Errorf("%s: scanBind = %+v, %v", tc.name, sc, err)
		}
	}
	if _, err := scanBind(filepath.Join(t.TempDir(), "absent"), 1, pendingP); !errors.Is(err, ErrLineageUncertain) {
		t.Errorf("no pg_wal: err = %v; want ErrLineageUncertain", err)
	}
}

func TestQuarantine(t *testing.T) {
	warned := 0
	warn := func(string, ...any) { warned++ }

	// Nothing to move: no directory is created.
	dd := walDir(t, nil)
	if err := quarantine(dd, nil, warn); err != nil {
		t.Fatalf("empty quarantine: %v", err)
	}
	if _, err := os.Stat(dd + ".weft-quarantine"); !errors.Is(err, os.ErrNotExist) || warned != 0 {
		t.Errorf("empty quarantine left %v, warned %d times", err, warned)
	}

	// The destination cannot be created.
	dd = walDir(t, map[string]string{seg2: "x"})
	if err := os.WriteFile(dd+".weft-quarantine", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := quarantine(dd, []string{seg2}, warn); err == nil || !strings.HasPrefix(err.Error(), "quarantine: ") {
		t.Errorf("quarantine into a file: err = %v; want the directory creation error", err)
	}
	if _, err := os.Stat(filepath.Join(dd, "pg_wal", seg2)); err != nil {
		t.Errorf("the segment moved although the destination failed: %v", err)
	}

	// A file that is not there.
	dd = walDir(t, nil)
	err := quarantine(dd, []string{seg2}, warn)
	if err == nil || !strings.Contains(err.Error(), seg2) {
		t.Errorf("quarantine of a missing file: err = %v; want it to name %s", err, seg2)
	}

	// Each durability step is reported.
	boom := errors.New("fsync refused")
	for call := 1; call <= 2; call++ {
		dd = walDir(t, map[string]string{seg2: "x"})
		n := 0
		saved := syncDirFn
		syncDirFn = func(string) error {
			n++
			if n == call {
				return boom
			}
			return nil
		}
		err := quarantine(dd, []string{seg2}, warn)
		syncDirFn = saved
		if !errors.Is(err, boom) {
			t.Errorf("sync call %d failing: err = %v; want the sync error", call, err)
		}
	}

	// And the success path warns once and moves the file.
	dd = walDir(t, map[string]string{seg2: "x"})
	warned = 0
	if err := quarantine(dd, []string{seg2}, warn); err != nil || warned != 1 {
		t.Errorf("quarantine = %v, warned %d times; want nil and once", err, warned)
	}
}

func TestEnsureStandbySignal(t *testing.T) {
	boom := errors.New("refused")
	dd := walDir(t, nil)
	if err := ensureStandbySignal(dd); err != nil {
		t.Fatalf("ensureStandbySignal: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dd, "standby.signal")); err != nil {
		t.Errorf("no standby.signal: %v", err)
	}
	if err := ensureStandbySignal(dd); err != nil {
		t.Errorf("second call: %v", err)
	}
	if err := ensureStandbySignal(filepath.Join(t.TempDir(), "absent")); err == nil {
		t.Error("a missing data directory gave a standby.signal")
	}

	savedSync, savedClose, savedDir := syncFileFn, closeFileFn, syncDirFn
	t.Cleanup(func() { syncFileFn, closeFileFn, syncDirFn = savedSync, savedClose, savedDir })
	syncFileFn = func(*os.File) error { return boom }
	if err := ensureStandbySignal(walDir(t, nil)); !errors.Is(err, boom) {
		t.Errorf("file sync refused: err = %v", err)
	}
	syncFileFn = savedSync
	closeFileFn = func(f *os.File) error { _ = f.Close(); return boom }
	if err := ensureStandbySignal(walDir(t, nil)); !errors.Is(err, boom) {
		t.Errorf("close refused: err = %v", err)
	}
	closeFileFn = savedClose
	syncDirFn = func(string) error { return boom }
	if err := ensureStandbySignal(walDir(t, nil)); !errors.Is(err, boom) {
		t.Errorf("directory sync refused: err = %v", err)
	}
}

func TestReadHistoryFile(t *testing.T) {
	prefix := "1\t0/4000000\t"
	fill := func(total int) string {
		return prefix + strings.Repeat("x", total-len(prefix)-1) + "\n"
	}
	dd := walDir(t, map[string]string{
		"00000002.history": fill(historyMaxBytes),
		"00000003.history": fill(historyMaxBytes + 1),
		"00000004.history": dirMarker,
	})
	h, err := readHistoryFile(dd, 2)
	if err != nil || len(h) != 1 || h[0].TLI != 1 || h[0].Switch != 0x4000000 {
		t.Errorf("a history of exactly the maximum: %v, %v", h, err)
	}
	if _, err := readHistoryFile(dd, 3); err == nil || !strings.Contains(err.Error(), "larger") {
		t.Errorf("a history one byte over the maximum: err = %v", err)
	}
	if _, err := readHistoryFile(dd, 4); err == nil {
		t.Error("a directory read as a history file")
	}
	if _, err := readHistoryFile(dd, 5); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("an absent history: err = %v; want not exist", err)
	}
}

func timelineAnswer(v string) mockQuery {
	return mockQuery{match: "pg_stat_wal_receiver", colName: "coalesce", colOID: 25, value: v}
}

func TestHoles(t *testing.T) {
	ctx := newCtx(t)
	tok, _ := tokens(t)
	hist := map[string]string{"00000002.history": "1\t0/4000000\tx\n"}

	dd := walDir(t, hist)
	got, err := mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, dd).Holes(ctx)
	if err != nil || len(got) != 1 || got[0] != (Hole{TLI: 2, Parent: 1, Switch: 0x4000000}) {
		t.Errorf("Holes = %v, %v; want timeline 2 uncovered", got, err)
	}
	if err := lin.Save(lin.Path(dd), lin.List{{TLI: 2, Token: tok}}); err != nil {
		t.Fatal(err)
	}
	if got, err := mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, dd).Holes(ctx); err != nil || len(got) != 0 {
		t.Errorf("Holes with the timeline bound = %v, %v; want none", got, err)
	}

	// Timeline 1 and unknown (0) need no token and no history file.
	for _, ans := range []string{"w00000001", ""} {
		got, err := mockCtl(t, []mockQuery{timelineAnswer(ans)}, walDir(t, nil)).Holes(ctx)
		if err != nil || got != nil {
			t.Errorf("answer %q: Holes = %v, %v; want nil, nil", ans, got, err)
		}
	}
	// The timeline cannot be read.
	if _, err := mockCtl(t, nil, walDir(t, hist)).Holes(ctx); err == nil {
		t.Error("Holes with a refusing server: no error")
	}
	// A damaged list.
	bad := walDir(t, hist)
	damageLineage(t, bad)
	if _, err := mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, bad).Holes(ctx); err == nil {
		t.Error("Holes with a damaged list: no error")
	}
	// A missing history file.
	if _, err := mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, walDir(t, nil)).Holes(ctx); err == nil {
		t.Error("Holes without the history file: no error")
	}
}

func TestCurrentSwitch(t *testing.T) {
	ctx := newCtx(t)
	hist := map[string]string{"00000002.history": "1\t0/4000000\tx\n"}
	tli, parent, sw, err := mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, walDir(t, hist)).CurrentSwitch(ctx)
	if err != nil || tli != 2 || parent != 1 || sw != 0x4000000 {
		t.Errorf("CurrentSwitch = %d, %d, %#x, %v", tli, parent, sw, err)
	}
	tli, parent, sw, err = mockCtl(t, []mockQuery{timelineAnswer("w00000001")}, walDir(t, nil)).CurrentSwitch(ctx)
	if err != nil || tli != 1 || parent != 0 || sw != 0 {
		t.Errorf("timeline 1: CurrentSwitch = %d, %d, %#x, %v; want 1, 0, 0, nil", tli, parent, sw, err)
	}
	tli, _, _, err = mockCtl(t, []mockQuery{timelineAnswer("")}, walDir(t, nil)).CurrentSwitch(ctx)
	if err != nil || tli != 0 {
		t.Errorf("unknown timeline: CurrentSwitch = %d, %v; want 0, nil", tli, err)
	}
	if _, _, _, err = mockCtl(t, nil, walDir(t, hist)).CurrentSwitch(ctx); err == nil {
		t.Error("a refusing server: no error")
	}
	if _, _, _, err = mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, walDir(t, nil)).CurrentSwitch(ctx); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("no history file: err = %v; want the open error", err)
	}
	// A data directory the server does not give is that failure, not the
	// absence of a history file under an empty path.
	if _, _, _, err = mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, "").CurrentSwitch(ctx); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Errorf("unknown data directory: err = %v; want the data directory error", err)
	}
	if _, err = mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, "").Holes(ctx); err == nil || errors.Is(err, os.ErrNotExist) {
		t.Errorf("Holes, unknown data directory: err = %v; want the data directory error", err)
	}
	_, _, _, err = mockCtl(t, []mockQuery{timelineAnswer("w00000002")}, walDir(t, map[string]string{"00000002.history": "# nothing\n"})).CurrentSwitch(ctx)
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Errorf("an empty history: err = %v; want it to say so", err)
	}
}

func TestRecordPending_Refusals(t *testing.T) {
	ctx := newCtx(t)
	tok, _ := tokens(t)
	grant := promotePrivAnswer("t", "")

	// The restore_command refusal comes first and writes nothing.
	dd := walDir(t, nil)
	c := mockCtl(t, []mockQuery{restoreAnswer("cp x y", ""), grant}, dd)
	if err := c.RecordPending(ctx, tok, 1, pendingP); !errors.Is(err, ErrRestoreCommand) {
		t.Errorf("restore_command set: err = %v; want ErrRestoreCommand", err)
	}
	// The privilege refusal.
	c = mockCtl(t, []mockQuery{promotePrivAnswer("f", "")}, dd)
	if err := c.RecordPending(ctx, tok, 1, pendingP); !errors.Is(err, ErrPrivileges) {
		t.Errorf("EXECUTE not granted: err = %v; want ErrPrivileges", err)
	}
	if _, err := os.Stat(lin.Path(dd)); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("a refused promotion wrote the list: %v", err)
	}
	// The data directory is asked of the server, which refuses.
	c = mockCtl(t, []mockQuery{grant}, "")
	if err := c.RecordPending(ctx, tok, 1, pendingP); err == nil {
		t.Error("no data directory: no error")
	}
	// A damaged list.
	bad := walDir(t, nil)
	damageLineage(t, bad)
	if err := mockCtl(t, []mockQuery{grant}, bad).RecordPending(ctx, tok, 1, pendingP); err == nil {
		t.Error("a damaged list: no error")
	}
	// A pending entry already there.
	c0, dd0, _ := bindNode(t, false, false, nil)
	_ = c0
	if err := mockCtl(t, []mockQuery{grant}, dd0).RecordPending(ctx, tok, 1, pendingP); err == nil {
		t.Error("a second pending entry: no error")
	}
	// And the plain case records one.
	ok := walDir(t, nil)
	if err := mockCtl(t, []mockQuery{grant}, ok).RecordPending(ctx, tok, 1, pendingP); err != nil {
		t.Fatalf("RecordPending: %v", err)
	}
	if pe, found := listOf(t, ok).Pending(); !found || pe.Token != tok || pe.Parent != 1 || pe.P != pendingP {
		t.Errorf("pending entry = %+v, %v", pe, found)
	}
}

func TestLineage_DamagedIsAnError(t *testing.T) {
	dd := walDir(t, nil)
	damageLineage(t, dd)
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	if _, err := c.Lineage(context.Background()); err == nil {
		t.Error("a damaged list read as a list")
	}
	if _, err := c.BindLineage(context.Background()); err == nil {
		t.Error("BindLineage on a damaged list: no error")
	}
	tok, _ := tokens(t)
	if err := c.CommitLineage(context.Background(), BindResult{Kind: BindBound, Token: tok, TLI: 2}); err == nil {
		t.Error("CommitLineage on a damaged list: no error")
	}
	if err := c.AdoptToken(context.Background(), 2, tok); err == nil {
		t.Error("AdoptToken on a damaged list: no error")
	}
	if _, err := c.AdoptLineage(context.Background(), nil); err == nil {
		t.Error("AdoptLineage on a damaged list: no error")
	}
}

func TestBindLineage_StateErrorIsReturned(t *testing.T) {
	c, _, _ := bindNode(t, false, false, nil)
	c.stateFn = func(context.Context) (bool, bool, error) { return false, false, errTestBoom }
	if _, err := c.BindLineage(context.Background()); !errors.Is(err, errTestBoom) {
		t.Errorf("err = %v; want the state error", err)
	}
}

func TestBindLineage_UpWithoutNewTimelineIsUncertain(t *testing.T) {
	c, _, _ := bindNode(t, true, false, nil)
	if _, err := c.BindLineage(context.Background()); !errors.Is(err, ErrLineageUncertain) {
		t.Errorf("err = %v; want ErrLineageUncertain", err)
	}
}

func TestCommitLineage(t *testing.T) {
	ctx := context.Background()

	// Nothing to apply for the other kinds, and no data directory needed.
	tok, other := tokens(t)
	for _, k := range []BindKind{BindNone, BindWait} {
		if err := noConn().CommitLineage(ctx, BindResult{Kind: k, Token: tok}); err != nil {
			t.Errorf("kind %v: %v", k, err)
		}
	}

	// A bind that is not above the parent is refused and leaves the pending entry.
	c, dd, tok := bindNode(t, false, false, nil)
	if err := c.CommitLineage(ctx, BindResult{Kind: BindBound, Token: tok, TLI: 1}); err == nil {
		t.Error("binding timeline 1 over parent 1: no error")
	}
	if _, ok := listOf(t, dd).Pending(); !ok {
		t.Error("the pending entry went away with the refused bind")
	}
	// A pending entry of another token is a change since the decision.
	if err := c.CommitLineage(ctx, BindResult{Kind: BindBound, Token: other, TLI: 2}); !errors.Is(err, ErrLineageUncertain) {
		t.Errorf("another token: err = %v; want ErrLineageUncertain", err)
	}
	// No pending entry at all.
	if err := lin.Save(lin.Path(dd), nil); err != nil {
		t.Fatal(err)
	}
	if err := c.CommitLineage(ctx, BindResult{Kind: BindBound, Token: tok, TLI: 2}); !errors.Is(err, ErrLineageUncertain) {
		t.Errorf("no pending entry: err = %v; want ErrLineageUncertain", err)
	}

	// Cancelling a file that cannot be moved leaves the pending entry and no signal.
	c, dd, tok = bindNode(t, false, false, nil)
	if err := c.CommitLineage(ctx, BindResult{Kind: BindCancelled, Token: tok, stray: []string{seg2}}); err == nil {
		t.Error("quarantine of a missing file: no error")
	}
	if _, ok := listOf(t, dd).Pending(); !ok {
		t.Error("the pending entry was dropped although the quarantine failed")
	}
	if _, err := os.Stat(filepath.Join(dd, "standby.signal")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("standby.signal written although the quarantine failed: %v", err)
	}

	// Cancelling where standby.signal cannot be created.
	c, dd, tok = bindNode(t, false, false, nil)
	readOnlyDir(t, dd)
	if err := c.CommitLineage(ctx, BindResult{Kind: BindCancelled, Token: tok}); err == nil || !strings.HasPrefix(err.Error(), "standby.signal: ") {
		t.Errorf("no standby.signal possible: err = %v; want the creation error", err)
	}
	if _, ok := listOf(t, dd).Pending(); !ok {
		t.Error("the pending entry was dropped although standby.signal failed")
	}

	// standby.signal failing alone, the list being writable: the failure is its
	// own, and the pending entry stays.
	c, dd, tok = bindNode(t, false, false, nil)
	savedSync := syncFileFn
	syncBoom := errors.New("sync broke")
	syncFileFn = func(f *os.File) error { return syncBoom }
	err := c.CommitLineage(ctx, BindResult{Kind: BindCancelled, Token: tok})
	syncFileFn = savedSync
	if !errors.Is(err, syncBoom) {
		t.Errorf("standby.signal sync failure: err = %v; want %v", err, syncBoom)
	}
	if _, ok := listOf(t, dd).Pending(); !ok {
		t.Error("the pending entry was dropped although standby.signal failed to sync")
	}

	// A damaged list is the Load error, not an absent pending entry.
	c, dd, tok = bindNode(t, false, false, nil)
	if err := os.WriteFile(lin.Path(dd), []byte("not a lineage list\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := c.CommitLineage(ctx, BindResult{Kind: BindBound, Token: tok, TLI: 2}); err == nil || errors.Is(err, ErrLineageUncertain) {
		t.Errorf("damaged list: err = %v; want the load error", err)
	}

	// Cancelling where the list cannot be saved (standby.signal already there).
	c, dd, tok = bindNode(t, false, false, nil)
	if err := os.WriteFile(filepath.Join(dd, "standby.signal"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	readOnlyDir(t, dd)
	if err := c.CommitLineage(ctx, BindResult{Kind: BindCancelled, Token: tok}); err == nil {
		t.Error("an unwritable list: no error")
	}
	// Binding where the list cannot be saved.
	c, dd, tok = bindNode(t, false, false, nil)
	readOnlyDir(t, dd)
	if err := c.CommitLineage(ctx, BindResult{Kind: BindBound, Token: tok, TLI: 2}); err == nil {
		t.Error("an unwritable list at bind: no error")
	}
}

func TestAdoptToken_ForkAndWrite(t *testing.T) {
	ctx := context.Background()
	a, b := tokens(t)
	dd := walDir(t, nil)
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	if err := c.AdoptToken(ctx, 2, a); err != nil {
		t.Fatalf("AdoptToken: %v", err)
	}
	if got, ok := listOf(t, dd).Get(2); !ok || got != a {
		t.Errorf("list = %v", listOf(t, dd))
	}
	if err := c.AdoptToken(ctx, 2, b); !errors.Is(err, lin.ErrFork) {
		t.Errorf("a different token on the same id: err = %v; want ErrFork", err)
	}
	if got, _ := listOf(t, dd).Get(2); got != a {
		t.Error("the fork overwrote the bound token")
	}
}

func TestAdoptLineage(t *testing.T) {
	ctx := context.Background()
	a, b := tokens(t)
	dd := walDir(t, nil)
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	if err := lin.Save(lin.Path(dd), lin.List{{TLI: 2, Token: a}}); err != nil {
		t.Fatal(err)
	}

	// A fork writes nothing.
	if _, err := c.AdoptLineage(ctx, lin.List{{TLI: 2, Token: b}}); !errors.Is(err, lin.ErrFork) {
		t.Errorf("fork: err = %v; want ErrFork", err)
	}
	if got, _ := listOf(t, dd).Get(2); got != a {
		t.Error("the fork changed the list")
	}

	// A list with nothing new writes nothing: a read-only directory does not matter.
	t.Run("nothing new", func(t *testing.T) {
		d := walDir(t, nil)
		if err := lin.Save(lin.Path(d), lin.List{{TLI: 2, Token: a}}); err != nil {
			t.Fatal(err)
		}
		readOnlyDir(t, d)
		cc := &LocalController{log: slogDiscard(), dataDirPath: d}
		merged, err := cc.AdoptLineage(ctx, lin.List{{TLI: 2, Token: a}})
		if err != nil || len(merged) != 1 {
			t.Errorf("AdoptLineage = %v, %v; want the same single entry", merged, err)
		}
	})
	// A new timeline is saved; a pending entry of the leader is not adopted.
	merged, err := c.AdoptLineage(ctx, lin.List{{TLI: 3, Token: b}, {Pending: true, Parent: 3, P: 1, Token: b}})
	if err != nil || len(merged) != 2 {
		t.Fatalf("AdoptLineage = %v, %v; want two bound entries", merged, err)
	}
	if got := listOf(t, dd); len(got) != 2 || got[1].TLI != 3 {
		t.Errorf("saved list = %v", got)
	}
	// A new timeline that cannot be saved is an error.
	d := walDir(t, nil)
	readOnlyDir(t, d)
	cc := &LocalController{log: slogDiscard(), dataDirPath: d}
	if _, err := cc.AdoptLineage(ctx, lin.List{{TLI: 2, Token: a}}); err == nil {
		t.Error("an unwritable list: no error")
	}
}
