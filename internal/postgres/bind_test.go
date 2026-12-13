package postgres

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	lin "github.com/openweft/weft-ha-postgresql/internal/lineage"
)

const pendingP = 0x5000000 // the end of WAL announced by the pending entry

// bindNode builds a data directory holding a pending entry (parent 1, pendingP)
// and the given files of pg_wal, and a controller reading it.
func bindNode(t *testing.T, up, recovering bool, wal map[string]string) (*LocalController, string, lin.Token) {
	t.Helper()
	dd := filepath.Join(t.TempDir(), "pgdata")
	if err := os.MkdirAll(filepath.Join(dd, "pg_wal"), 0o700); err != nil {
		t.Fatal(err)
	}
	for n, body := range wal {
		if err := os.WriteFile(filepath.Join(dd, "pg_wal", n), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	tok, err := lin.NewToken("n1", 3)
	if err != nil {
		t.Fatal(err)
	}
	if err := lin.Save(lin.Path(dd), lin.List{{Pending: true, Parent: 1, P: pendingP, Token: tok}}); err != nil {
		t.Fatal(err)
	}
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	c.stateFn = func(context.Context) (bool, bool, error) { return up, recovering, nil }
	return c, dd, tok
}

const (
	seg2 = "000000020000000000000004"
	seg3 = "000000030000000000000004"
)

func TestBindLineage_NoPendingEntryIsNone(t *testing.T) {
	c, dd, _ := bindNode(t, false, false, nil)
	if err := lin.Save(lin.Path(dd), nil); err != nil {
		t.Fatal(err)
	}
	res, err := c.BindLineage(context.Background())
	if err != nil || res.Kind != BindNone {
		t.Fatalf("BindLineage = %+v, %v; want BindNone", res, err)
	}
}

func TestBindLineage_UpInRecoveryWaits(t *testing.T) {
	c, _, _ := bindNode(t, true, true, map[string]string{seg2: ""})
	res, err := c.BindLineage(context.Background())
	if err != nil || res.Kind != BindWait {
		t.Fatalf("BindLineage = %+v, %v; want BindWait", res, err)
	}
}

func TestBindLineage_TornTailBindsFromTheHistoryFile(t *testing.T) {
	// The segment of the new timeline stops short (a torn tail): only the history
	// file and the segment names decide.
	c, _, tok := bindNode(t, false, false, map[string]string{
		"00000002.history": "1\t0/4000000\tno recovery target specified\n",
		seg2:               "short",
	})
	res, err := c.BindLineage(context.Background())
	if err != nil {
		t.Fatalf("BindLineage: %v", err)
	}
	if res.Kind != BindBound || res.TLI != 2 || res.Switch != 0x4000000 || res.Parent != 1 || res.Token != tok {
		t.Fatalf("BindLineage = %+v; want bound on timeline 2 at 0/4000000", res)
	}
	if err := c.CommitLineage(context.Background(), res); err != nil {
		t.Fatalf("CommitLineage: %v", err)
	}
	l, _, err := lin.Load(lin.Path(c.dataDirPath))
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := l.Get(2); !ok || got != tok {
		t.Errorf("list after commit = %+v; want timeline 2 bound to %v", l, tok)
	}
	if _, ok := l.Pending(); ok {
		t.Error("pending entry remains after the bind")
	}
}

func TestBindLineage_SegmentWithoutHistoryCancelsAndQuarantines(t *testing.T) {
	for _, withSignal := range []bool{false, true} {
		name := "without standby.signal"
		if withSignal {
			name = "with standby.signal"
		}
		t.Run(name, func(t *testing.T) {
			c, dd, tok := bindNode(t, false, false, map[string]string{seg2: "x"})
			if withSignal {
				if err := os.WriteFile(filepath.Join(dd, "standby.signal"), nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			res, err := c.BindLineage(context.Background())
			if err != nil || res.Kind != BindCancelled || res.Token != tok {
				t.Fatalf("BindLineage = %+v, %v; want BindCancelled", res, err)
			}
			if err := c.CommitLineage(context.Background(), res); err != nil {
				t.Fatalf("CommitLineage: %v", err)
			}
			if _, err := os.Stat(filepath.Join(dd, "pg_wal", seg2)); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("the segment of the cancelled promotion is still in pg_wal (%v)", err)
			}
			moved, err := filepath.Glob(filepath.Join(dd+".weft-quarantine", "*", seg2))
			if err != nil || len(moved) != 1 {
				t.Errorf("quarantined copies = %v (%v), want exactly one", moved, err)
			}
			if _, err := os.Stat(filepath.Join(dd, "standby.signal")); err != nil {
				t.Errorf("standby.signal absent after the cancellation: %v", err)
			}
			l, _, err := lin.Load(lin.Path(dd))
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := l.Pending(); ok {
				t.Error("pending entry remains after the cancellation")
			}
		})
	}
}

func TestBindLineage_CancellationNeedsPostgresDown(t *testing.T) {
	// Up and not in recovery, no timeline above the parent: the cancellation is
	// not safe while the server runs.
	c, _, _ := bindNode(t, true, false, nil)
	if _, err := c.BindLineage(context.Background()); !errors.Is(err, ErrLineageUncertain) {
		t.Fatalf("BindLineage err = %v; want ErrLineageUncertain", err)
	}
}

func TestBindLineage_UncertainFiles(t *testing.T) {
	cases := map[string]map[string]string{
		"switch point beyond the announced end": {"00000002.history": "1\t0/6000000\tx\n", seg2: ""},
		"history leaves another parent":         {"00000003.history": "2\t0/4000000\tx\n", seg3: ""},
		"two candidate histories":               {"00000002.history": "1\t0/4000000\tx\n", "00000003.history": "1\t0/4000000\tx\n"},
		"segment of another timeline":           {"00000002.history": "1\t0/4000000\tx\n", seg2: "", seg3: ""},
		"unreadable history":                    {"00000002.history": "garbage\n", seg2: ""},
	}
	for name, wal := range cases {
		t.Run(name, func(t *testing.T) {
			c, dd, _ := bindNode(t, false, false, wal)
			if _, err := c.BindLineage(context.Background()); !errors.Is(err, ErrLineageUncertain) {
				t.Fatalf("BindLineage err = %v; want ErrLineageUncertain", err)
			}
			l, _, err := lin.Load(lin.Path(dd))
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := l.Pending(); !ok {
				t.Error("an uncertain outcome changed the list")
			}
		})
	}
}

func TestCommitLineage_RefusesAChangedPendingEntry(t *testing.T) {
	c, dd, _ := bindNode(t, false, false, map[string]string{"00000002.history": "1\t0/4000000\tx\n", seg2: ""})
	res, err := c.BindLineage(context.Background())
	if err != nil || res.Kind != BindBound {
		t.Fatalf("BindLineage = %+v, %v", res, err)
	}
	other, err := lin.NewToken("n2", 9)
	if err != nil {
		t.Fatal(err)
	}
	if err := lin.Save(lin.Path(dd), lin.List{{Pending: true, Parent: 1, P: pendingP, Token: other}}); err != nil {
		t.Fatal(err)
	}
	if err := c.CommitLineage(context.Background(), res); !errors.Is(err, ErrLineageUncertain) {
		t.Fatalf("CommitLineage err = %v; want ErrLineageUncertain", err)
	}
}

func TestPgState_LivePostmasterWithoutSQLIsUncertain(t *testing.T) {
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "postmaster.pid"), []byte(strconv.Itoa(os.Getpid())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	if _, _, err := c.pgState(context.Background(), dd); !errors.Is(err, ErrLineageUncertain) {
		t.Fatalf("pgState err = %v; want ErrLineageUncertain", err)
	}
}

func TestPgState_AbsentOrDeadPostmasterIsDown(t *testing.T) {
	dd := t.TempDir()
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	if up, _, err := c.pgState(context.Background(), dd); err != nil || up {
		t.Fatalf("no postmaster.pid: up = %v, err = %v; want down", up, err)
	}
	if err := os.WriteFile(filepath.Join(dd, "postmaster.pid"), []byte("2147483646\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if up, _, err := c.pgState(context.Background(), dd); err != nil || up {
		t.Fatalf("dead pid: up = %v, err = %v; want down", up, err)
	}
}

func TestPgState_UnreadablePostmasterPidIsUncertain(t *testing.T) {
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "postmaster.pid"), []byte("not a pid\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	c := &LocalController{log: slogDiscard(), dataDirPath: dd}
	if _, _, err := c.pgState(context.Background(), dd); !errors.Is(err, ErrLineageUncertain) {
		t.Fatalf("pgState err = %v; want ErrLineageUncertain", err)
	}
}
