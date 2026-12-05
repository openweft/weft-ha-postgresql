//go:build pgintegration

package postgres

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// switchPointOf reads timeline 2's history file of n and returns the switch
// point S of timeline 1 together with the member's WAL geometry.
func switchPointOf(t *testing.T, n *pgNode) (uint64, walGeom) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(n.dir, "pg_wal", "00000002.history"))
	if err != nil {
		t.Fatal(err)
	}
	h, err := parseHistory(data, 2)
	if err != nil || len(h) != 1 || h[0].TLI != 1 {
		t.Fatalf("history of timeline 2 = %+v, %v; want one entry for timeline 1", h, err)
	}
	seg, err1 := strconv.ParseUint(n.sql(t, `SELECT pg_size_bytes(current_setting('wal_segment_size'))`), 10, 64)
	blk, err2 := strconv.ParseUint(n.sql(t, `SELECT current_setting('wal_block_size')`), 10, 64)
	if err1 != nil || err2 != nil {
		t.Fatal(err1, err2)
	}
	g := walGeom{Seg: seg, Blk: blk}
	if !g.valid() {
		t.Fatalf("geometry %+v", g)
	}
	return h[0].Switch, g
}

// recycledFiles counts the files of timeline 2 in dir whose first page still
// carries a valid magic number but the address of an older segment, that is
// files PostgreSQL recycled under a future name and that hold stale bytes.
func recycledFiles(t *testing.T, dir string, g walGeom) int {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	n := 0
	for _, e := range ents {
		tli, segno, ok := parseWalName(e.Name(), g.Seg)
		if !ok || tli != 2 || strings.HasSuffix(e.Name(), ".partial") {
			continue
		}
		f, err := os.Open(filepath.Join(dir, e.Name()))
		if err != nil {
			t.Fatal(err)
		}
		var hdr [16]byte
		_, err = f.ReadAt(hdr[:], 0)
		f.Close()
		if err != nil {
			continue
		}
		if binary.LittleEndian.Uint16(hdr[0:]) == xlogPageMagic && binary.LittleEndian.Uint64(hdr[8:]) != segno*g.Seg {
			n++
		}
	}
	return n
}

// TestPG_ParentTimelineScanOnRealWAL reads the real pg_wal of members whose
// timeline 1 ended at S. Positive: no record of timeline 1 follows S, so the
// scan reports none, including after PostgreSQL recycled segments (stale bytes
// from older segments sit in files named for later ones). Negative: a file of
// timeline 1 with a valid first page one segment past S is reported.
// Not verified here: an unclean-shutdown crash that leaves flushed WAL past S.
func TestPG_ParentTimelineScanOnRealWAL(t *testing.T) {
	a, b, c := buildCluster(t)
	_ = a
	s, g := switchPointOf(t, b)
	waldir := filepath.Join(b.dir, "pg_wal")
	for _, n := range []*pgNode{b, c} {
		present, err := scanTimelineWAL(filepath.Join(n.dir, "pg_wal"), 1, s, g)
		if err != nil || present {
			t.Fatalf("%s: scan before recycling = %v, %v; want false, nil", n.name, present, err)
		}
	}
	// Force recycling on b: no retention, a small WAL budget, many switches.
	b.sql(t, "ALTER SYSTEM SET wal_keep_size = 0")
	b.sql(t, "ALTER SYSTEM SET max_wal_size = '32MB'")
	b.sql(t, "ALTER SYSTEM SET min_wal_size = '32MB'")
	b.sql(t, "SELECT pg_reload_conf()")
	for i := 0; i < 12 && recycledFiles(t, waldir, g) == 0; i++ {
		b.sql(t, "INSERT INTO t SELECT generate_series(1,1000)")
		b.sql(t, "SELECT pg_switch_wal()")
		b.sql(t, "CHECKPOINT")
	}
	if recycledFiles(t, waldir, g) == 0 {
		t.Fatal("no recycled file with stale bytes appeared: the positive case would prove nothing")
	}
	present, err := scanTimelineWAL(waldir, 1, s, g)
	if err != nil || present {
		t.Fatalf("scan with recycled files = %v, %v; want false, nil", present, err)
	}
	// Negative: WAL of timeline 1 past S.
	seg := s / g.Seg
	img := newSeg(g, 1, seg+1)
	if err := os.WriteFile(filepath.Join(c.dir, "pg_wal", walFileName(1, seg+1, g.Seg)), img.bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	present, err = scanTimelineWAL(filepath.Join(c.dir, "pg_wal"), 1, s, g)
	if err != nil || !present {
		t.Fatalf("scan with a timeline 1 segment past S = %v, %v; want true, nil", present, err)
	}
	// And through the controller's own reading of the lineage.
	ctrl := b.controller()
	defer ctrl.Close()
	pool, err := ctrl.connect(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	l, err := readLineage(context.Background(), pool, b.dir, 2)
	if err != nil || l.Geom != g || l.Switch[1] != s {
		t.Fatalf("readLineage = %+v, %v; want geometry %+v and switch %d", l, err, g, s)
	}
}
