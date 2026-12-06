//go:build pgintegration

package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"os"
	"os/exec"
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
	// The magic is keyed on the server major, as readWalGeometry does: the lane
	// runs on PostgreSQL 16 and on 17, and an unverified major fails the test.
	num, err3 := strconv.ParseUint(n.sql(t, `SELECT current_setting('server_version_num')`), 10, 64)
	if err3 != nil {
		t.Fatal(err3)
	}
	magic, known := magicOfVersionNum(num)
	if !known {
		t.Fatalf("server_version_num %d is not a verified major", num)
	}
	g := walGeom{Seg: seg, Blk: blk, Magic: magic}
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
		if binary.LittleEndian.Uint16(hdr[0:]) == g.Magic && binary.LittleEndian.Uint64(hdr[8:]) != segno*g.Seg {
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
	defer failOnPanic(t)
	a, b, c := buildCluster(t)
	_ = a
	s, g := switchPointOf(t, b)
	waldir := filepath.Join(b.dir, "pg_wal")
	for _, n := range []*pgNode{b, c} {
		present, err := scanParentWAL(filepath.Join(n.dir, "pg_wal"), 1, nil, s, g)
		if err != nil || present {
			t.Fatalf("%s: scan before recycling = %v, %v; want false, nil", n.name, present, err)
		}
	}
	// Force recycling on b: no retention, a small WAL budget, many switches.
	b.sql(t, "ALTER SYSTEM SET wal_keep_size = 0")
	// A large minimum keeps a pool of future-named segments: old segments are
	// renamed ahead (recycled, their bytes untouched) instead of removed.
	b.sql(t, "ALTER SYSTEM SET max_wal_size = '512MB'")
	b.sql(t, "ALTER SYSTEM SET min_wal_size = '256MB'")
	b.sql(t, "SELECT pg_reload_conf()")
	// Each round writes more than a segment of WAL, so that a checkpoint finds
	// old segments to recycle under future names rather than to remove.
	for i := 0; i < 30 && recycledFiles(t, waldir, g) == 0; i++ {
		b.sql(t, "INSERT INTO t SELECT generate_series(1,300000)")
		b.sql(t, "SELECT pg_switch_wal()")
		b.sql(t, "CHECKPOINT")
		b.sql(t, "CHECKPOINT")
	}
	if recycledFiles(t, waldir, g) == 0 {
		// PostgreSQL may not recycle here (it removes old segments). Do what
		// recycling does: rename a real, older segment of timeline 2 to a
		// future name, bytes untouched, so the first page carries an older
		// address under a valid magic.
		ents, err := os.ReadDir(waldir)
		if err != nil {
			t.Fatal(err)
		}
		var oldest, newest uint64
		var have bool
		for _, e := range ents {
			t.Logf("pg_wal: %s", e.Name())
			tli, segno, ok := parseWalName(e.Name(), g.Seg)
			if !ok || tli != 2 || strings.HasSuffix(e.Name(), ".partial") {
				continue
			}
			if !have || segno < oldest {
				oldest = segno
			}
			if !have || segno > newest {
				newest = segno
			}
			have = true
		}
		if !have {
			t.Fatal("no segment of timeline 2 in pg_wal")
		}
		var data []byte
		for sn := oldest; sn <= newest && data == nil; sn++ {
			d, err := os.ReadFile(filepath.Join(waldir, walFileName(2, sn, g.Seg)))
			if err != nil || len(d) < 16 {
				continue
			}
			t.Logf("segment %d first page header: % x", sn, d[:16])
			if binary.LittleEndian.Uint16(d[0:]) == g.Magic {
				data = d
			}
		}
		if data == nil {
			t.Fatal("no segment of timeline 2 starts with a valid page magic")
		}
		if err := os.WriteFile(filepath.Join(waldir, walFileName(2, newest+5, g.Seg)), data, 0o600); err != nil {
			t.Fatal(err)
		}
		if recycledFiles(t, waldir, g) == 0 {
			t.Fatal("the crafted recycled file is not seen as stale: the positive case would prove nothing")
		}
	}
	present, err := scanParentWAL(waldir, 1, nil, s, g)
	if err != nil || present {
		t.Fatalf("scan with recycled files = %v, %v; want false, nil", present, err)
	}
	// Rule 0 on the real files: b runs on timeline 2 and holds valid timeline 2
	// WAL past S, so a scan that names timeline 2 as a descendant refuses it.
	// (A timeline 3 variant is not drivable here: the cluster has no third
	// timeline, and the T+2 case is covered on crafted files in walscan_test.go.)
	present, err = scanParentWAL(waldir, 1, []uint32{2}, s, g)
	if err != nil || !present {
		t.Fatalf("scan naming timeline 2 as descendant = %v, %v; want true, nil", present, err)
	}
	// Negative: WAL of timeline 1 past S.
	seg := s / g.Seg
	img := newSeg(g, 1, seg+1)
	if err := os.WriteFile(filepath.Join(c.dir, "pg_wal", walFileName(1, seg+1, g.Seg)), img.bytes(), 0o600); err != nil {
		t.Fatal(err)
	}
	present, err = scanParentWAL(filepath.Join(c.dir, "pg_wal"), 1, nil, s, g)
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
	l, err := readLineage(context.Background(), pool, b.dir, 2, nil)
	if err != nil || l.Geom != g || l.Switch[1] != s || l.Max != 2 {
		t.Fatalf("readLineage = %+v, %v; want geometry %+v and switch %d", l, err, g, s)
	}
}

// TestPG_TwoDescendantsFirstPageTimelineOnRealWAL is the pinned T -> T+1 -> T+2
// layout (T+1's files removed, seg(S_{T+1}) > seg(S_T), T+2's WAL only in its
// first file, whose first page must say T+1, then REFUSE). It is NOT driven:
// buildCluster yields two timelines only, and a third needs a second promotion
// whose switch lands mid-segment past seg(S_T), which the harness cannot place.
// The skip is the record that this case runs on crafted files only
// (TestRule0a_DescendantFilesPastTheSwitchSegment), never a silent pass.
func TestPG_TwoDescendantsFirstPageTimelineOnRealWAL(t *testing.T) {
	defer failOnPanic(t)
	t.Skip("not drivable: the pgintegration harness builds two timelines; the T+2 first-page case is covered on crafted files only")
}

// TestPG_ServerMajorIsTheLanes makes the matrix honest: the lane named PG17 must
// run a 17 server (and PG16 a 16), and the magic read from it is the one of that
// major. WEFT_PG_MAJOR is set by CI; a local run without it is skipped explicitly.
func TestPG_ServerMajorIsTheLanes(t *testing.T) {
	defer failOnPanic(t)
	want := os.Getenv("WEFT_PG_MAJOR")
	if want == "" {
		t.Skip("WEFT_PG_MAJOR is not set (CI sets it per lane)")
	}
	_, b, _ := buildCluster(t)
	_, g := switchPointOf(t, b)
	num, err := strconv.ParseUint(b.sql(t, `SELECT current_setting('server_version_num')`), 10, 64)
	if err != nil || strconv.FormatUint(num/10000, 10) != want {
		t.Fatalf("server_version_num %d, %v: not the lane's major %s", num, err, want)
	}
	if m, ok := magicOfVersionNum(num); !ok || m != g.Magic {
		t.Fatalf("magic %#x for server_version_num %d", g.Magic, num)
	}
	// The offline sources agree with the live server, with no pool at all.
	if v, err := readPGVersion(b.dir); err != nil || v != num/10000 {
		t.Fatalf("PG_VERSION = %d, %v; want %d", v, err, num/10000)
	}
	if off, err := readWalGeometry(context.Background(), nil, b.dir); err != nil || off != g {
		t.Fatalf("offline geometry = %+v, %v; want %+v", off, err, g)
	}
}

// TestPG_RewoundNodeKeepsOneSiblingSegmentOnRealWAL is the post-pg_rewind case of
// rule 0' (SUPERVISOR.md at 7b0bfc0, "a member just rewound by pg_rewind": the
// node keeps one segment of its old sibling timeline, parsexlog.c:222-238, until a
// restartpoint). It would pin wal_keep_size = 0, no replication slot and
// archive_mode off (never always), promote a node to a timeline of its own, rewind
// it onto a lineage whose highest timeline is higher, and assert that rule 0'
// refuses it. It is NOT driven: without an archive two promotions from the same
// parent both take timeline T+1, so a sibling timeline with an id of its own (the
// layout 1 -> 2 -> 4 against 2 -> 3) cannot be built, and the archive that would
// separate the ids is the archive_mode the case must leave off. The exact layout
// (one segment of the old sibling, valid first page, h > T) is asserted on crafted
// files in TestAdmits_RewoundNodeSiblingSegmentWindow.
func TestPG_RewoundNodeKeepsOneSiblingSegmentOnRealWAL(t *testing.T) {
	defer failOnPanic(t)
	t.Skip("not drivable: without an archive two promotions of one parent both take timeline T+1, so a sibling timeline with its own id cannot be built under archive_mode off; covered on crafted files in TestAdmits_RewoundNodeSiblingSegmentWindow")
}

// TestPG_RealControlFileUnderAFrenchParentLocale: with the parent's LC_ALL, LANG
// and LANGUAGE set to French, the real pg_controldata still gives the geometry
// of a clean copy and a corrupted copy is still refused (the command's own
// environment is LC_ALL=C).
func TestPG_RealControlFileUnderAFrenchParentLocale(t *testing.T) {
	defer failOnPanic(t)
	root := t.TempDir()
	src := filepath.Join(root, "src")
	run(t, "initdb", "-D", src, "-U", "postgres", "--auth=trust") // before the French environment
	control, err := os.ReadFile(filepath.Join(src, "global", "pg_control"))
	if err != nil {
		t.Fatal(err)
	}
	pgVersion, err := os.ReadFile(filepath.Join(src, "PG_VERSION"))
	if err != nil {
		t.Fatal(err)
	}
	major, err := strconv.ParseUint(strings.TrimSpace(string(pgVersion)), 10, 32)
	if err != nil {
		t.Fatal(err)
	}
	bad := filepath.Join(root, "bad")
	if err := os.MkdirAll(filepath.Join(bad, "global"), 0o700); err != nil {
		t.Fatal(err)
	}
	c := append([]byte{}, control...)
	c[0] ^= 0xff // system_identifier: inside the CRC-covered area
	if err := os.WriteFile(filepath.Join(bad, "global", "pg_control"), c, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("LC_ALL", "fr_FR.UTF-8")
	t.Setenv("LANG", "fr_FR.UTF-8")
	t.Setenv("LANGUAGE", "fr")
	oldVersion := runControlVersion
	runControlVersion = realRunControlVersion
	t.Cleanup(func() { runControlVersion = oldVersion })

	// Precondition: with this parent environment, pg_controldata run directly
	// (not through controlCommand) really speaks French. Otherwise the test
	// below would pass without the LC_ALL=C pin, proving nothing.
	raw, rerr := exec.Command("pg_controldata", "--", src).CombinedOutput()
	if rerr != nil {
		t.Fatalf("pg_controldata under the French parent env: %v\n%s", rerr, raw)
	}
	if strings.Contains(string(raw), "pg_control version number") {
		msg := "pg_controldata did not speak French under LC_ALL=fr_FR.UTF-8 (locale or message catalog missing):\n" + string(raw)
		if os.Getenv("CI") != "" {
			t.Fatal(msg)
		}
		t.Skip(msg)
	}
	t.Logf("precondition met, pg_controldata speaks French; first line: %q", strings.SplitN(string(raw), "\n", 2)[0])

	ctx := context.Background()
	if seg, blk, err := readControlGeometry(ctx, src, major); err != nil || seg != 16<<20 || blk != 8192 {
		t.Fatalf("clean copy under a French parent: %d/%d, %v; want 16 MiB / 8192", seg, blk, err)
	}
	if _, _, err := readControlGeometry(ctx, bad, major); !errors.Is(err, errControlData) {
		t.Fatalf("corrupted copy under a French parent: %v; want errControlData (stable corruption)", err)
	}
}

// TestPG_RealControlFileGeometryAndCorruption runs the REAL pg_controldata of
// the lane on a copy of a real pg_control (no server is started on it): the
// unmodified copy gives the cluster's geometry, a copy with one byte flipped in
// the CRC-covered area is refused as a stable corruption after two reads, and a
// pg_controldata of the wrong major is refused before pg_control is read.
func TestPG_RealControlFileGeometryAndCorruption(t *testing.T) {
	defer failOnPanic(t)
	root := t.TempDir()
	src := filepath.Join(root, "src")
	run(t, "initdb", "-D", src, "-U", "postgres", "--auth=trust")
	pgVersion, err := os.ReadFile(filepath.Join(src, "PG_VERSION"))
	if err != nil {
		t.Fatal(err)
	}
	control, err := os.ReadFile(filepath.Join(src, "global", "pg_control"))
	if err != nil {
		t.Fatal(err)
	}
	scratch := func(name string, flip bool) string {
		dd := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Join(dd, "global"), 0o700); err != nil {
			t.Fatal(err)
		}
		c := append([]byte{}, control...)
		if flip {
			c[0] ^= 0xff // system_identifier: inside the CRC-covered area
		}
		if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), pgVersion, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dd, "global", "pg_control"), c, 0o600); err != nil {
			t.Fatal(err)
		}
		return dd
	}
	// The REAL pg_controldata --version, not TestMain's stub.
	oldVersion := runControlVersion
	runControlVersion = realRunControlVersion
	t.Cleanup(func() { runControlVersion = oldVersion })
	reads := 0
	real := runControlData
	runControlData = func(ctx context.Context, dd string) ([]byte, []byte, error) {
		reads++
		return real(ctx, dd)
	}
	t.Cleanup(func() { runControlData = real })

	ctx := context.Background()
	g, err := readWalGeometry(ctx, nil, scratch("good", false))
	if err != nil || g.Seg != 16<<20 || g.Blk != 8192 || reads != 1 {
		t.Fatalf("unmodified copy: %+v, %v after %d reads; want 16 MiB / 8192 after 1", g, err, reads)
	}
	reads = 0
	g, err = readWalGeometry(ctx, nil, scratch("bad", true))
	if !errors.Is(err, errControlData) || g != (walGeom{}) {
		t.Fatalf("corrupted copy: %+v, %v; want errControlData", g, err)
	}
	if !strings.Contains(err.Error(), "stable corruption") || reads > 2 {
		t.Fatalf("corrupted copy: %v after %d reads; want a stable corruption after at most 2", err, reads)
	}

	// The installation's major against PG_VERSION: a data directory of another
	// major is refused under the binary-major error, with no pg_control read.
	other := scratch("other", false)
	other16 := "16\n"
	if strings.TrimSpace(string(pgVersion)) == "16" {
		other16 = "17\n"
	}
	if err := os.WriteFile(filepath.Join(other, "PG_VERSION"), []byte(other16), 0o600); err != nil {
		t.Fatal(err)
	}
	reads = 0
	if _, err := readWalGeometry(ctx, nil, other); !errors.Is(err, errControlBinaryMajor) || reads != 0 {
		t.Fatalf("wrong-major PG_VERSION: %v after %d reads; want errControlBinaryMajor and none", err, reads)
	}
}
