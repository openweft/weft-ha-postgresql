package postgres

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"
)

// segImg builds the image of one WAL segment the way the layout of xlog_internal.h
// and xlogrecord.h describes it: a long header on page 0, short headers on the
// others, records MAXALIGNed, continuation pages flagged with the bytes left.
type segImg struct {
	g      walGeom
	tli    uint32 // the xlp_tli written in every page header
	segno  uint64
	b      []byte
	pos    uint64 // where the next record starts (before any page header)
	prev   uint64 // absolute start of the last record
	hadRec bool
	end    uint64 // offset just after the last record
}

func newSeg(g walGeom, tli uint32, segno uint64) *segImg {
	s := &segImg{g: g, tli: tli, segno: segno, b: make([]byte, g.Seg), pos: walLongHdrSize}
	s.pageHdr(0, 0, 0)
	return s
}

func (s *segImg) base() uint64 { return s.segno * s.g.Seg }

func (s *segImg) bytes() []byte { return s.b }

func (s *segImg) pageHdr(idx uint64, info uint16, rem uint32) {
	o := idx * s.g.Blk
	le := binary.LittleEndian
	le.PutUint16(s.b[o:], s.g.Magic)
	if idx == 0 {
		info |= xlpLongHeader
	}
	le.PutUint16(s.b[o+2:], info)
	le.PutUint32(s.b[o+4:], s.tli)
	le.PutUint64(s.b[o+8:], s.base()+o)
	le.PutUint32(s.b[o+16:], rem)
	if idx == 0 {
		le.PutUint64(s.b[o+24:], 42)
		le.PutUint32(s.b[o+32:], uint32(s.g.Seg))
		le.PutUint32(s.b[o+36:], uint32(s.g.Blk))
	}
}

// rec appends a record chained to the previous one with a correct CRC.
func (s *segImg) rec(tot uint32) uint64 { return s.recWith(tot, s.prev, true) }

// recWith appends a record with the given prev-link; goodCRC false breaks the CRC.
func (s *segImg) recWith(tot uint32, prev uint64, goodCRC bool) uint64 {
	start := s.pos
	if start%s.g.Blk == 0 && start > 0 {
		s.pageHdr(start/s.g.Blk, 0, 0)
		start += walShortHdrSize
	}
	rec := make([]byte, tot)
	for i := walRecHdrSize; i < len(rec); i++ {
		rec[i] = byte(1 + i%250)
	}
	le := binary.LittleEndian
	le.PutUint32(rec[0:], tot)
	le.PutUint32(rec[4:], 7)
	if s.hadRec {
		le.PutUint64(rec[8:], prev)
	}
	c := crc32.Update(0, castagnoli, rec[walRecHdrSize:])
	c = crc32.Update(c, castagnoli, rec[:20])
	if !goodCRC {
		c ^= 0xDEADBEEF
	}
	le.PutUint32(rec[20:], c)
	off, rest := start, rec
	for len(rest) > 0 {
		n := min(s.g.Blk-off%s.g.Blk, uint64(len(rest)))
		copy(s.b[off:], rest[:n])
		off += n
		rest = rest[n:]
		if len(rest) > 0 {
			s.pageHdr(off/s.g.Blk, xlpFirstContrec, uint32(len(rest)))
			off += walShortHdrSize
		}
	}
	s.pos = align8(off)
	s.prev = s.base() + start
	s.hadRec = true
	s.end = off
	return start
}

// testGeom carries the magic of PostgreSQL 17; TestRules_BothMajors runs the
// per-rule cases again with the magic of 16.
var testGeom = walGeom{Seg: 1 << 20, Blk: 1024, Magic: xlogPageMagic}

// The timeline of the member and the file layout of the scenarios below: T = 2
// switched to T+1 = 3 and T+2 = 4, mid-way in segment 3.
const (
	tlT      = 2
	segS     = 3
	endOff   = 444 // two records: [40,140) and [144,444); a third one starts at 448
	thirdOff = 448
)

func writeSeg(t *testing.T, dir, name string, b []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// put writes the image under the name of timeline named, segment img.segno.
func put(t *testing.T, dir string, named uint32, img *segImg, suffix string) {
	t.Helper()
	writeSeg(t, dir, walFileName(named, img.segno, testGeom.Seg)+suffix, img.bytes())
}

// twoRecs is a segment of timeline tli holding two records, ending at endOff.
func twoRecs(tli uint32, segno uint64) *segImg {
	s := newSeg(testGeom, tli, segno)
	s.rec(100)
	s.rec(300)
	return s
}

func scanT(dir string, desc []uint32, sOff uint64) (bool, error) {
	return scanParentWAL(dir, tlT, desc, segS*testGeom.Seg+sOff, testGeom)
}

func TestRule2_WalkOfTheSwitchSegment(t *testing.T) {
	for _, tc := range []struct {
		name  string
		build func(s *segImg)
		sOff  uint64
		want  bool
	}{
		{"zeros after the chain", func(*segImg) {}, endOff, false},
		{"stale record with another prev-link", func(s *segImg) { s.recWith(200, 12345, true) }, endOff, false},
		{"record chained to P, bad CRC", func(s *segImg) { s.recWith(200, s.prev, false) }, endOff, false},
		{"record chained to P, good CRC, after S", func(s *segImg) { s.rec(200) }, endOff, true},
		{"record starting exactly at MAXALIGN(S)", func(s *segImg) { s.rec(200) }, thirdOff, true},
		{"record crossing S", func(s *segImg) { s.rec(200) }, thirdOff + 1, true},
		{"record ending exactly at S", func(s *segImg) { s.rec(200) }, thirdOff + 200, false},
		{"record ending one byte after S", func(s *segImg) { s.rec(200) }, thirdOff + 199, true},
		{"chain ends below S", func(*segImg) {}, 600, false},
		{"S inside the last record of the chain", func(*segImg) {}, 300, true},
		{"S exactly at the end of the first record", func(*segImg) {}, 140, true},
		{"S one byte after the end of the second record's start", func(*segImg) {}, 145, true},
		{"a crossing record whose continuation page is not one", func(s *segImg) {
			s.rec(3000)
			clear(s.b[1024 : 1024+walShortHdrSize])
		}, endOff, false},
		{"a crossing record with its continuation pages", func(s *segImg) { s.rec(3000) }, endOff, true},
		{"stale non-zero bytes at S, no record", func(s *segImg) {
			for i := thirdOff; i < thirdOff+64; i++ {
				s.b[i] = 0xAA
			}
		}, endOff, false},
	} {
		dir := t.TempDir()
		s := twoRecs(tlT, segS)
		tc.build(s)
		put(t, dir, tlT, s, "")
		got, err := scanT(dir, nil, tc.sOff)
		if got != tc.want || err != nil {
			t.Errorf("%s: holds = %v, err = %v", tc.name, got, err)
		}
		// The same file as a .partial is the same WAL.
		dir = t.TempDir()
		put(t, dir, tlT, s, ".partial")
		if got, err := scanT(dir, nil, tc.sOff); got != tc.want || err != nil {
			t.Errorf("%s (.partial): holds = %v, err = %v", tc.name, got, err)
		}
	}
}

func TestRule2_NoFileAtTheSwitchSegmentAdmits(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS-1), "")
	if got, err := scanT(dir, nil, endOff); got || err != nil {
		t.Errorf("holds = %v, err = %v", got, err)
	}
	if got, err := scanT(t.TempDir(), nil, endOff); got || err != nil {
		t.Errorf("empty dir: holds = %v, err = %v", got, err)
	}
}

func TestRule2_AFirstPageThatContinuesTheParent(t *testing.T) {
	// The file's first page continues a record of the previous segment (100 bytes
	// after the header), the chain starts after it.

	s := newSeg(testGeom, tlT, segS)
	s.pageHdr(0, xlpFirstContrec, 100)
	s.pos = walLongHdrSize + 104
	s.rec(200) // [144, 344)
	dir := t.TempDir()
	put(t, dir, tlT, s, "")
	for _, tc := range []struct {
		sOff uint64
		want bool
	}{{344, false}, {343, true}, {144, true}, {500, false}} {
		if got, err := scanT(dir, nil, tc.sOff); got != tc.want || err != nil {
			t.Errorf("S at %d: holds = %v, err = %v", tc.sOff, got, err)
		}
	}
	// A continuation that runs past S cannot be told from WAL after S: it is
	// undecided, not an admission.
	if _, err := scanT(dir, nil, 120); err == nil {
		t.Error("a leading continuation running past S was decided")
	}
}

func TestRule1_TimelineFilesPastTheSwitchSegment(t *testing.T) {
	for _, tc := range []struct {
		name   string
		img    func() *segImg
		suffix string
		want   bool
	}{
		{"valid first page of T", func() *segImg { return newSeg(testGeom, tlT, segS+1) }, "", true},
		{"valid first page of T, .partial", func() *segImg { return newSeg(testGeom, tlT, segS+1) }, ".partial", true},
		{"valid first page of T far past S", func() *segImg { return newSeg(testGeom, tlT, segS+9) }, "", true},
		{"zeros", func() *segImg { return &segImg{g: testGeom, b: make([]byte, testGeom.Seg)} }, "", false},
		{"page of another timeline in a T file", func() *segImg { return newSeg(testGeom, tlT+1, segS+1) }, "", false},
		{"page of an older timeline in a T file", func() *segImg { return newSeg(testGeom, tlT-1, segS+1) }, "", false},
		{"page address of another segment", func() *segImg {
			s := newSeg(testGeom, tlT, segS+2)
			s.segno = segS + 1
			return s
		}, "", false},
	} {
		dir := t.TempDir()
		img := tc.img()
		img.segno = max(img.segno, segS+1)
		if tc.name == "page address of another segment" {
			img.segno = segS + 1
		}
		writeSeg(t, dir, walFileName(tlT, img.segno, testGeom.Seg)+tc.suffix, img.bytes())
		if got, err := scanT(dir, nil, endOff); got != tc.want || err != nil {
			t.Errorf("%s: holds = %v, err = %v", tc.name, got, err)
		}
	}
	// A T file at segment S itself is rule 2's, not rule 1's: its first page alone
	// is no evidence of WAL past S.
	dir := t.TempDir()
	put(t, dir, tlT, twoRecs(tlT, segS), "")
	if got, err := scanT(dir, nil, endOff); got || err != nil {
		t.Errorf("file at S: holds = %v, err = %v", got, err)
	}
	// S at the very start of its segment: the whole file is at or after S.
	dir = t.TempDir()
	put(t, dir, tlT, newSeg(testGeom, tlT, segS), "")
	if got, err := scanParentWAL(dir, tlT, nil, segS*testGeom.Seg, testGeom); !got || err != nil {
		t.Errorf("S on a segment boundary, file present: holds = %v, err = %v", got, err)
	}
	if got, err := scanParentWAL(t.TempDir(), tlT, nil, segS*testGeom.Seg, testGeom); got || err != nil {
		t.Errorf("S on a segment boundary, no file: holds = %v, err = %v", got, err)
	}
	// ... and a file of segment S-1 is below it.
	dir = t.TempDir()
	put(t, dir, tlT, newSeg(testGeom, tlT, segS-1), "")
	if got, err := scanParentWAL(dir, tlT, nil, segS*testGeom.Seg, testGeom); got || err != nil {
		t.Errorf("S on a segment boundary, file below: holds = %v, err = %v", got, err)
	}
}

func TestRule0a_DescendantFilesPastTheSwitchSegment(t *testing.T) {
	for _, tc := range []struct {
		name  string
		desc  []uint32
		named uint32
		page  uint32 // xlp_tli of the file's first page
		segno uint64
		want  bool
	}{
		{"T+1 file, page T+1", []uint32{3}, 3, 3, segS + 1, true},
		{"T+1 file, page T (a copy of the parent)", []uint32{3}, 3, 2, segS + 1, false},
		{"T+2 file, page T+2", []uint32{3, 4}, 4, 4, segS + 1, true},
		// The first file named U after a mid-segment switch is a copy of the
		// parent's segment: its pages can still say an earlier timeline of (T, U].
		{"T+2 file, page T+1, the T+1 files removed", []uint32{3, 4}, 4, 3, segS + 1, true},
		{"T+2 file, page above its name", []uint32{3, 4}, 4, 5, segS + 1, false},
		{"T+2 file, page T", []uint32{3, 4}, 4, 2, segS + 1, false},
		{"T+2 file at S itself is rule 0(b)'s, not 0(a)'s", []uint32{3, 4}, 4, 4, segS, false},
		{"a timeline not in the history", []uint32{3}, 4, 4, segS + 1, false},
	} {
		dir := t.TempDir()
		img := newSeg(testGeom, tc.page, tc.segno)
		put(t, dir, tc.named, img, "")
		if got, err := scanT(dir, tc.desc, endOff); got != tc.want || err != nil {
			t.Errorf("%s: holds = %v, err = %v", tc.name, got, err)
		}
	}
	// T -> T+1 -> T+2 with the T+1 files kept.
	dir := t.TempDir()
	put(t, dir, 3, newSeg(testGeom, 3, segS+1), "")
	put(t, dir, 4, newSeg(testGeom, 4, segS+2), "")
	if got, err := scanT(dir, []uint32{3, 4}, endOff); !got || err != nil {
		t.Errorf("T+1 files kept: holds = %v, err = %v", got, err)
	}
	// The same, .partial.
	dir = t.TempDir()
	put(t, dir, 4, newSeg(testGeom, 3, segS+1), ".partial")
	if got, err := scanT(dir, []uint32{3, 4}, endOff); !got || err != nil {
		t.Errorf("T+2 partial: holds = %v, err = %v", got, err)
	}
}

func TestRule0b_DescendantFileAtTheSwitchSegment(t *testing.T) {
	// T's own file ends at S; the file of T+1 for the same segment is a copy of the
	// parent's bytes (pages say T) that goes on after S.

	for _, tc := range []struct {
		name string
		page uint32
		more func(s *segImg)
		want bool
	}{
		{"copy of T that goes on after S", tlT, func(s *segImg) { s.rec(200) }, true},
		{"page of T+1 that goes on after S", 3, func(s *segImg) { s.rec(200) }, true},
		{"copy of T that ends at S", tlT, func(*segImg) {}, false},
		{"page of an older timeline", tlT - 1, func(s *segImg) { s.rec(200) }, false},
		{"page above U", 4, func(s *segImg) { s.rec(200) }, false},
	} {
		dir := t.TempDir()
		put(t, dir, tlT, twoRecs(tlT, segS), "")
		u := twoRecs(tc.page, segS)
		tc.more(u)
		put(t, dir, 3, u, "")
		if got, err := scanT(dir, []uint32{3}, endOff); got != tc.want || err != nil {
			t.Errorf("%s: holds = %v, err = %v", tc.name, got, err)
		}
	}
}

func TestScan_NoDescendantNoFalseAlarm(t *testing.T) {
	// WAL of a timeline that is not T or a descendant is not the parent's.

	dir := t.TempDir()
	put(t, dir, 7, twoRecs(7, segS+1), "")
	put(t, dir, 7, newSeg(testGeom, 7, segS+2), "")
	if got, err := scanT(dir, []uint32{3}, endOff); got || err != nil {
		t.Errorf("holds = %v, err = %v", got, err)
	}
}

func TestScan_CannotRead(t *testing.T) {
	good := func(t *testing.T) string {
		dir := t.TempDir()
		put(t, dir, tlT, twoRecs(tlT, segS), "")
		return dir
	}
	run := func(name string, dir string, desc []uint32, sOff uint64) {
		t.Helper()
		got, err := scanT(dir, desc, sOff)
		if err == nil || got {
			t.Errorf("%s: holds = %v, err = %v", name, got, err)
		}
	}
	// A file at S shorter than a page header.
	dir := t.TempDir()
	writeSeg(t, dir, walFileName(tlT, segS, testGeom.Seg), make([]byte, 10))
	run("short file at S", dir, nil, endOff)
	// A file past S shorter than a page.
	dir = t.TempDir()
	writeSeg(t, dir, walFileName(tlT, segS+1, testGeom.Seg), make([]byte, 10))
	run("short file past S", dir, nil, endOff)
	// A descendant's file past S shorter than a page.
	dir = t.TempDir()
	writeSeg(t, dir, walFileName(3, segS+1, testGeom.Seg), make([]byte, 10))
	run("short descendant file", dir, []uint32{3}, endOff)
	// A record cut by the end of the file.
	dir = t.TempDir()
	s := twoRecs(tlT, segS)
	s.rec(3000)
	writeSeg(t, dir, walFileName(tlT, segS, testGeom.Seg), s.bytes()[:2000])
	run("record cut by the end of the file", dir, nil, endOff)
	// A leading continuation whose next page is not a continuation.
	dir = t.TempDir()
	c := newSeg(testGeom, tlT, segS)
	c.pageHdr(0, xlpFirstContrec, 5000)
	put(t, dir, tlT, c, "")
	run("unresolvable leading continuation", dir, nil, endOff)
	// A leading continuation of length 0.
	dir = t.TempDir()
	z := newSeg(testGeom, tlT, segS)
	z.pageHdr(0, xlpFirstContrec, 0)
	put(t, dir, tlT, z, "")
	run("leading continuation of length 0", dir, nil, endOff)
	// A directory where a file is expected.
	dir = good(t)
	if err := os.Mkdir(filepath.Join(dir, walFileName(tlT, segS+1, testGeom.Seg)), 0o700); err != nil {
		t.Fatal(err)
	}
	run("directory named as a segment", dir, nil, endOff)
	// A directory that is not one.
	if _, err := scanT(filepath.Join(t.TempDir(), "absent"), nil, endOff); err == nil {
		t.Error("absent directory decided")
	}
	// An unopenable file.
	if os.Geteuid() != 0 {
		dir = good(t)
		p := filepath.Join(dir, walFileName(tlT, segS, testGeom.Seg))
		if err := os.Chmod(p, 0); err != nil {
			t.Fatal(err)
		}
		run("unopenable file", dir, nil, endOff)
		_ = os.Chmod(p, 0o600)
	}
	// Too many directory entries.
	old := walMaxDirEntries
	walMaxDirEntries = 2
	defer func() { walMaxDirEntries = old }()
	dir = t.TempDir()
	for i := uint64(0); i < 3; i++ {
		put(t, dir, tlT, newSeg(testGeom, tlT, 10+i), "")
	}
	run("too many entries", dir, nil, endOff)
	if _, err := walEndPosition(dir, testGeom); err == nil {
		t.Error("walEndPosition read too many entries")
	}
	walMaxDirEntries = old
	// Arguments.
	if _, err := scanParentWAL(t.TempDir(), tlT, nil, 100, walGeom{Seg: 3, Blk: 1}); !errors.Is(err, errWalGeometry) {
		t.Errorf("geometry: %v", err)
	}
	if _, err := scanParentWAL(t.TempDir(), tlT, nil, 0, testGeom); err == nil {
		t.Error("switch point 0 decided")
	}
	for _, d := range [][]uint32{{2}, {1}, {3, 2}} {
		if _, err := scanParentWAL(t.TempDir(), tlT, d, 100, testGeom); err == nil {
			t.Errorf("descendants %v accepted", d)
		}
	}
}

func TestScan_StableAcrossDirectoryOrder(t *testing.T) {
	// Whatever the order of the entries, the verdict is the same: both a refusing
	// file and an unreadable one are present, and the refusal must always win or
	// the error always must, never one or the other by luck.

	dir := t.TempDir()
	put(t, dir, tlT, newSeg(testGeom, tlT, segS+1), "")
	writeSeg(t, dir, walFileName(tlT, segS+2, testGeom.Seg), make([]byte, 10))
	first, firstErr := scanT(dir, nil, endOff)
	for i := 0; i < 20; i++ {
		got, err := scanT(dir, nil, endOff)
		if got != first || (err == nil) != (firstErr == nil) {
			t.Fatalf("verdict moved: %v/%v then %v/%v", first, firstErr, got, err)
		}
	}
}

func TestWalEndPosition(t *testing.T) {
	// No file: 0.

	if got, err := walEndPosition(t.TempDir(), testGeom); got != 0 || err != nil {
		t.Errorf("empty: %d %v", got, err)
	}
	if _, err := walEndPosition(t.TempDir(), walGeom{}); !errors.Is(err, errWalGeometry) {
		t.Errorf("geometry: %v", err)
	}
	if _, err := walEndPosition(filepath.Join(t.TempDir(), "absent"), testGeom); err == nil {
		t.Error("absent directory read")
	}
	// The end of the last record of the highest segment with a valid first page.
	dir := t.TempDir()
	put(t, dir, 1, twoRecs(1, 2), "")
	hi := twoRecs(2, 5)
	hi.rec(200)
	put(t, dir, 2, hi, "")
	if got, err := walEndPosition(dir, testGeom); err != nil || got != 5*testGeom.Seg+thirdOff+200 {
		t.Errorf("highest segment: %d %v", got, err)
	}
	// A higher file with no valid page header is skipped.
	writeSeg(t, dir, walFileName(2, 9, testGeom.Seg), make([]byte, testGeom.Seg))
	if got, err := walEndPosition(dir, testGeom); err != nil || got != 5*testGeom.Seg+thirdOff+200 {
		t.Errorf("zero file above: %d %v", got, err)
	}
	// A short file above is skipped too.
	writeSeg(t, dir, walFileName(2, 10, testGeom.Seg), make([]byte, 10))
	if got, err := walEndPosition(dir, testGeom); err != nil || got != 5*testGeom.Seg+thirdOff+200 {
		t.Errorf("short file above: %d %v", got, err)
	}
	// Two timelines for the same segment: the larger end.
	hi2 := twoRecs(3, 5)
	hi2.rec(200)
	hi2.rec(400)
	put(t, dir, 3, hi2, "")
	if got, err := walEndPosition(dir, testGeom); err != nil || got != 5*testGeom.Seg+hi2.end {
		t.Errorf("two timelines: %d %v, want %d", got, err, 5*testGeom.Seg+hi2.end)
	}
	// A file holding only a header ends after the header.
	dir = t.TempDir()
	put(t, dir, 1, newSeg(testGeom, 1, 4), "")
	if got, err := walEndPosition(dir, testGeom); err != nil || got != 4*testGeom.Seg+walLongHdrSize {
		t.Errorf("header only: %d %v", got, err)
	}
	// A record running off the file does not make the file unreadable: ranking
	// takes what validated.
	dir = t.TempDir()
	cut := twoRecs(1, 4)
	cut.rec(3000)
	writeSeg(t, dir, walFileName(1, 4, testGeom.Seg), cut.bytes()[:2000])
	if got, err := walEndPosition(dir, testGeom); err != nil || got != 4*testGeom.Seg+endOff {
		t.Errorf("cut file: %d %v", got, err)
	}
	// A leading continuation that never resolves: the file is skipped.
	dir = t.TempDir()
	c := newSeg(testGeom, 1, 4)
	c.pageHdr(0, xlpFirstContrec, 5000)
	put(t, dir, 1, c, "")
	if got, err := walEndPosition(dir, testGeom); got != 0 {
		t.Errorf("unresolvable continuation: %d %v", got, err)
	}
}

func TestWalNames(t *testing.T) {
	walNamesBody(t)
}

func walNamesBody(t *testing.T) {
	for _, seg := range []uint64{1 << 20, 16 << 20, 1 << 30} {
		for _, segno := range []uint64{0, 1, 255, 4096, 4294967295 / seg * 3} {
			name := walFileName(7, segno, seg)
			tli, got, ok := parseWalName(name, seg)
			if !ok || tli != 7 || got != segno {
				t.Errorf("seg %d: %d -> %s -> %d %d %v", seg, segno, name, tli, got, ok)
			}
			if _, _, ok := parseWalName(name+".partial", seg); !ok {
				t.Errorf("%s.partial refused", name)
			}
		}
	}
	if got := walFileName(2, 3, 16<<20); got != "000000020000000000000003" {
		t.Errorf("name = %s", got)
	}
	if got := walFileName(1, 256, 16<<20); got != "000000010000000100000000" {
		t.Errorf("name = %s", got)
	}
	for _, bad := range []string{"", "00000002", "00000002000000000000000", "0000000200000000000000000", "00000002000000000000000g", "00000002000000000000000a", "00000002.history", "000000020000000000000003.backup", "000000020000000000000003.partial.partial", "00000002 00000000000000003"} {
		if _, _, ok := parseWalName(bad, 16<<20); ok {
			t.Errorf("%q accepted", bad)
		}
	}
	// A segment number inside the log id's range only: with 1 GiB segments the low
	// part is below 4.
	if _, _, ok := parseWalName("000000020000000000000004", 1<<30); ok {
		t.Error("segment 4 of a 1 GiB layout accepted")
	}
	if _, _, ok := parseWalName("000000020000000000000003", 1<<30); !ok {
		t.Error("segment 3 of a 1 GiB layout refused")
	}
}

func TestParsePageHeader(t *testing.T) {
	g := testGeom
	good := newSeg(g, 2, 3).bytes()[:g.Blk]
	mut := func(f func(b []byte)) []byte { b := append([]byte(nil), good...); f(b); return b }
	le := binary.LittleEndian
	const a = 3 * (1 << 20)
	for _, tc := range []struct {
		name  string
		b     []byte
		r     tliRange
		addr  uint64
		first bool
		ok    bool
	}{
		{"good", good, exactTLI(2), a, true, true},
		{"range low end", good, tliRange{2, 5}, a, true, true},
		{"range high end", good, tliRange{1, 2}, a, true, true},
		{"below the range", good, tliRange{3, 5}, a, true, false},
		{"above the range", good, tliRange{0, 1}, a, true, false},
		{"wrong timeline", good, exactTLI(3), a, true, false},
		{"wrong address", good, exactTLI(2), 4 * g.Seg, true, false},
		{"short", good[:19], exactTLI(2), a, true, false},
		{"magic", mut(func(b []byte) { b[0] ^= 1 }), exactTLI(2), a, true, false},
		{"unknown flag", mut(func(b []byte) { le.PutUint16(b[2:], 0x13) }), exactTLI(2), a, true, false},
		{"every known flag", mut(func(b []byte) { le.PutUint16(b[2:], xlpAllFlags) }), exactTLI(2), a, true, true},
		{"segment size", mut(func(b []byte) { le.PutUint32(b[32:], 1<<21) }), exactTLI(2), a, true, false},
		{"block size", mut(func(b []byte) { le.PutUint32(b[36:], 2048) }), exactTLI(2), a, true, false},
		{"long header cut", good[:39], exactTLI(2), a, true, false},
		{"first page must be long", mut(func(b []byte) { le.PutUint16(b[2:], 0) }), exactTLI(2), a, true, false},
		{"short header elsewhere", mut(func(b []byte) { le.PutUint16(b[2:], 0) }), exactTLI(2), a, false, true},
	} {
		h, ok := parsePageHeader(tc.b, tc.r, tc.addr, g, tc.first)
		if ok != tc.ok {
			t.Errorf("%s: ok = %v", tc.name, ok)
		}
		if ok && tc.name == "good" && (h.size != walLongHdrSize || h.remLen != 0) {
			t.Errorf("header = %+v", h)
		}
		if ok && tc.name == "short header elsewhere" && h.size != walShortHdrSize {
			t.Errorf("header = %+v", h)
		}
	}
}

func TestTliRange(t *testing.T) {
	r := tliRange{3, 5}
	for tli, want := range map[uint32]bool{2: false, 3: true, 4: true, 5: true, 6: false} {
		if r.has(tli) != want {
			t.Errorf("has(%d) = %v", tli, !want)
		}
	}
	if e := exactTLI(4); !e.has(4) || e.has(3) || e.has(5) {
		t.Errorf("exactTLI(4) = %+v", e)
	}
}

func TestWalGeomValid(t *testing.T) {
	for _, tc := range []struct {
		g  walGeom
		ok bool
	}{
		{walGeom{16 << 20, 8192, xlogPageMagic}, true},
		{walGeom{16 << 20, 8192, xlogPageMagic16}, true},
		{walGeom{1 << 20, 1024, xlogPageMagic}, true},
		{walGeom{1 << 30, 1 << 16, xlogPageMagic}, true},
		{walGeom{16 << 20, 8192, 0}, false},
		{walGeom{16 << 20, 8192, 0xD110}, false},
		{walGeom{16 << 20, 8192, 0xD118}, false},
		{walGeom{1 << 31, 8192, xlogPageMagic}, false},
		{walGeom{1 << 19, 8192, xlogPageMagic}, false},
		{walGeom{16 << 20, 512, xlogPageMagic}, false},
		{walGeom{16 << 20, 1 << 17, xlogPageMagic}, false},
		{walGeom{3 << 20, 8192, xlogPageMagic}, false},
		{walGeom{16 << 20, 3000, xlogPageMagic}, false},
		{walGeom{0, 0, xlogPageMagic}, false},
		{walGeom{1 << 20, 1 << 21, xlogPageMagic}, false},
	} {
		if tc.g.valid() != tc.ok {
			t.Errorf("%+v valid = %v", tc.g, !tc.ok)
		}
	}
}

func FuzzParsePageHeader(f *testing.F) {
	corpusDir(f)
	f.Add(newSeg(testGeom, 2, 3).bytes()[:64], uint32(2), uint64(3<<20), true)
	f.Add([]byte{}, uint32(0), uint64(0), false)
	f.Fuzz(func(t *testing.T, b []byte, tli uint32, addr uint64, first bool) {
		h, ok := parsePageHeader(b, tliRange{tli, tli}, addr, testGeom, first)
		if !ok {
			return
		}
		if h.size != walShortHdrSize && h.size != walLongHdrSize {
			t.Fatalf("size %d", h.size)
		}
		if first && h.size != walLongHdrSize {
			t.Fatal("a first page with a short header")
		}
		if binary.LittleEndian.Uint32(b[4:]) != tli || binary.LittleEndian.Uint64(b[8:]) != addr {
			t.Fatal("accepted a header for another page")
		}
	})
}

// Whatever the file holds, the scan returns and never reads more than the segment.
func FuzzScanSegment(f *testing.F) {
	corpusDir(f)
	s := twoRecs(2, 3)
	s.rec(200)
	f.Add(s.bytes()[:4096], uint64(endOff))
	f.Add([]byte{}, uint64(0))
	f.Add(newSeg(testGeom, 2, 3).bytes()[:2048], uint64(40))
	f.Fuzz(func(t *testing.T, data []byte, off uint64) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, walFileName(2, 3, testGeom.Seg)), data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _ = scanParentWAL(dir, 2, nil, 3*testGeom.Seg+1+off%(testGeom.Seg-1), testGeom)
		_, _ = walEndPosition(dir, testGeom)
	})
}

// The same bytes as the file of a descendant, past and at the switch segment.
func FuzzScanDescendant(f *testing.F) {
	corpusDir(f)
	s := twoRecs(3, 3)
	s.rec(200)
	f.Add(s.bytes()[:4096], uint64(endOff), true)
	f.Add(newSeg(testGeom, 3, 4).bytes()[:2048], uint64(40), false)
	f.Add([]byte{}, uint64(0), true)
	f.Fuzz(func(t *testing.T, data []byte, off uint64, atS bool) {
		dir := t.TempDir()
		segno := uint64(4)
		if atS {
			segno = 3
		}
		if err := os.WriteFile(filepath.Join(dir, walFileName(4, segno, testGeom.Seg)), data, 0o600); err != nil {
			t.Fatal(err)
		}
		holds, err := scanParentWAL(dir, 2, []uint32{3, 4}, 3*testGeom.Seg+1+off%(testGeom.Seg-1), testGeom)
		if err != nil && holds {
			t.Fatalf("holds with an error: %v", err)
		}
		// A file past the switch segment is judged by its first page alone: the
		// scan may claim the member's WAL only if that page is a valid first page
		// of a descendant timeline (3 or 4) at this very address.
		if holds && !atS {
			h, ok := parsePageHeader(data, tliRange{3, 4}, segno*testGeom.Seg, testGeom, true)
			if !ok || (h.tli != 3 && h.tli != 4) {
				t.Fatalf("holds on a file whose first page is not a descendant's: %+v, %v", h, ok)
			}
		}
	})
}
