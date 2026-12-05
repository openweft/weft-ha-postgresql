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
	tli    uint32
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
	le.PutUint16(s.b[o:], xlogPageMagic)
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

var testGeom = walGeom{Seg: 1 << 20, Blk: 1024}

func writeSeg(t *testing.T, dir, name string, b []byte) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, name), b, 0o600); err != nil {
		t.Fatal(err)
	}
}

func scanOf(t *testing.T, dir string, tli uint32, s uint64) (bool, error) {
	t.Helper()
	return scanTimelineWAL(dir, tli, s, testGeom)
}

// A segment with records ending at endOff; the switch point is just there.
func twoRecords(segno uint64) (*segImg, uint64) {
	s := newSeg(testGeom, 2, segno)
	s.rec(100)
	s.rec(300)
	return s, s.end
}

func TestScan_WhatFollowsTheSwitchPoint(t *testing.T) {
	const segno = 3
	for _, tc := range []struct {
		name    string
		build   func(s *segImg, endOff uint64)
		trunc   int // 0 = whole file
		present bool
		fails   bool
	}{
		{"zeros after S", func(*segImg, uint64) {}, 0, false, false},
		{"stale header with another prev-link", func(s *segImg, _ uint64) { s.recWith(200, 12345, true) }, 0, false, false},
		{"record chained to P, good CRC", func(s *segImg, _ uint64) { s.rec(200) }, 0, true, false},
		{"record chained to P, bad CRC", func(s *segImg, _ uint64) { s.recWith(200, s.prev, false) }, 0, false, false},
		{"record chained to P, a continuation page is not one", func(s *segImg, _ uint64) {
			s.rec(3000)
			clear(s.b[1024 : 1024+walShortHdrSize])
		}, 0, true, false},
		{"record chained to P, file cut short", func(s *segImg, _ uint64) { s.rec(3000) }, 2048, true, false},
		{"record with a length below the header", func(s *segImg, _ uint64) {
			s.rec(200)
			binary.LittleEndian.PutUint32(s.b[s.prev-s.base():], 5)
		}, 0, false, false},
	} {
		dir := t.TempDir()
		s, endOff := twoRecords(segno)
		tc.build(s, endOff)
		b := s.bytes()
		if tc.trunc != 0 {
			b = b[:tc.trunc]
		}
		writeSeg(t, dir, walFileName(2, segno, testGeom.Seg), b)
		got, err := scanOf(t, dir, 2, s.base()+endOff)
		if got != tc.present || (err != nil) != tc.fails {
			t.Errorf("%s: present = %v, err = %v; want present %v, fails %v", tc.name, got, err, tc.present, tc.fails)
		}
	}
}

func TestScan_PartialFileIsRead(t *testing.T) {
	dir := t.TempDir()
	s, endOff := twoRecords(3)
	s.rec(200)
	writeSeg(t, dir, walFileName(2, 3, testGeom.Seg)+".partial", s.bytes())
	if got, err := scanOf(t, dir, 2, s.base()+endOff); !got || err != nil {
		t.Errorf("present = %v, err = %v", got, err)
	}
}

func TestScan_FilesAfterTheSwitchSegment(t *testing.T) {
	sw, endOff := twoRecords(3)
	S := sw.base() + endOff
	hdrAt := func(tli uint32, _, addrSeg uint64) []byte { return newSeg(testGeom, tli, addrSeg).bytes() }
	for _, tc := range []struct {
		name    string
		file    string
		content []byte
		present bool
	}{
		{"valid first page of the next segment", walFileName(2, 4, testGeom.Seg), hdrAt(2, 4, 4), true},
		{"valid first page of a later segment, partial", walFileName(2, 9, testGeom.Seg) + ".partial", hdrAt(2, 9, 9), true},
		{"recycled: the header's address is another segment's", walFileName(2, 4, testGeom.Seg), hdrAt(2, 4, 1), false},
		{"header of another timeline", walFileName(2, 4, testGeom.Seg), hdrAt(3, 4, 4), false},
		{"a file of another timeline is not looked at", walFileName(3, 4, testGeom.Seg), hdrAt(3, 4, 4), false},
		{"zero-filled", walFileName(2, 4, testGeom.Seg), make([]byte, testGeom.Seg), false},
		{"shorter than a header", walFileName(2, 4, testGeom.Seg), []byte{0xD1, 0x16}, false},
		{"a segment before the switch segment holds nothing at S", walFileName(2, 2, testGeom.Seg), hdrAt(2, 2, 2), false},
		{"not a segment name", "00000002000000000000000G", hdrAt(2, 4, 4), false},
		{"name in lower case", "00000002000000000000000a", hdrAt(2, 10, 10), false},
		{"history file", "00000002.history", hdrAt(2, 4, 4), false},
	} {
		dir := t.TempDir()
		writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), sw.bytes())
		writeSeg(t, dir, tc.file, tc.content)
		if got, err := scanOf(t, dir, 2, S); got != tc.present || err != nil {
			t.Errorf("%s: present = %v, err = %v; want %v", tc.name, got, err, tc.present)
		}
	}
}

func TestScan_SwitchPointOnASegmentStart(t *testing.T) {
	S := 3 * testGeom.Seg
	dir := t.TempDir()
	if got, err := scanOf(t, dir, 2, S); got || err != nil {
		t.Errorf("no file: present = %v, err = %v", got, err)
	}
	writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), newSeg(testGeom, 2, 3).bytes())
	if got, err := scanOf(t, dir, 2, S); !got || err != nil {
		t.Errorf("a valid first page at S: present = %v, err = %v", got, err)
	}
	dir = t.TempDir()
	writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), newSeg(testGeom, 2, 1).bytes())
	if got, err := scanOf(t, dir, 2, S); got || err != nil {
		t.Errorf("a recycled file at S: present = %v, err = %v", got, err)
	}
}

func TestScan_SwitchPointOnAPageBoundary(t *testing.T) {
	for _, tc := range []struct {
		name    string
		build   func(s *segImg)
		present bool
	}{
		{"no page header after S", func(*segImg) {}, false},
		{"a page header, no record", func(s *segImg) { s.pageHdr(1, 0, 0) }, false},
		{"a page header and a chained record", func(s *segImg) { s.rec(100) }, true},
		{"a page header that continues a record", func(s *segImg) { s.pageHdr(1, xlpFirstContrec, 50) }, true},
		{"a page header with bytes of a previous record left", func(s *segImg) { s.pageHdr(1, 0, 50) }, true},
		{"a page header of another timeline", func(s *segImg) { s.pageHdr(1, 0, 0); s.b[1024+4] = 9 }, false},
	} {
		dir := t.TempDir()
		s := newSeg(testGeom, 2, 3)
		s.rec(984) // 40 + 984 = 1024: ends on the page boundary
		S := s.base() + s.end
		if s.end != 1024 {
			t.Fatalf("end = %d", s.end)
		}
		tc.build(s)
		writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), s.bytes())
		if got, err := scanOf(t, dir, 2, S); got != tc.present || err != nil {
			t.Errorf("%s: present = %v, err = %v; want %v", tc.name, got, err, tc.present)
		}
	}
}

func TestScan_SwitchPointInTheLastBytesOfASegment(t *testing.T) {
	dir := t.TempDir()
	s := newSeg(testGeom, 2, 3)
	s.rec(uint32(testGeom.Seg - 4 - walLongHdrSize - (testGeom.Seg/testGeom.Blk-1)*walShortHdrSize))
	if s.end != testGeom.Seg-4 {
		t.Fatalf("end = %d, want %d", s.end, testGeom.Seg-4)
	}
	writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), s.bytes())
	if got, err := scanOf(t, dir, 2, s.base()+s.end); got || err != nil {
		t.Errorf("present = %v, err = %v", got, err)
	}
	writeSeg(t, dir, walFileName(2, 4, testGeom.Seg), newSeg(testGeom, 2, 4).bytes())
	if got, err := scanOf(t, dir, 2, s.base()+s.end); !got || err != nil {
		t.Errorf("with the next segment: present = %v, err = %v", got, err)
	}
}

func TestScan_WalkAcrossPagesAndContinuationAtTheStart(t *testing.T) {
	dir := t.TempDir()
	s := newSeg(testGeom, 2, 3)
	// The segment starts with the tail of a record of the previous segment.
	s.b[2] = byte(xlpFirstContrec | xlpLongHeader)
	binary.LittleEndian.PutUint32(s.b[16:], 100)
	s.pos = walLongHdrSize + align8(100)
	s.rec(5000)
	s.rec(70)
	S := s.base() + s.end
	s.rec(64)
	writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), s.bytes())
	if got, err := scanOf(t, dir, 2, S); !got || err != nil {
		t.Errorf("present = %v, err = %v", got, err)
	}
	// A continuation of more than a page.
	s = newSeg(testGeom, 2, 3)
	s.b[2] = byte(xlpFirstContrec | xlpLongHeader)
	binary.LittleEndian.PutUint32(s.b[16:], 1500)
	s.pageHdr(1, xlpFirstContrec, 1500-uint32(testGeom.Blk-walLongHdrSize))
	s.pos = testGeom.Blk + walShortHdrSize + align8(uint64(1500-(testGeom.Blk-walLongHdrSize)))
	s.rec(80)
	writeSeg(t, dir, walFileName(2, 3, testGeom.Seg), s.bytes())
	if got, err := scanOf(t, dir, 2, s.base()+s.end); got || err != nil {
		t.Errorf("long continuation: present = %v, err = %v", got, err)
	}
}

// Whatever cannot be decided is an error: the member is not fresh.
func TestScan_Undecidable(t *testing.T) {
	const segno = 3
	for _, tc := range []struct {
		name  string
		build func(s *segImg) (b []byte, sOff uint64)
	}{
		{"no record ends at S", func(s *segImg) ([]byte, uint64) { s.rec(100); return s.b, s.end + 3 }},
		{"S inside the first record", func(s *segImg) ([]byte, uint64) { s.rec(100); return s.b, 60 }},
		{"S beyond the records", func(s *segImg) ([]byte, uint64) { s.rec(100); return s.b, 5000 }},
		{"a broken prev-link on the way", func(s *segImg) ([]byte, uint64) {
			s.rec(100)
			s.recWith(100, 777, true)
			return s.b, s.end
		}},
		{"an invalid page header on the way", func(s *segImg) ([]byte, uint64) {
			s.rec(3000)
			s.rec(100)
			s.b[1024] = 0
			return s.b, s.end
		}},
		{"a continuation covering S", func(s *segImg) ([]byte, uint64) { s.rec(3000); return s.b, 1100 }},
		{"a file shorter than a page", func(s *segImg) ([]byte, uint64) { s.rec(100); return s.b[:500], 200 }},
		{"first page not a long header", func(s *segImg) ([]byte, uint64) { s.rec(100); s.b[2] = 0; return s.b, s.end }},
		{"first page continuation of length 0", func(s *segImg) ([]byte, uint64) {
			s.rec(100)
			s.b[2] = byte(xlpFirstContrec | xlpLongHeader)
			return s.b, s.end
		}},
		{"first page continuation breaks on the next page", func(s *segImg) ([]byte, uint64) {
			s.rec(100)
			s.b[2] = byte(xlpFirstContrec | xlpLongHeader)
			binary.LittleEndian.PutUint32(s.b[16:], 2000)
			return s.b, s.end
		}},
		{"a page after a record that continues a record", func(s *segImg) ([]byte, uint64) {
			s.rec(984)
			s.rec(100)
			s.pageHdr(1, xlpFirstContrec, 10)
			return s.b, s.end
		}},
	} {
		dir := t.TempDir()
		s := newSeg(testGeom, 2, segno)
		b, sOff := tc.build(s)
		writeSeg(t, dir, walFileName(2, segno, testGeom.Seg), b)
		if got, err := scanOf(t, dir, 2, s.base()+sOff); err == nil || got {
			t.Errorf("%s: present = %v, err = %v; want an error", tc.name, got, err)
		}
	}
}

func TestScan_Errors(t *testing.T) {
	if _, err := scanTimelineWAL(t.TempDir(), 2, 100, walGeom{Seg: 3, Blk: 1}); !errors.Is(err, errWalGeometry) {
		t.Errorf("bad geometry: %v", err)
	}
	if _, err := scanOf(t, t.TempDir(), 2, 0); err == nil {
		t.Error("switch point 0 gave a verdict")
	}
	if _, err := scanOf(t, filepath.Join(t.TempDir(), "absent"), 2, 100); err == nil {
		t.Error("a missing directory gave a verdict")
	}
	// A directory named like a later segment, and one named like the switch segment.
	for _, segno := range []uint64{4, 3} {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, walFileName(2, segno, testGeom.Seg)), 0o700); err != nil {
			t.Fatal(err)
		}
		if got, err := scanOf(t, dir, 2, 3*testGeom.Seg+500); got || err == nil {
			t.Errorf("a directory for segment %d: present = %v, err = %v", segno, got, err)
		}
	}
	// Too many entries.
	defer func(n int) { walMaxDirEntries = n }(walMaxDirEntries)
	walMaxDirEntries = 3
	dir := t.TempDir()
	for _, n := range []string{"a", "b", "c", "d"} {
		writeSeg(t, dir, n, nil)
	}
	if got, err := scanOf(t, dir, 2, 100); got || err == nil {
		t.Errorf("more entries than the bound: present = %v, err = %v", got, err)
	}
	writeSeg(t, dir, "e", nil)
	walMaxDirEntries = 5
	if _, err := scanOf(t, dir, 2, 100); err != nil {
		t.Errorf("exactly at the bound: %v", err)
	}
}

func TestWalNames(t *testing.T) {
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
	for _, tc := range []struct {
		name  string
		b     []byte
		tli   uint32
		addr  uint64
		first bool
		ok    bool
	}{
		{"good", good, 2, 3 * g.Seg, true, true},
		{"wrong timeline", good, 3, 3 * g.Seg, true, false},
		{"wrong address", good, 2, 4 * g.Seg, true, false},
		{"short", good[:19], 2, 3 * g.Seg, true, false},
		{"magic", mut(func(b []byte) { b[0] ^= 1 }), 2, 3 * g.Seg, true, false},
		{"unknown flag", mut(func(b []byte) { le.PutUint16(b[2:], 0x13) }), 2, 3 * g.Seg, true, false},
		{"every known flag", mut(func(b []byte) { le.PutUint16(b[2:], xlpAllFlags) }), 2, 3 * g.Seg, true, true},
		{"segment size", mut(func(b []byte) { le.PutUint32(b[32:], 1<<21) }), 2, 3 * g.Seg, true, false},
		{"block size", mut(func(b []byte) { le.PutUint32(b[36:], 2048) }), 2, 3 * g.Seg, true, false},
		{"long header cut", good[:39], 2, 3 * g.Seg, true, false},
		{"first page must be long", mut(func(b []byte) { le.PutUint16(b[2:], 0) }), 2, 3 * g.Seg, true, false},
		{"short header elsewhere", mut(func(b []byte) { le.PutUint16(b[2:], 0) }), 2, 3 * g.Seg, false, true},
	} {
		h, ok := parsePageHeader(tc.b, tc.tli, tc.addr, g, tc.first)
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

func TestWalGeomValid(t *testing.T) {
	for _, tc := range []struct {
		g  walGeom
		ok bool
	}{
		{walGeom{16 << 20, 8192}, true},
		{walGeom{1 << 20, 1024}, true},
		{walGeom{1 << 30, 1 << 16}, true},
		{walGeom{1 << 31, 8192}, false},
		{walGeom{1 << 19, 8192}, false},
		{walGeom{16 << 20, 512}, false},
		{walGeom{16 << 20, 1 << 17}, false},
		{walGeom{3 << 20, 8192}, false},
		{walGeom{16 << 20, 3000}, false},
		{walGeom{0, 0}, false},
		{walGeom{1 << 20, 1 << 21}, false},
	} {
		if tc.g.valid() != tc.ok {
			t.Errorf("%+v valid = %v", tc.g, !tc.ok)
		}
	}
}

func FuzzParsePageHeader(f *testing.F) {
	f.Add(newSeg(testGeom, 2, 3).bytes()[:64], uint32(2), uint64(3<<20), true)
	f.Add([]byte{}, uint32(0), uint64(0), false)
	f.Fuzz(func(t *testing.T, b []byte, tli uint32, addr uint64, first bool) {
		h, ok := parsePageHeader(b, tli, addr, testGeom, first)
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
	s, endOff := twoRecords(3)
	s.rec(200)
	f.Add(s.bytes()[:4096], endOff)
	f.Add([]byte{}, uint64(0))
	f.Add(newSeg(testGeom, 2, 3).bytes()[:2048], uint64(40))
	f.Fuzz(func(t *testing.T, data []byte, off uint64) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, walFileName(2, 3, testGeom.Seg)), data, 0o600); err != nil {
			t.Fatal(err)
		}
		_, _ = scanTimelineWAL(dir, 2, 3*testGeom.Seg+1+off%(testGeom.Seg-1), testGeom)
	})
}
