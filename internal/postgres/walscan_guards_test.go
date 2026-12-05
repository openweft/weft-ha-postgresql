package postgres

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The guards of the segment walker, each asserted by itself: a refusal that no
// test sees fail is a refusal nothing keeps.

var errTestBoom = errors.New("boom")

// smallGeom is a legal-shaped geometry small enough to build whole segments.
var smallGeom = walGeom{Seg: 4096, Blk: 1024, Magic: xlogPageMagic}

// fakeReader serves data, counts the reads, and can fail one of them after
// clobbering the caller's buffer.
type fakeReader struct {
	data    []byte
	reads   int
	failAt  int // 1-based number of the read that fails; 0 = none
	failErr error
	eofFull bool // io.EOF together with a full read, as a file does at its very end
}

func (f *fakeReader) ReadAt(p []byte, off int64) (int, error) {
	f.reads++
	if f.failAt == f.reads {
		for i := range p {
			p[i] = 0xEE
		}
		return 0, f.failErr
	}
	n := 0
	if off < int64(len(f.data)) {
		n = copy(p, f.data[off:])
	}
	if n < len(p) || f.eofFull {
		return n, io.EOF
	}
	return n, nil
}

func segOf(img *segImg, size uint64) *walSeg {
	return newWalSeg(&fakeReader{data: img.bytes()}, size, img.g, exactTLI(img.tli), img.base())
}

func walk(w *walSeg, limit uint64) (uint64, []uint64, error) {
	var seen []uint64
	start, err := w.walkChain(limit, func(cur uint64, _ walRecord) bool {
		seen = append(seen, cur)
		return false
	})
	return start, seen, err
}

func TestWalSegPage_CacheAndErrors(t *testing.T) {
	img := newSeg(smallGeom, 2, 3)
	img.rec(100)
	big := append(append([]byte{}, img.bytes()...), img.bytes()...)
	fr := &fakeReader{data: big}
	w := newWalSeg(fr, smallGeom.Seg, smallGeom, exactTLI(2), img.base())
	want := func(idx uint64) string { return string(img.b[idx*1024 : (idx+1)*1024]) }

	if p, err := w.page(0); err != nil || string(p) != want(0) {
		t.Fatalf("page 0: %v, content ok = %v", err, string(p) == want(0))
	}
	if _, err := w.page(0); err != nil || fr.reads != 1 {
		t.Fatalf("a second read of the cached page: reads = %d, err = %v; want 1", fr.reads, err)
	}
	if p, err := w.page(1); err != nil || fr.reads != 2 || string(p) != want(1) {
		t.Fatalf("page 1: reads = %d, err = %v, content ok = %v", fr.reads, err, string(p) == want(1))
	}
	fr.failAt, fr.failErr = 3, errTestBoom
	if _, err := w.page(2); !errors.Is(err, errTestBoom) || errors.Is(err, errWalShort) {
		t.Fatalf("a failing read: %v; want the I/O error itself", err)
	}
	fr.failAt = 0
	if p, err := w.page(1); err != nil || fr.reads != 4 || string(p) != want(1) {
		t.Fatalf("page 1 after a failed read (it clobbered the buffer): reads = %d, err = %v, content ok = %v", fr.reads, err, string(p) == want(1))
	}
}

func TestWalSegPage_EndOfFile(t *testing.T) {
	img := newSeg(smallGeom, 2, 3)
	for _, e := range []error{io.EOF, io.ErrUnexpectedEOF} {
		w := newWalSeg(&fakeReader{failAt: 1, failErr: e}, smallGeom.Seg, smallGeom, exactTLI(2), img.base())
		if _, err := w.page(0); !errors.Is(err, errWalShort) {
			t.Errorf("%v: err = %v; want errWalShort", e, err)
		}
	}
	w := newWalSeg(&fakeReader{data: img.bytes(), eofFull: true}, smallGeom.Seg, smallGeom, exactTLI(2), img.base())
	if _, err := w.page(0); err != nil {
		t.Errorf("EOF reported with a full page: %v; want success", err)
	}
}

func TestWalSegPage_Bounds(t *testing.T) {
	img := newSeg(smallGeom, 2, 3)
	data := append(append([]byte{}, img.bytes()...), img.bytes()...)
	// A size past the segment: the page index itself is refused.
	fr := &fakeReader{data: data}
	w := &walSeg{r: fr, size: 8 * smallGeom.Seg, g: smallGeom, tli: exactTLI(2), base: img.base()}
	if _, err := w.page(smallGeom.Seg / smallGeom.Blk); !errors.Is(err, errWalShort) || fr.reads != 0 {
		t.Errorf("the page after the last: err = %v, reads = %d; want errWalShort, 0", err, fr.reads)
	}
	// A file of exactly one page holds page 0 and not page 1; one byte more still not page 1.
	for _, size := range []uint64{smallGeom.Blk, smallGeom.Blk + 1} {
		fr := &fakeReader{data: data}
		w := newWalSeg(fr, size, smallGeom, exactTLI(2), img.base())
		if _, err := w.page(0); err != nil {
			t.Errorf("size %d: page 0: %v", size, err)
		}
		reads := fr.reads
		if _, err := w.page(1); !errors.Is(err, errWalShort) || fr.reads != reads {
			t.Errorf("size %d: page 1: err = %v, reads %d -> %d; want errWalShort without a read", size, err, reads, fr.reads)
		}
	}
}

func TestReadRecord_Guards(t *testing.T) {
	img := newSeg(smallGeom, 2, 3)
	if _, err := segOf(img, smallGeom.Seg).readRecord(41, false); err == nil || !strings.Contains(err.Error(), "unaligned") {
		t.Errorf("unaligned position: %v", err)
	}
	if _, err := segOf(img, smallGeom.Blk).readRecord(smallGeom.Blk+40, false); !errors.Is(err, errWalShort) {
		t.Errorf("a page beyond the file: %v; want errWalShort", err)
	}
	bad := &walSeg{r: &fakeReader{failAt: 1, failErr: errTestBoom}, size: smallGeom.Seg, g: smallGeom, tli: exactTLI(2), base: img.base()}
	if _, err := bad.readRecord(40, false); !errors.Is(err, errTestBoom) {
		t.Errorf("an I/O error: %v", err)
	}
	// A header that does not fit in its page (a block size that is not a multiple of 8).
	odd := walGeom{Seg: 4080, Blk: 1020, Magic: xlogPageMagic}
	w := newWalSeg(&fakeReader{data: make([]byte, odd.Seg)}, odd.Seg, odd, exactTLI(1), 0)
	if _, err := w.readRecord(1016, false); !errors.Is(err, errWalPage) {
		t.Errorf("a header that crosses its page: %v; want errWalPage", err)
	}
	// ... while one that ends exactly at the page end is read.
	edge := newSeg(smallGeom, 2, 3)
	edge.pos = smallGeom.Blk - 8
	edge.rec(100)
	rec, err := segOf(edge, smallGeom.Seg).readRecord(smallGeom.Blk-8, true)
	if err != nil || rec.Tot != 100 || !rec.CRCOK || rec.End != smallGeom.Blk+walShortHdrSize+92 {
		t.Errorf("a header ending at the page end: %+v, %v", rec, err)
	}
	// A record shorter than its header is not a record; one of exactly the header's size is.
	short := newSeg(smallGeom, 2, 3)
	binary.LittleEndian.PutUint32(short.b[40:], walRecHdrSize-1)
	if _, err := segOf(short, smallGeom.Seg).readRecord(40, false); !errors.Is(err, errWalNotRec) {
		t.Errorf("tot %d: %v; want errWalNotRec", walRecHdrSize-1, err)
	}
	exact := newSeg(smallGeom, 2, 3)
	exact.rec(walRecHdrSize)
	if rec, err := segOf(exact, smallGeom.Seg).readRecord(40, true); err != nil || !rec.CRCOK || rec.End != 40+walRecHdrSize {
		t.Errorf("tot %d: %+v, %v", walRecHdrSize, rec, err)
	}
}

func TestReadRecord_ContinuationPages(t *testing.T) {
	const tot = 2000
	left := uint32(tot - (smallGeom.Blk - 40)) // what page 1 must still announce
	for _, tc := range []struct {
		name string
		info uint16
		rem  uint32
		ok   bool
	}{
		{"valid", xlpFirstContrec, left, true},
		{"flag missing", 0, left, false},
		{"remaining length off by one", xlpFirstContrec, left - 1, false},
	} {
		img := newSeg(smallGeom, 2, 3)
		img.rec(tot)
		img.pageHdr(1, tc.info, tc.rem)
		rec, err := segOf(img, smallGeom.Seg).readRecord(40, true)
		switch {
		case tc.ok && (err != nil || !rec.CRCOK):
			t.Errorf("%s: %+v, %v", tc.name, rec, err)
		case !tc.ok && !errors.Is(err, errWalPage):
			t.Errorf("%s: err = %v; want errWalPage", tc.name, err)
		}
	}
}

func TestNextStart_Guards(t *testing.T) {
	img := newSeg(smallGeom, 2, 3)
	w := segOf(img, smallGeom.Seg)
	for _, tc := range []struct{ end, want uint64 }{{41, 48}, {smallGeom.Seg, smallGeom.Seg}, {smallGeom.Seg + 3, smallGeom.Seg + 8}} {
		if got, err := w.nextStart(tc.end); err != nil || got != tc.want {
			t.Errorf("nextStart(%d) = %d, %v; want %d", tc.end, got, err, tc.want)
		}
	}
	// A page start: the page must be valid, and must not continue a record.
	for _, tc := range []struct {
		name string
		prep func(*segImg)
		want error
		pos  uint64
	}{
		{"invalid page", func(*segImg) {}, errWalPage, 0},
		{"clean page", func(s *segImg) { s.pageHdr(1, 0, 0) }, nil, smallGeom.Blk + walShortHdrSize},
		{"continuation flag", func(s *segImg) { s.pageHdr(1, xlpFirstContrec, 0) }, errWalCont, 0},
		{"remaining length", func(s *segImg) { s.pageHdr(1, 0, 5) }, errWalCont, 0},
	} {
		img := newSeg(smallGeom, 2, 3)
		tc.prep(img)
		got, err := segOf(img, smallGeom.Seg).nextStart(smallGeom.Blk)
		if !errors.Is(err, tc.want) || (tc.want == nil && got != tc.pos) {
			t.Errorf("%s: nextStart = %d, %v; want %d, %v", tc.name, got, err, tc.pos, tc.want)
		}
	}
}

func TestWalkChain_Endings(t *testing.T) {
	// The first page cannot be read at all: an error, not an empty chain.
	if _, seen, err := walk(segOf(newSeg(smallGeom, 2, 3), 100), smallGeom.Seg); !errors.Is(err, errWalShort) || len(seen) != 0 {
		t.Errorf("a file shorter than a page: seen %v, err %v; want errWalShort", seen, err)
	}
	// An invalid first page is an empty chain, not an error.
	if start, seen, err := walk(segOf(&segImg{g: smallGeom, tli: 2, segno: 3, b: make([]byte, smallGeom.Seg)}, smallGeom.Seg), smallGeom.Seg); err != nil || len(seen) != 0 || start != 0 {
		t.Errorf("an invalid first page: start %d, seen %v, err %v", start, seen, err)
	}

	// The leading continuation ends exactly at the page end; what follows is
	// invalid (the chain ends quietly) or unreadable (an error).
	lead := newSeg(smallGeom, 2, 3)
	lead.pageHdr(0, xlpFirstContrec, uint32(smallGeom.Blk-walLongHdrSize))
	if start, seen, err := walk(segOf(lead, smallGeom.Seg), smallGeom.Seg); err != nil || len(seen) != 0 || start != smallGeom.Blk {
		t.Errorf("leading continuation, invalid next page: start %d, seen %v, err %v", start, seen, err)
	}
	if _, seen, err := walk(segOf(lead, smallGeom.Blk), smallGeom.Seg); !errors.Is(err, errWalShort) || len(seen) != 0 {
		t.Errorf("leading continuation, next page beyond the file: seen %v, err %v; want errWalShort", seen, err)
	}

	// ... or it continues a record the walk cannot place: an error that is neither
	// a short file nor an invalid page.
	cont := newSeg(smallGeom, 2, 3)
	cont.pageHdr(0, xlpFirstContrec, uint32(smallGeom.Blk-walLongHdrSize))
	cont.pageHdr(1, xlpFirstContrec, 50)
	if _, seen, err := walk(segOf(cont, smallGeom.Seg), smallGeom.Seg); !errors.Is(err, errWalCont) || len(seen) != 0 {
		t.Errorf("leading continuation, next page continues a record: seen %v, err %v; want errWalCont", seen, err)
	}

	// A record ends exactly at the page end; the next page is invalid or unreadable.
	full := newSeg(smallGeom, 2, 3)
	full.rec(uint32(smallGeom.Blk - walLongHdrSize))
	if start, seen, err := walk(segOf(full, smallGeom.Seg), smallGeom.Seg); err != nil || len(seen) != 1 || start != walLongHdrSize {
		t.Errorf("a record ending at the page end, invalid next page: start %d, seen %v, err %v", start, seen, err)
	}
	if _, seen, err := walk(segOf(full, smallGeom.Blk), smallGeom.Seg); !errors.Is(err, errWalShort) || len(seen) != 1 {
		t.Errorf("a record ending at the page end, next page beyond the file: seen %v, err %v; want one record and errWalShort", seen, err)
	}

	// A record ends exactly at the end of the segment: the walk is over, quietly.
	last := newSeg(smallGeom, 2, 3)
	last.rec(uint32(smallGeom.Seg - walLongHdrSize - 3*walShortHdrSize))
	if _, seen, err := walk(segOf(last, smallGeom.Seg), smallGeom.Seg); err != nil || len(seen) != 1 {
		t.Errorf("a record ending at the segment end: seen %v, err %v", seen, err)
	}
}

func TestHoldsAtS_ContinuationAfterTheChain(t *testing.T) {
	// The chain ends at a page end and the next page continues a record: WAL
	// whose start the walk cannot see is WAL past the switch point.
	img := newSeg(smallGeom, 2, 3)
	img.rec(uint32(smallGeom.Blk - walLongHdrSize))
	img.pageHdr(1, xlpFirstContrec, 50)
	if ok, err := segOf(img, smallGeom.Seg).holdsAtS(2048); err != nil || !ok {
		t.Errorf("a continuation after the chain: %v, %v; want true", ok, err)
	}
	clean := newSeg(smallGeom, 2, 3)
	clean.rec(uint32(smallGeom.Blk - walLongHdrSize))
	clean.pageHdr(1, 0, 0)
	if ok, err := segOf(clean, smallGeom.Seg).holdsAtS(2048); err != nil || ok {
		t.Errorf("a clean page after the chain: %v, %v; want false", ok, err)
	}
}

func TestFileGuards(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "d"), 0o700); err != nil {
		t.Fatal(err)
	}
	g := smallGeom
	if _, err := firstPageValid(filepath.Join(dir, "missing"), exactTLI(2), nil, 3, g); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("firstPageValid of a missing file: %v", err)
	}
	if ok, err := firstPageValid(filepath.Join(dir, "d"), exactTLI(2), nil, 3, g); ok || err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("firstPageValid of a directory: %v, %v", ok, err)
	}
	if _, _, err := openWalSeg(dir, walFile{name: "missing", segno: 3}, g, exactTLI(2), nil); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("openWalSeg of a missing file: %v", err)
	}
	if _, _, err := openWalSeg(dir, walFile{name: "d", segno: 3}, g, exactTLI(2), nil); err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("openWalSeg of a directory: %v", err)
	}
	if _, err := listWalFiles(filepath.Join(dir, "missing"), g, func(uint32, uint64) bool { return true }); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("listWalFiles of a missing directory: %v", err)
	}
}

func TestPageValid_ReadErrors(t *testing.T) {
	img := newSeg(smallGeom, 2, 3)
	if ok, err := pageValid(&fakeReader{failAt: 1, failErr: errTestBoom}, "f", exactTLI(2), nil, 3, smallGeom); ok || !errors.Is(err, errTestBoom) {
		t.Errorf("an I/O error: %v, %v; want it returned", ok, err)
	}
	if ok, err := pageValid(&fakeReader{data: img.bytes(), eofFull: true}, "f", exactTLI(2), nil, 3, smallGeom); err != nil || !ok {
		t.Errorf("EOF with a full page: %v, %v; want a valid page", ok, err)
	}
	if _, err := pageValid(&fakeReader{data: img.bytes()[:100]}, "f", exactTLI(2), nil, 3, smallGeom); !errors.Is(err, errWalShort) {
		t.Errorf("a short file: %v", err)
	}
}

type dirScript struct {
	calls int
}

func (d *dirScript) Readdirnames(int) ([]string, error) {
	d.calls++
	if d.calls == 1 {
		return []string{walFileName(2, 3, smallGeom.Seg)}, errTestBoom
	}
	return nil, io.EOF
}

func TestListWalNames_ReadError(t *testing.T) {
	files, err := listWalNames(&dirScript{}, "x", smallGeom, func(uint32, uint64) bool { return true })
	if !errors.Is(err, errTestBoom) || files != nil {
		t.Errorf("a directory read that fails: %v, %v; want the error", files, err)
	}
}

func TestParseWalName_Length(t *testing.T) {
	for _, name := range []string{"00000002000000000000000", "0000000200000000000000030", "", "00000002000000000000000G"} {
		if _, _, ok := parseWalName(name, smallGeom.Seg); ok {
			t.Errorf("parseWalName(%q) accepted", name)
		}
	}
}

func TestParsePageHeader_ShortBuffers(t *testing.T) {
	if _, ok := parsePageHeader(make([]byte, 19), exactTLI(2), 0, smallGeom, false); ok {
		t.Error("a 19-byte header accepted")
	}
	if _, ok := parsePageHeader(make([]byte, 39), exactTLI(2), 0, smallGeom, true); ok {
		t.Error("a 39-byte long header accepted")
	}
}

func TestScanParentWAL_UnusableGeometry(t *testing.T) {
	if _, err := scanParentWAL(t.TempDir(), 2, nil, 500, walGeom{}); !errors.Is(err, errWalGeometry) {
		t.Errorf("scanParentWAL with no geometry: %v; want errWalGeometry", err)
	}
	if _, err := walEndPosition(t.TempDir(), walGeom{}); !errors.Is(err, errWalGeometry) {
		t.Errorf("walEndPosition with no geometry: %v; want errWalGeometry", err)
	}
}

func TestScanParentWAL_UnopenableSwitchSegment(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, walFileName(tlT, segS, testGeom.Seg)), 0o700); err != nil {
		t.Fatal(err)
	}
	if ok, err := scanT(dir, nil, 500); ok || err == nil || !strings.Contains(err.Error(), "not a regular file") {
		t.Errorf("a directory at the switch segment: %v, %v; want an error", ok, err)
	}
}

// S at a segment start: the whole file is at or after S and rule 1 judges it by
// its first page alone. A descendant's file at that segment holding the pages of
// T (a copy) is not WAL of the descendant, and rule 2 does not apply.
func TestScanParentWAL_SwitchAtASegmentStartIsRule1Only(t *testing.T) {
	dir := t.TempDir()
	put(t, dir, tlT+1, twoRecs(tlT, segS), "")
	if ok, err := scanParentWAL(dir, tlT, []uint32{tlT + 1}, segS*testGeom.Seg, testGeom); err != nil || ok {
		t.Errorf("a copy of T's pages named for T+1: %v, %v; want false", ok, err)
	}
}

// Files are visited in the order of their names (timeline, then segment), so the
// error of a scan never depends on the directory's order.
func TestScanParentWAL_ErrorOfTheFirstFileByName(t *testing.T) {
	dir := t.TempDir()
	for _, n := range []string{walFileName(tlT+1, segS+1, testGeom.Seg), walFileName(tlT, segS+2, testGeom.Seg)} {
		if err := os.Mkdir(filepath.Join(dir, n), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	_, err := scanT(dir, []uint32{tlT + 1}, 500)
	if err == nil || !strings.Contains(err.Error(), walFileName(tlT, segS+2, testGeom.Seg)) {
		t.Errorf("err = %v; want the one of the timeline-%d file", err, tlT)
	}
}

func TestReadWalGeometry_ErrorsByKind(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		row     string
		isGeom  bool // the error is errWalGeometry
		isMajor bool // the error is errWalMajor
		wantErr bool
		magic   uint16
	}{
		{"abc", false, false, true, 0},
		{"16777216", false, false, true, 0},
		{"16777216 8192", false, false, true, 0},
		{"16777217 8192 160000", true, false, true, 0},
		{"16777216 8192 160000", false, false, false, xlogPageMagic16},
		{"16777216 8192 160004", false, false, false, xlogPageMagic16},
		{"16777216 8192 170000", false, false, false, xlogPageMagic},
		{"16777216 8192 170013", false, false, false, xlogPageMagic},
		{"16777216 8192 150013", false, true, true, 0},
		{"16777216 8192 180000", false, true, true, 0},
		{"16777216 8192 90624", false, true, true, 0},
		{"16777216 8192 0", false, true, true, 0},
	} {
		g, err := readWalGeometry(ctx, geomPool{fakeRow{val: tc.row}})
		if (err != nil) != tc.wantErr || errors.Is(err, errWalGeometry) != tc.isGeom || errors.Is(err, errWalMajor) != tc.isMajor || g.Magic != tc.magic {
			t.Errorf("%q: %+v, %v", tc.row, g, err)
		}
	}
}
