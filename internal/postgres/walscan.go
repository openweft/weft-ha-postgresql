package postgres

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// Does a member hold WAL of timeline T at or after the switch point S?
//
// A member that stopped on timeline T before the switch point S that a higher
// timeline's history records for T may keep announcing T, provided it holds no
// WAL on T at or after S: such WAL is acknowledged work that the election would
// not see. The end of WAL as SQL reports it cannot answer that (the replay
// position ignores WAL on T past S that a T+1 file shadows, see
// XLogFileReadAnyTLI in xlogrecovery.c, and the name of the highest segment is
// wrong because PostgreSQL recycles old segments under FUTURE names, xlog.c
// around :3200 and :3994), so the files are read here.
//
// Layout and rules read from REL_17_STABLE 9ae6f45:
//   - xlog_internal.h: XLogPageHeaderData (magic, info, tli, pageaddr, rem_len),
//     the long header (sysid, seg_size, xlog_blcksz) of a file's first page, the
//     flags XLP_FIRST_IS_CONTRECORD 0x1 and XLP_LONG_HEADER 0x2, XLOG_PAGE_MAGIC
//     0xD116, headers MAXALIGNed (24 and 40 bytes);
//   - xlogrecord.h: the 24-byte XLogRecord (xl_tot_len, xl_xid, xl_prev, xl_info,
//     xl_rmid, xl_crc);
//   - xlogreader.c: ValidXLogRecordHeader :1144-1189 (length, prev-link must be
//     the previous record's position), ValidXLogRecord :1206-1228 (CRC-32C of the
//     body, then of the header up to xl_crc), the page address check :1326, the
//     continuation cross-check of xlp_rem_len :771.
//
// The on-disk integers are native-endian; little-endian is assumed (amd64, arm64).
//
// Two rules, both read-only and bounded:
//  1. A file named for T (also .partial) with a segment number above the one
//     holding S, whose first page has a valid long header (magic, XLP_LONG_HEADER,
//     tli = T, pageaddr = the segment's start), holds WAL on T past S. A recycled
//     file carries another address and a zero-filled one no magic: both are ignored.
//  2. In T's file at the segment holding S, the records are walked from the
//     segment's start until one ends exactly at S (S is the end of the last
//     complete record): its position is P. The record position after S is
//     MAXALIGN(S) (after the page header when that is a page start). WAL is
//     present there only if a record header validates: xl_tot_len >= 24 and xl_prev
//     = P; a record that is complete must also carry a correct CRC-32C, an
//     incomplete (torn) one counts as present. Stale bytes with another xl_prev,
//     which a recycled file and a walreceiver that writes only what it received
//     leave behind, are not WAL.
//
// Whatever cannot be decided (no record ends at S, an invalid page on the way, a
// short or unreadable file, a bound exceeded) is an error: the member is not
// fresh. That costs liveness only. A member whose WAL on T ends in a record that
// continues over S, or whose file lost its start, is refused until an operator
// runs timeline-override or the member is re-cloned.

const (
	xlogPageMagic   = 0xD116
	xlpFirstContrec = 0x0001
	xlpLongHeader   = 0x0002
	xlpAllFlags     = 0x000F
	walShortHdrSize = 24 // MAXALIGN(20)
	walLongHdrSize  = 40 // MAXALIGN(40)
	walRecHdrSize   = 24 // SizeOfXLogRecord
)

// walMaxDirEntries bounds the entries read from pg_wal: past it the scan gives no
// verdict. A variable so that a test can lower it.
var walMaxDirEntries = 1 << 16

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	errWalShort    = errors.New("WAL file too short")
	errWalPage     = errors.New("invalid WAL page header")
	errWalNotRec   = errors.New("not a record header")
	errWalGeometry = errors.New("unusable WAL geometry")
)

// walGeom is wal_segment_size and wal_block_size in bytes.
type walGeom struct{ Seg, Blk uint64 }

// valid: PostgreSQL allows segments of 1 MiB to 1 GiB and blocks of 1 KiB to 64
// KiB, both powers of two, a segment holding whole blocks.
func (g walGeom) valid() bool {
	pow2 := func(v uint64) bool { return v != 0 && v&(v-1) == 0 }
	return pow2(g.Seg) && pow2(g.Blk) && g.Seg >= 1<<20 && g.Seg <= 1<<30 && g.Blk >= 1<<10 && g.Blk <= 1<<16 && g.Seg%g.Blk == 0
}

func align8(x uint64) uint64 { return (x + 7) &^ 7 }

// pageHdr is the part of a validated page header the walker uses.
type pageHdr struct {
	info   uint16
	remLen uint32
	size   uint64 // header size: 40 when long, else 24
}

// parsePageHeader validates the header at the start of b for the page that must
// be at pageaddr on timeline tli. first requires the long header of a file's
// first page. A long header must also carry this server's segment and block size.
func parsePageHeader(b []byte, tli uint32, addr uint64, g walGeom, first bool) (pageHdr, bool) {
	if len(b) < 20 {
		return pageHdr{}, false
	}
	le := binary.LittleEndian
	info := le.Uint16(b[2:])
	if le.Uint16(b[0:]) != xlogPageMagic || info&^xlpAllFlags != 0 || le.Uint32(b[4:]) != tli || le.Uint64(b[8:]) != addr {
		return pageHdr{}, false
	}
	h := pageHdr{info: info, remLen: le.Uint32(b[16:]), size: walShortHdrSize}
	if info&xlpLongHeader != 0 {
		if len(b) < walLongHdrSize || uint64(le.Uint32(b[32:])) != g.Seg || uint64(le.Uint32(b[36:])) != g.Blk {
			return pageHdr{}, false
		}
		h.size = walLongHdrSize
	} else if first {
		return pageHdr{}, false
	}
	return h, true
}

// walSeg reads one WAL file page by page: memory is one page.
type walSeg struct {
	r      io.ReaderAt
	size   uint64
	g      walGeom
	tli    uint32
	base   uint64 // LSN of the segment's first byte
	buf    []byte
	bufIdx uint64
	have   bool
}

func newWalSeg(r io.ReaderAt, size uint64, g walGeom, tli uint32, base uint64) *walSeg {
	return &walSeg{r: r, size: min(size, g.Seg), g: g, tli: tli, base: base}
}

func (w *walSeg) page(idx uint64) ([]byte, error) {
	if w.have && w.bufIdx == idx {
		return w.buf, nil
	}
	if idx >= w.g.Seg/w.g.Blk || (idx+1)*w.g.Blk > w.size {
		return nil, errWalShort
	}
	if w.buf == nil {
		w.buf = make([]byte, w.g.Blk)
	}
	n, err := w.r.ReadAt(w.buf, int64(idx*w.g.Blk))
	if n == len(w.buf) {
		err = nil
	}
	if err != nil {
		w.have = false
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, errWalShort
		}
		return nil, err
	}
	w.have, w.bufIdx = true, idx
	return w.buf, nil
}

func (w *walSeg) hdr(idx uint64) (pageHdr, error) {
	b, err := w.page(idx)
	if err != nil {
		return pageHdr{}, err
	}
	h, ok := parsePageHeader(b, w.tli, w.base+idx*w.g.Blk, w.g, idx == 0)
	if !ok {
		return pageHdr{}, fmt.Errorf("%w: page %d", errWalPage, idx)
	}
	return h, nil
}

// walRecord is what readRecord learned about the record at one position.
type walRecord struct {
	Tot      uint32
	Prev     uint64
	HavePrev bool   // the first 16 header bytes were read
	End      uint64 // offset just after the record, page headers included
	CRCOK    bool   // only when readRecord was asked for the CRC and reached the end
}

// readRecord follows the record starting at segment offset pos (8-aligned, past
// any page header) through its continuation pages, which must be valid, carry
// XLP_FIRST_IS_CONTRECORD and an xlp_rem_len equal to what is left. The returned
// record is filled as far as it was read, also when err is not nil.
func (w *walSeg) readRecord(pos uint64, wantCRC bool) (rec walRecord, err error) {
	if pos%8 != 0 {
		return rec, errors.New("unaligned record position")
	}
	pg, err := w.page(pos / w.g.Blk)
	if err != nil {
		return rec, err
	}
	o := pos % w.g.Blk
	if o+8 > w.g.Blk {
		return rec, errWalPage
	}
	tot := binary.LittleEndian.Uint32(pg[o:])
	if tot < walRecHdrSize {
		return rec, errWalNotRec
	}
	rec.Tot = tot
	var hdr [walRecHdrSize]byte
	got, crc := 0, uint32(0)
	remaining, cur := uint64(tot), pos
	for remaining > 0 {
		if pg, err = w.page(cur / w.g.Blk); err != nil {
			return rec, err
		}
		o = cur % w.g.Blk
		n := min(remaining, w.g.Blk-o)
		chunk := pg[o : o+n]
		c := copy(hdr[got:], chunk)
		got += c
		if wantCRC {
			crc = crc32.Update(crc, castagnoli, chunk[c:])
		}
		if got >= 16 && !rec.HavePrev {
			rec.Prev, rec.HavePrev = binary.LittleEndian.Uint64(hdr[8:]), true
		}
		cur += n
		remaining -= n
		if remaining > 0 {
			h, err := w.hdr(cur / w.g.Blk)
			if err != nil {
				return rec, err
			}
			if h.info&xlpFirstContrec == 0 || uint64(h.remLen) != remaining {
				return rec, fmt.Errorf("%w: continuation at %d", errWalPage, cur)
			}
			cur += h.size
		}
	}
	rec.End = cur
	if wantCRC {
		crc = crc32.Update(crc, castagnoli, hdr[:20])
		rec.CRCOK = crc == binary.LittleEndian.Uint32(hdr[20:])
	}
	return rec, nil
}

// nextStart is where the record after one ending at end begins: MAXALIGN(end),
// and past the page header when that is a page start (which must then be valid and
// not a continuation). A result at or past the segment's end is returned as is.
func (w *walSeg) nextStart(end uint64) (uint64, error) {
	e := align8(end)
	if e >= w.g.Seg || e%w.g.Blk != 0 {
		return e, nil
	}
	h, err := w.hdr(e / w.g.Blk)
	if err != nil {
		return 0, err
	}
	if h.info&xlpFirstContrec != 0 || h.remLen != 0 {
		return 0, fmt.Errorf("%w: page at %d continues a record", errWalPage, e)
	}
	return e + h.size, nil
}

// predecessor walks the records of the segment from its start until one ends
// exactly at sOff, and returns that record's offset.
func (w *walSeg) predecessor(sOff uint64) (uint64, error) {
	h, err := w.hdr(0)
	if err != nil {
		return 0, err
	}
	cur := h.size
	if h.info&xlpFirstContrec != 0 {
		rem := uint64(h.remLen)
		if rem == 0 {
			return 0, fmt.Errorf("%w: continuation of length 0", errWalPage)
		}
		for pg := uint64(0); ; {
			if left := (pg+1)*w.g.Blk - cur; rem <= left {
				cur += rem
				break
			} else {
				rem -= left
			}
			pg++
			ph, err := w.hdr(pg)
			if err != nil {
				return 0, err
			}
			if ph.info&xlpFirstContrec == 0 || uint64(ph.remLen) != rem {
				return 0, fmt.Errorf("%w: continuation at page %d", errWalPage, pg)
			}
			cur = pg*w.g.Blk + ph.size
		}
	}
	if cur, err = w.nextStart(cur); err != nil {
		return 0, err
	}
	var prev uint64
	for i := uint64(0); i <= w.g.Seg/walRecHdrSize; i++ {
		if cur >= sOff {
			return 0, fmt.Errorf("no record ends at the switch point: the next starts at %d, past %d", cur, sOff)
		}
		rec, err := w.readRecord(cur, false)
		if err != nil {
			return 0, fmt.Errorf("walking to the switch point at %d: %w", cur, err)
		}
		if i > 0 && rec.Prev != prev {
			return 0, fmt.Errorf("record at %d has prev-link %d, want %d", cur, rec.Prev, prev)
		}
		if rec.End == sOff {
			return cur, nil
		}
		if rec.End > sOff {
			return 0, fmt.Errorf("the record at %d continues over the switch point (ends at %d, switch point %d)", cur, rec.End, sOff)
		}
		prev = w.base + cur
		if cur, err = w.nextStart(rec.End); err != nil {
			return 0, err
		}
	}
	return 0, errors.New("record walk bound exceeded")
}

// afterSwitch reports whether a record follows the predecessor ending at sOff.
func (w *walSeg) afterSwitch(sOff, pAbs uint64) (bool, error) {
	p := align8(sOff)
	if p >= w.g.Seg {
		return false, nil // the next segment's first page: rule 1 reads it
	}
	pos := p
	if p%w.g.Blk == 0 {
		h, err := w.hdr(p / w.g.Blk)
		if errors.Is(err, errWalPage) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		if h.info&xlpFirstContrec != 0 || h.remLen != 0 {
			return true, nil // a valid page that follows S with data of its own
		}
		pos = p + h.size
	}
	rec, err := w.readRecord(pos, true)
	switch {
	case errors.Is(err, errWalNotRec):
		return false, nil
	case !rec.HavePrev:
		if err == nil {
			err = errors.New("record header unreadable")
		}
		return false, err
	case rec.Prev != pAbs:
		return false, nil
	case err == nil:
		return rec.CRCOK, nil
	case errors.Is(err, errWalShort) || errors.Is(err, errWalPage):
		return true, nil // torn: a header chained to P with its body missing
	}
	return false, err
}

// walFileName is the name of a segment file of timeline tli.
func walFileName(tli uint32, segno, segSize uint64) string {
	per := uint64(1<<32) / segSize
	return fmt.Sprintf("%08X%08X%08X", tli, uint32(segno/per), uint32(segno%per))
}

// parseWalName splits a segment name (24 upper-case hex digits, optionally
// .partial) into timeline and segment number.
func parseWalName(name string, segSize uint64) (tli uint32, segno uint64, ok bool) {
	name = strings.TrimSuffix(name, ".partial")
	if len(name) != 24 {
		return 0, 0, false
	}
	for _, c := range name {
		if (c < '0' || c > '9') && (c < 'A' || c > 'F') {
			return 0, 0, false
		}
	}
	t, _ := strconv.ParseUint(name[0:8], 16, 32)
	lo, _ := strconv.ParseUint(name[8:16], 16, 32)
	hi, _ := strconv.ParseUint(name[16:24], 16, 32)
	per := uint64(1<<32) / segSize
	if hi >= per {
		return 0, 0, false
	}
	return uint32(t), lo*per + hi, true
}

// firstPageValid reports whether the file starts with a valid long page header
// for (tli, segno): one page is read.
func firstPageValid(path string, tli uint32, segno uint64, g walGeom) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	st, err := f.Stat()
	if err != nil {
		return false, err
	}
	if !st.Mode().IsRegular() {
		return false, fmt.Errorf("%s is not a regular file", path)
	}
	buf := make([]byte, g.Blk)
	n, err := f.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	_, ok := parsePageHeader(buf[:n], tli, segno*g.Seg, g, true)
	return ok, nil
}

// scanTimelineWAL applies the two rules of the file comment to <dir> for
// timeline tli and switch point s. present = the member holds WAL on tli at or
// after s; a non-nil error = it cannot be decided (not fresh).
func scanTimelineWAL(dir string, tli uint32, s uint64, g walGeom) (present bool, err error) {
	if !g.valid() {
		return false, errWalGeometry
	}
	if s == 0 {
		return false, errors.New("switch point 0")
	}
	segS := s / g.Seg
	low := segS + 1
	if s%g.Seg == 0 {
		low = segS // S starts the segment: the whole file is at or after S
	}
	d, err := os.Open(dir)
	if err != nil {
		return false, err
	}
	defer func() { _ = d.Close() }()
	var atS, later []string
	for seen := 0; ; {
		names, rerr := d.Readdirnames(256)
		seen += len(names)
		if seen > walMaxDirEntries {
			return false, fmt.Errorf("more than %d entries in %s", walMaxDirEntries, dir)
		}
		for _, n := range names {
			t, segno, ok := parseWalName(n, g.Seg)
			switch {
			case !ok || t != tli:
			case segno >= low:
				later = append(later, n)
			case segno == segS:
				atS = append(atS, n)
			}
		}
		if errors.Is(rerr, io.EOF) {
			break
		}
		if rerr != nil {
			return false, rerr
		}
	}
	for _, n := range later {
		_, segno, _ := parseWalName(n, g.Seg)
		ok, err := firstPageValid(filepath.Join(dir, n), tli, segno, g)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	for _, n := range atS {
		f, err := os.Open(filepath.Join(dir, n))
		if err != nil {
			return false, err
		}
		st, err := f.Stat()
		if err != nil || !st.Mode().IsRegular() {
			_ = f.Close()
			return false, fmt.Errorf("%s: not a regular file (%v)", n, err)
		}
		w := newWalSeg(f, uint64(st.Size()), g, tli, segS*g.Seg)
		sOff := s - segS*g.Seg
		var pOff uint64
		pOff, err = w.predecessor(sOff)
		if err == nil {
			present, err = w.afterSwitch(sOff, w.base+pOff)
		}
		_ = f.Close()
		if err != nil {
			return false, fmt.Errorf("%s: %w", n, err)
		}
		if present {
			return true, nil
		}
	}
	return false, nil
}
