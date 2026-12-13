package postgres

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Does a member hold WAL of a timeline T past the switch point S_T that a higher
// timeline's history file records for T?
//
// A member that stopped on timeline T before S_T may keep announcing T, provided
// it holds no valid WAL past S_T on T, nor on any timeline U with T < U <= h
// that follows T in its own history (h is the highest timeline of its pg_wal):
// such WAL is acknowledged work that the election would not see. The end of WAL
// as SQL reports it cannot answer that (the replay position ignores WAL on T past
// S_T that a later file shadows, and the name of the highest segment is wrong
// because PostgreSQL recycles old segments under FUTURE names), so the files are
// read here. This is the provisional rule set of go-supervise#10 round 20, head
// 9f853b4; the wording may still move, which is why validators and walker are
// parameterised (timeline range and lineage set, segment, switch offset).
//
// Layout and checks read from REL_17_STABLE 9ae6f45:
//   - xlog_internal.h: XLogPageHeaderData (magic, info, tli, pageaddr, rem_len),
//     the long header (sysid, seg_size, xlog_blcksz) of a file's first page, the
//     flags XLP_FIRST_IS_CONTRECORD 0x1 and XLP_LONG_HEADER 0x2, XLOG_PAGE_MAGIC
//     0xD116, headers MAXALIGNed (24 and 40 bytes);
//   - xlogrecord.h: the 24-byte XLogRecord (xl_tot_len, xl_xid, xl_prev, xl_info,
//     xl_rmid, xl_crc);
//   - xlogreader.c: ValidXLogRecordHeader :1144-1189 (length, prev-link must be
//     the previous record's position), ValidXLogRecord :1206-1228 (CRC-32C of the
//     body, then of the header up to xl_crc), the page address check :1326.
//
// The on-disk integers are native-endian; little-endian is assumed (amd64, arm64).
//
// Rules (S = S_T, seg(S) = S / wal_segment_size, files may be .partial):
//
//	0. Refuse if, for a timeline U with T < U <= h, (a) a file named for U past
//	   seg(S) has a valid first page header: magic, long header, xlp_tli in
//	   (T, U] AND a timeline of the history file (the range, not U alone,
//	   because the first file named U after a switch in mid segment is a COPY of
//	   its parent's segment and carries the parent's timeline in its first page;
//	   the range alone is not enough: the value must appear in the history),
//	   xlp_pageaddr = the segment's start; or (b) U's file for seg(S) holds a
//	   validated record starting at or after MAXALIGN(S), or crossing S (the walk
//	   of rule 2, where each page's xlp_tli is T or a timeline of the history,
//	   at most U, and never lower than the previous page's: the walk stops there).
//	1. Refuse if a file named T past seg(S) has a valid first page header (xlp_tli
//	   = T).
//	2. Walk the records of T's file for seg(S), and of its .partial when both
//	   exist (StartupXLOG, xlog.c:5288-5312 at 9ae6f45: at promotion, with
//	   archiving on, the old timeline's last segment is archived as
//	   <name>.partial, so a regular file and a .partial can coexist; refuse if
//	   EITHER refuses), from its first page: each record
//	   must have xl_tot_len >= 24, an xl_prev equal to the previous record's
//	   position (the first record has no predecessor in the file), and a correct
//	   CRC-32C. Refuse if a validated record starts at MAXALIGN(S) (after the page
//	   header when that is a page start) or crosses S. Admit if the WAL ends or
//	   the chain breaks below S, or if T has no file for seg(S): stale bytes at S
//	   are not WAL.
//
// "Past seg(S)" means a segment number above seg(S), or at or above it when S
// starts a segment (the whole file is then at or after S).
//
// Whatever cannot be decided is an error, which makes the member not fresh and
// raises an alert: an I/O error, a file shorter than a page, a leading
// continuation that cannot be resolved, a record that runs off its segment, a
// bound exceeded. That costs liveness only.

const (
	xlogPageMagic   = 0xD116 // PostgreSQL 17, read from REL_17_STABLE
	xlogPageMagic16 = 0xD113 // PostgreSQL 16, read from real pg_wal files (PG16 lane)
	xlpFirstContrec = 0x0001
	xlpLongHeader   = 0x0002
	xlogPageMagic19 = 0xD122 // PostgreSQL 19, read from REL_19_STABLE 46bdf07 (xlog_internal.h:35)
	// xlpAllFlags is the xlp_info mask of 16 and 17 (XLP_FIRST_IS_OVERWRITE_CONTRECORD
	// 0x0008 included; XLP_BKP_REMOVABLE is 0x0004, REL_17 xlog_internal.h:78-82);
	// xlpAllFlags19 is XLP_ALL_FLAGS of 19 (xlog_internal.h:75-81 at 46bdf07),
	// where 0x0008 is not a defined flag: the flag that was 0x0008 on 17 is
	// 0x0004 on 19 (REL_19 xlog_internal.h:79). See walGeom.allFlags.
	xlpAllFlags     = 0x000F
	xlpAllFlags19   = 0x0007
	walShortHdrSize = 24 // MAXALIGN(20)
	walLongHdrSize  = 40 // MAXALIGN(40)
	walRecHdrSize   = 24 // SizeOfXLogRecord
)

// majorMagic holds the verified server majors only, each with its
// XLOG_PAGE_MAGIC. The expected magic is derived ONCE per scan from the major in
// PG_VERSION, read offline with the geometry from pg_controldata (readWalGeometry;
// a live server's major must agree) as walGeom.Magic, and a page is judged against that one value: a page of
// the other major's magic is invalid. A major that is not in the table cannot be
// read (errWalMajor): the member is not fresh and an alert is raised before any
// file is scanned. Reading an unknown magic as "an invalid page" would make rules
// 0, 1 and 2 see "no valid WAL past S" and admit (fail-open).
var majorMagic = map[uint64]uint16{16: xlogPageMagic16, 17: xlogPageMagic, 19: xlogPageMagic19}

// magicOfVersionNum returns the page magic of the major of a server_version_num
// (PostgreSQL 10 and later: major * 10000 + minor), false for a major that is not
// verified. Production reads the major from PG_VERSION; tests use this form.
func magicOfVersionNum(num uint64) (uint16, bool) {
	m, ok := majorMagic[num/10000]
	return m, ok
}

// walMaxDirEntries bounds the entries read from pg_wal: past it the scan gives no
// verdict. A variable so that a test can lower it.
var walMaxDirEntries = 1 << 16

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

var (
	errWalShort    = errors.New("WAL file too short")
	errWalPage     = errors.New("invalid WAL page header")
	errWalNotRec   = errors.New("not a record header")
	errWalGeometry = errors.New("unusable WAL geometry")
	errWalMajor    = errors.New("server major version whose WAL page magic is not verified (16, 17 and 19 are)")
	errWalBound    = errors.New("record walk bound exceeded")
	// errWalCont: a VALID page header after a record's end carries data of its
	// own (a continuation), which no chain of records explains.
	errWalCont = errors.New("valid page after the last record continues a record")
)

// walGeom is wal_segment_size and wal_block_size in bytes, and the
// XLOG_PAGE_MAGIC the server's major writes.
type walGeom struct {
	Seg, Blk uint64
	Magic    uint16
}

// valid: PostgreSQL allows segments of 1 MiB to 1 GiB and blocks of 1 KiB to 64
// KiB, both powers of two, a segment holding whole blocks. The magic must be one
// of a verified major (a zero magic would match a zero-filled page).
func (g walGeom) valid() bool {
	pow2 := func(v uint64) bool { return v != 0 && v&(v-1) == 0 }
	return pow2(g.Seg) && pow2(g.Blk) && g.Seg >= 1<<20 && g.Seg <= 1<<30 && g.Blk >= 1<<10 && g.Blk <= 1<<16 && g.Seg%g.Blk == 0 &&
		(g.Magic == xlogPageMagic || g.Magic == xlogPageMagic16 || g.Magic == xlogPageMagic19)
}

// allFlags is the xlp_info mask of the major whose page magic g carries: 0x0007
// on 19 (XLP_FIRST_IS_OVERWRITE_CONTRECORD, 0x0008 on 17, is 0x0004 on 19,
// REL_19 xlog_internal.h:79), 0x000F on 16 and 17. A flag above the mask makes
// the page invalid, so 0x0008 is refused on 19 and accepted on 17.
func (g walGeom) allFlags() uint16 {
	if g.Magic == xlogPageMagic19 {
		return xlpAllFlags19
	}
	return xlpAllFlags
}

func align8(x uint64) uint64 { return (x + 7) &^ 7 }

// tliRange is the set of timelines a page header may carry: Lo <= xlp_tli <= Hi.
type tliRange struct{ Lo, Hi uint32 }

func (r tliRange) has(t uint32) bool { return r.Lo <= t && t <= r.Hi }

func exactTLI(t uint32) tliRange { return tliRange{t, t} }

// pageHdr is the part of a validated page header the walker uses.
type pageHdr struct {
	info   uint16
	tli    uint32
	remLen uint32
	size   uint64 // header size: 40 when long, else 24
}

// inLineage: a nil set admits every timeline; otherwise xlp_tli must be a member.
func inLineage(set map[uint32]bool, tli uint32) bool { return set == nil || set[tli] }

// parsePageHeader validates the header at the start of b for the page that must
// be at pageaddr on a timeline of r. first requires the long header of a file's
// first page. A long header must also carry this server's segment and block size.
func parsePageHeader(b []byte, r tliRange, addr uint64, g walGeom, first bool) (pageHdr, bool) {
	if len(b) < 20 {
		return pageHdr{}, false
	}
	le := binary.LittleEndian
	info := le.Uint16(b[2:])
	if le.Uint16(b[0:]) != g.Magic || info&^g.allFlags() != 0 || !r.has(le.Uint32(b[4:])) || le.Uint64(b[8:]) != addr {
		return pageHdr{}, false
	}
	h := pageHdr{info: info, tli: le.Uint32(b[4:]), remLen: le.Uint32(b[16:]), size: walShortHdrSize}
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
	tli    tliRange
	in     map[uint32]bool // when non-nil, xlp_tli must also be a member (the history's lineage)
	last   uint32          // xlp_tli of the previous page read: it never goes down
	base   uint64          // LSN of the segment's first byte
	buf    []byte
	bufIdx uint64
	have   bool
}

func newWalSeg(r io.ReaderAt, size uint64, g walGeom, tli tliRange, base uint64) *walSeg {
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
	if !ok || !inLineage(w.in, h.tli) || h.tli < w.last {
		return pageHdr{}, fmt.Errorf("%w: page %d", errWalPage, idx)
	}
	w.last = h.tli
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
	var hdr [walRecHdrSize]byte
	got, crc := 0, uint32(0)
	remaining, cur := uint64(0), pos
	for first := true; first || remaining > 0; first = false {
		pg, err := w.page(cur / w.g.Blk) // the one place a page is read
		if err != nil {
			return rec, err
		}
		o := cur % w.g.Blk
		if first {
			if o+8 > w.g.Blk {
				return rec, errWalPage
			}
			tot := binary.LittleEndian.Uint32(pg[o:])
			if tot < walRecHdrSize {
				return rec, errWalNotRec
			}
			rec.Tot, remaining = tot, uint64(tot)
		}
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
// and past the page header when that is a page start (which must then be valid;
// a valid page that continues a record is errWalCont). A result at or past the
// segment's end is returned as is.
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
		return 0, errWalCont
	}
	return e + h.size, nil
}

// walkChain walks the validated records of the segment from its first page and
// calls visit(offset, record) for each; visit returns true to stop. The chain
// ends, with a nil error, where the first page is invalid, a record fails
// validation (length, prev-link to the previous record, CRC-32C, an invalid
// continuation page), or the segment ends. A first page that continues a record
// of the previous file is skipped: it must resolve within limit bytes into the
// segment, else the walk cannot be decided. It returns the offset of the first
// record's position (after the header and that continuation). Errors: I/O, a
// short file, a record that runs off the segment, errWalCont, errWalBound.
func (w *walSeg) walkChain(limit uint64, visit func(cur uint64, rec walRecord) bool) (uint64, error) {
	// A failed read leaves h zero: the first nextStart below reads the same page
	// again and returns the same verdict (nil for an invalid page, else the error).
	h, _ := w.hdr(0)
	cur := h.size
	if h.info&xlpFirstContrec != 0 {
		rem := uint64(h.remLen)
		if rem == 0 {
			return 0, fmt.Errorf("leading continuation of length 0: %w", errWalPage)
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
			if err == nil && (ph.info&xlpFirstContrec == 0 || uint64(ph.remLen) != rem) {
				err = errWalPage
			}
			if err != nil {
				return 0, fmt.Errorf("leading continuation cannot be resolved at page %d: %w", pg, err)
			}
			cur = pg*w.g.Blk + ph.size
		}
		if cur > limit {
			return 0, fmt.Errorf("leading continuation runs to %d, past %d", cur, limit)
		}
	}
	start := cur
	// step is nextStart where an invalid page ends the chain: the end of the
	// segment, which the loop below treats as the end of the walk.
	step := func(end uint64) (uint64, error) {
		n, err := w.nextStart(end)
		if errors.Is(err, errWalPage) {
			return w.g.Seg, nil
		}
		return n, err
	}
	cur, err := step(cur)
	if err != nil {
		return start, err
	}
	var prev uint64
	for i := uint64(0); i <= w.g.Seg/walRecHdrSize; i++ {
		if cur >= w.g.Seg {
			return start, nil
		}
		rec, err := w.readRecord(cur, true)
		switch {
		case errors.Is(err, errWalNotRec), errors.Is(err, errWalPage):
			return start, nil
		case err != nil:
			return start, err
		case !rec.CRCOK || (i > 0 && rec.Prev != prev):
			return start, nil
		}
		if visit(cur, rec) {
			return start, nil
		}
		prev = w.base + cur
		if cur, err = step(rec.End); err != nil {
			return start, err
		}
	}
	return start, errWalBound
}

// holdsAtS applies rule 2 to this file: a validated record starting at or after
// the switch offset sOff (> 0), or crossing it, is WAL; where the chain ends or
// breaks below sOff there is none.
func (w *walSeg) holdsAtS(sOff uint64) (bool, error) {
	holds := false
	_, err := w.walkChain(sOff, func(cur uint64, rec walRecord) bool {
		holds = rec.End > sOff || cur >= sOff
		return holds
	})
	if errors.Is(err, errWalCont) {
		return true, nil
	}
	return holds, err
}

// lastEnd is the position just after the last validated record of the file (or
// after its first page header and leading continuation when it holds none), as an
// offset. It tolerates what holdsAtS must refuse: a record that runs off the
// segment simply ends the walk. Ranking only.
func (w *walSeg) lastEnd() (uint64, error) {
	var last uint64
	first, err := w.walkChain(w.g.Seg, func(_ uint64, rec walRecord) bool {
		last = rec.End
		return false
	})
	if errors.Is(err, errWalCont) || errors.Is(err, errWalShort) {
		err = nil
	}
	return max(first, last), err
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
// for segment segno on a timeline of r: one page is read. A file shorter than a
// page cannot be judged (errWalShort).
func firstPageValid(path string, r tliRange, in map[uint32]bool, segno uint64, g walGeom) (bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	if _, err := statRegular(f); err != nil {
		return false, fmt.Errorf("%s: %w", path, err)
	}
	return pageValid(f, filepath.Base(path), r, in, segno, g)
}

// statRegular is the size of an open file that must be a regular one: a
// directory, a device or a pipe named like a segment is not WAL.
func statRegular(f *os.File) (int64, error) {
	st, err := f.Stat()
	if err != nil || !st.Mode().IsRegular() {
		return 0, fmt.Errorf("not a regular file (%v)", err)
	}
	return st.Size(), nil
}

// pageValid reads the first page of a segment from rd (name is for messages).
func pageValid(rd io.ReaderAt, name string, r tliRange, in map[uint32]bool, segno uint64, g walGeom) (bool, error) {
	buf := make([]byte, g.Blk)
	n, err := rd.ReadAt(buf, 0)
	if err != nil && !errors.Is(err, io.EOF) {
		return false, err
	}
	if uint64(n) < g.Blk {
		return false, fmt.Errorf("%s: %w", name, errWalShort)
	}
	h, ok := parsePageHeader(buf[:n], r, segno*g.Seg, g, true)
	return ok && inLineage(in, h.tli), nil
}

// walFile is one segment file of pg_wal.
type walFile struct {
	name  string
	tli   uint32
	segno uint64
}

// listWalFiles reads the directory, bounded by walMaxDirEntries, and returns the
// segment files for which keep(tli, segno) is true.
func listWalFiles(dir string, g walGeom, keep func(tli uint32, segno uint64) bool) ([]walFile, error) {
	d, err := os.Open(dir)
	if err != nil {
		return nil, err
	}
	defer func() { _ = d.Close() }()
	return listWalNames(d, dir, g, keep)
}

// listWalNames is listWalFiles over any directory reader.
func listWalNames(d interface {
	Readdirnames(n int) ([]string, error)
}, dir string, g walGeom, keep func(tli uint32, segno uint64) bool) ([]walFile, error) {
	var out []walFile
	for seen := 0; ; {
		names, rerr := d.Readdirnames(256)
		seen += len(names)
		if seen > walMaxDirEntries {
			return nil, fmt.Errorf("more than %d entries in %s", walMaxDirEntries, dir)
		}
		for _, n := range names {
			if t, segno, ok := parseWalName(n, g.Seg); ok && keep(t, segno) {
				out = append(out, walFile{n, t, segno})
			}
		}
		if errors.Is(rerr, io.EOF) {
			return out, nil
		}
		if rerr != nil {
			return nil, rerr
		}
	}
}

// openWalSeg opens a segment file for walking.
func openWalSeg(dir string, f walFile, g walGeom, r tliRange, in map[uint32]bool) (*walSeg, func(), error) {
	fh, err := os.Open(filepath.Join(dir, f.name))
	if err != nil {
		return nil, nil, err
	}
	size, err := statRegular(fh)
	if err != nil {
		_ = fh.Close()
		return nil, nil, fmt.Errorf("%s: %w", f.name, err)
	}
	w := newWalSeg(fh, uint64(size), g, r, f.segno*g.Seg)
	w.in = in
	return w, func() { _ = fh.Close() }, nil
}

// descendant is a timeline that follows the member's in the history file of the
// highest timeline, with the switch point at which it left its OWN parent: ids
// can skip (1->2->4) and the parent of U is the entry before it in that file,
// not U-1.
type descendant struct {
	TLI  uint32
	From uint64 // switch point of U's parent in the history; 0 = no bound beyond S_T
}

// scanParentWAL is scanLineage with descendants that carry no bound of their own
// (every scan then starts at S_T).
func scanParentWAL(dir string, t uint32, desc []uint32, s uint64, g walGeom) (holds bool, err error) {
	ds := make([]descendant, len(desc))
	for i, u := range desc {
		ds[i] = descendant{TLI: u}
	}
	return scanLineage(dir, t, ds, s, g)
}

// scanLineage applies rules 0-2 of the file comment to <dir> for the member's
// timeline t, the timelines desc listed after t in its history (each above t),
// and the switch point s of t. holds = the member holds valid WAL past its start
// on t or on a timeline of desc; a non-nil error = it cannot be decided (not
// fresh). The scan of t starts at s, that of a descendant U at max(s, From_U):
// before it a file of U is a copy or stale. Every file is judged against the
// start of its own timeline (startOf), which is where a check of a file that is
// outside the lineage would hook in.
func scanLineage(dir string, t uint32, desc []descendant, s uint64, g walGeom) (holds bool, err error) {
	if !g.valid() {
		return false, errWalGeometry
	}
	if s == 0 {
		return false, errors.New("switch point 0")
	}
	segS := s / g.Seg
	startOf := make(map[uint32]uint64, len(desc)+1) // t and its descendants: the files to read
	startOf[t] = s
	below := make(map[uint32]bool, len(desc)) // the descendants alone: valid xlp_tli of rule 0(a)
	for _, u := range desc {
		if u.TLI <= t {
			return false, fmt.Errorf("descendant timeline %d is not above %d", u.TLI, t)
		}
		startOf[u.TLI] = max(s, u.From)
		below[u.TLI] = true
	}
	files, err := listWalFiles(dir, g, func(x uint32, segno uint64) bool { _, ok := startOf[x]; return ok && segno >= segS })
	if err != nil {
		return false, err
	}
	// A stable order, so that a verdict never depends on the directory's: the name
	// is fixed-width upper-case hex, timeline then segment, so it sorts by both.
	sort.Slice(files, func(i, j int) bool { return files[i].name < files[j].name })
	for _, f := range files { // rules 1 and 0(a)
		st := startOf[f.tli]
		low := st/g.Seg + 1
		if st%g.Seg == 0 {
			low = st / g.Seg // the start begins the segment: the whole file is at or after it
		}
		if f.segno < low {
			continue
		}
		r := exactTLI(t)
		if f.tli != t {
			r = tliRange{t + 1, f.tli}
		}
		var in map[uint32]bool
		if f.tli != t {
			in = below // the value must appear in the history file, not only in the range
		}
		ok, err := firstPageValid(filepath.Join(dir, f.name), r, in, f.segno, g)
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	want := make(map[uint32]bool, len(startOf))
	for x := range startOf {
		want[x] = true
	}
	for _, f := range files { // rules 2 and 0(b)
		st := startOf[f.tli]
		if st%g.Seg == 0 || f.segno != st/g.Seg {
			continue
		}
		var in map[uint32]bool
		if f.tli != t {
			in = want // T (a copy's first page) or a timeline of the history, never lower than the page before
		}
		w, closeFn, err := openWalSeg(dir, f, g, tliRange{t, f.tli}, in)
		if err != nil {
			return false, err
		}
		ok, err := w.holdsAtS(st - f.segno*g.Seg)
		closeFn()
		if err != nil {
			return false, fmt.Errorf("%s: %w", f.name, err)
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

// scanOffLineage is rule 0' (go-supervise/supervisor 7b0bfc0, docs/design/
// SUPERVISOR.md lines 2697-2698, quoted in the README): REFUSE, not fresh with an
// alert, if pg_wal holds a file named for a timeline V that is not t and not in
// the lineage (listed in h.history, or h itself), or V.partial, at ANY segment
// number, whose first page header is valid: xlp_magic right and xlp_pageaddr =
// the segment start, whatever its xlp_tli. A V below t counts too. A foreign
// .history file alone does not refuse: only segments are read. It returns the
// name of the first such file in name order, "" when there is none; a non-nil
// error = it cannot be decided (a first page that cannot be read), which makes
// the member not fresh as well.
func scanOffLineage(dir string, t uint32, lineageIDs map[uint32]bool, g walGeom) (file string, err error) {
	if !g.valid() {
		return "", errWalGeometry
	}
	files, err := listWalFiles(dir, g, func(x uint32, _ uint64) bool { return x != t && !lineageIDs[x] })
	if err != nil {
		return "", err
	}
	sort.Slice(files, func(i, j int) bool { return files[i].name < files[j].name })
	for _, f := range files {
		ok, err := firstPageValid(filepath.Join(dir, f.name), tliRange{0, ^uint32(0)}, nil, f.segno, g)
		if err != nil {
			return "", err
		}
		if ok {
			return f.name, nil
		}
	}
	return "", nil
}

// walEndPosition is the end of the WAL the files of pg_wal hold, for RANKING
// only (admission never uses it): the end of the last validated record of the
// highest segment that has a valid first page, on any timeline. 0 when no file
// has one. A file that cannot be read is skipped, and a timeline without a file
// (a standby that holds U's history file but no WAL of U) contributes nothing:
// it is never an error here. Regular files and .partial files both count.
//
// With the history file of M, the highest timeline in the directory, a file of U
// counts only from segment seg(S_{U-1}), where S_{U-1} is the switch point at
// which U left its predecessor (the scan of a descendant starts at
// max(S_T, S_{U-1}) and S_{U-1} >= S_T): below it a file of U is a copy or
// stale. That covers T and every descendant, and also the ancestors of T (a
// superset, harmless for a ranking). A timeline absent from that history is
// skipped; when the history cannot be read, every file counts.
func walEndPosition(dir string, g walGeom) (uint64, error) {
	if !g.valid() {
		return 0, errWalGeometry
	}
	files, err := listWalFiles(dir, g, func(uint32, uint64) bool { return true })
	if err != nil {
		return 0, err
	}
	var top uint32
	for _, f := range files {
		top = max(top, f.tli)
	}
	var from map[uint32]uint64 // timeline -> first segment that counts; nil = all
	if top > 1 {
		if data, err := os.ReadFile(filepath.Join(dir, fmt.Sprintf("%08X.history", top))); err == nil && len(data) <= historyMaxBytes {
			if h, err := parseHistory(data, top); err == nil && len(h) > 0 {
				from = map[uint32]uint64{h[0].TLI: 0}
				for i := range h {
					next := top
					if i+1 < len(h) {
						next = h[i+1].TLI
					}
					from[next] = h[i].Switch / g.Seg
				}
			}
		}
	}
	if from != nil {
		kept := files[:0]
		for _, f := range files {
			if lo, ok := from[f.tli]; ok && f.segno >= lo {
				kept = append(kept, f)
			}
		}
		files = kept
	}
	sort.Slice(files, func(i, j int) bool { return files[i].segno > files[j].segno })
	var best uint64
	for i := 0; i < len(files); {
		j := i
		for j < len(files) && files[j].segno == files[i].segno {
			j++
		}
		for _, f := range files[i:j] {
			ok, err := firstPageValid(filepath.Join(dir, f.name), tliRange{1, f.tli}, nil, f.segno, g)
			if err != nil || !ok {
				continue
			}
			w, closeFn, err := openWalSeg(dir, f, g, tliRange{1, f.tli}, nil)
			if err != nil {
				continue
			}
			end, err := w.lastEnd()
			closeFn()
			if err == nil {
				best = max(best, f.segno*g.Seg+end)
			}
		}
		if best != 0 {
			return best, nil
		}
		i = j
	}
	return 0, nil
}
