// Package lineage implements the lineage tokens of W1e (SUPERVISOR.md:2819-2843
// @ 0690cd189709dc39830b268e71a2a889bf9bbcc3, go-supervise/supervisor).
//
// A timeline id is not a name for one fork: two promotions from the same parent
// at the same LSN both take the next free id when no archive is shared, and no
// file kept in pg_wal tells them apart. A promotion therefore carries a token
// τ = (member name, epoch, 128-bit nonce) that lives outside pg_wal, in a list
// the member keeps at the top of its data directory (PGDATA/weft.lineage) and in
// the consensus store.
//
// This package is pure: tokens, the list with its text format and checksum, the
// atomic file, and the comparisons. Anything damaged is an error, never an
// empty list: an empty list would read as "no token", which admits.
package lineage

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// FileName is the list's name at the top of the data directory, where
// pg_basebackup and pg_rewind copy it (they skip only fixed lists), and never
// under pg_wal.
const FileName = "weft.lineage"

// Limits bound what is read: a list holds one entry per timeline of the lineage.
const (
	MaxBytes   = 1 << 20
	MaxEntries = 4096
	maxMember  = 253
	header     = "weft-lineage 1"
)

// The operating-system calls Save depends on, replaceable by tests so that each
// failure is reached and asserted.
var (
	randSource io.Reader = rand.Reader
	fsOpenFile           = os.OpenFile
	fsSync               = func(f *os.File) error { return f.Sync() }
	fsClose              = func(f *os.File) error { return f.Close() }
	fsRename             = os.Rename
)

// Errors. ErrDamaged and ErrUnproven are the refusals: the caller blocks.
var (
	// ErrDamaged is returned for a file or text that does not parse, fails its
	// checksum, or breaks an invariant. It is never an empty list.
	ErrDamaged = errors.New("lineage: list damaged")
	// ErrFork is returned when two lists hold different tokens for one id: the
	// members are on sibling forks.
	ErrFork = errors.New("lineage: different tokens for one timeline id (sibling forks)")
	// ErrUnproven is returned when a list does not cover the member's timeline.
	ErrUnproven = errors.New("lineage unproven")
)

// Token identifies one promotion: (member, epoch) is unique while the store is
// never rolled back, the nonce makes it unique even then.
type Token struct {
	Member string
	Epoch  uint64
	Nonce  [16]byte
}

// NewToken draws a nonce from the operating system's generator.
func NewToken(member string, epoch uint64) (Token, error) {
	t := Token{Member: member, Epoch: epoch}
	if err := validMember(member); err != nil {
		return Token{}, err
	}
	if _, err := io.ReadFull(randSource, t.Nonce[:]); err != nil {
		return Token{}, fmt.Errorf("lineage: nonce: %w", err)
	}
	return t, nil
}

func validMember(m string) error {
	if m == "" || len(m) > maxMember {
		return fmt.Errorf("%w: member name length %d", ErrDamaged, len(m))
	}
	for _, r := range m {
		if r == '/' || r <= ' ' || r == 0x7f {
			return fmt.Errorf("%w: member name %q has a separator or control character", ErrDamaged, m)
		}
	}
	return nil
}

// String renders member/epoch/nonce, nonce in lower-case hex.
func (t Token) String() string {
	return t.Member + "/" + strconv.FormatUint(t.Epoch, 10) + "/" + hex.EncodeToString(t.Nonce[:])
}

// ParseToken is the exact inverse of String; anything else is ErrDamaged.
func ParseToken(s string) (Token, error) {
	// A member name holds no '/', so the first separator ends it and the
	// second ends the epoch. A missing separator leaves an empty epoch or
	// nonce below, which is refused by value, not by an index.
	member, rest, _ := strings.Cut(s, "/")
	ep, n, _ := strings.Cut(rest, "/")
	t := Token{Member: member}
	if err := validMember(t.Member); err != nil {
		return Token{}, err
	}
	if ep == "" || (len(ep) > 1 && ep[0] == '0') {
		return Token{}, fmt.Errorf("%w: epoch %q", ErrDamaged, ep)
	}
	var err error
	if t.Epoch, err = strconv.ParseUint(ep, 10, 64); err != nil {
		return Token{}, fmt.Errorf("%w: epoch %q", ErrDamaged, ep)
	}
	if len(n) != 32 || n != strings.ToLower(n) {
		return Token{}, fmt.Errorf("%w: nonce %q", ErrDamaged, n)
	}
	if _, err := hex.Decode(t.Nonce[:], []byte(n)); err != nil {
		return Token{}, fmt.Errorf("%w: nonce %q", ErrDamaged, n)
	}
	return t, nil
}

// Entry is one element of a list: a bound (TLI, τ), or the single pending
// (parent T, P, τ) written in phase 1 before pg_promote.
type Entry struct {
	Pending bool
	TLI     uint32 // bound: the timeline id
	Parent  uint32 // pending: the timeline promoted from
	P       uint64 // pending: the end of WAL announced, which won the choice
	Token   Token
}

// List is one (timeline id, τ) per timeline of the lineage, plus at most one
// pending entry, last.
type List []Entry

// Get returns the token bound to tli.
func (l List) Get(tli uint32) (Token, bool) {
	for _, e := range l {
		if !e.Pending && e.TLI == tli {
			return e.Token, true
		}
	}
	return Token{}, false
}

// Pending returns the pending entry.
func (l List) Pending() (Entry, bool) {
	for _, e := range l {
		if e.Pending {
			return e, true
		}
	}
	return Entry{}, false
}

// Bound returns the list without its pending entry.
func (l List) Bound() List {
	var out List
	for _, e := range l {
		if !e.Pending {
			out = append(out, e)
		}
	}
	return out
}

// Covers reports whether the list proves timeline t: timeline 1 needs no token
// (no fork is possible without a new id), any other needs its bound token.
func (l List) Covers(t uint32) bool {
	if t <= 1 {
		return true
	}
	_, ok := l.Get(t)
	return ok
}

func (l List) validate() error {
	if len(l) > MaxEntries {
		return fmt.Errorf("%w: %d entries", ErrDamaged, len(l))
	}
	var last uint32
	for i, e := range l {
		if err := validMember(e.Token.Member); err != nil {
			return err
		}
		if e.Pending {
			// Last place and only one follow from each other: a second pending
			// entry leaves the first one not last.
			if i != len(l)-1 || e.Parent == 0 {
				return fmt.Errorf("%w: misplaced pending entry", ErrDamaged)
			}
			if e.Parent < last {
				return fmt.Errorf("%w: pending parent %d below bound %d", ErrDamaged, e.Parent, last)
			}
			continue
		}
		if e.TLI < 2 || e.TLI <= last {
			return fmt.Errorf("%w: bound timeline %d out of order", ErrDamaged, e.TLI)
		}
		last = e.TLI
	}
	return nil
}

// WithPending is phase 1: it appends the pending entry. A list that already
// holds one is refused: the previous promotion is not resolved.
func (l List) WithPending(tok Token, parent uint32, p uint64) (List, error) {
	if _, ok := l.Pending(); ok {
		return nil, errors.New("lineage: a pending entry is already in the list")
	}
	out := append(append(List(nil), l...), Entry{Pending: true, Parent: parent, P: p, Token: tok})
	if err := out.validate(); err != nil {
		return nil, err
	}
	return out, nil
}

// Bind replaces the pending entry by the bound (t, τ).
func (l List) Bind(t uint32) (List, error) {
	pe, ok := l.Pending()
	if !ok {
		return nil, errors.New("lineage: no pending entry to bind")
	}
	if t <= pe.Parent {
		return nil, fmt.Errorf("lineage: bound timeline %d is not above the parent %d", t, pe.Parent)
	}
	out := append(l.Bound(), Entry{TLI: t, Token: pe.Token})
	if err := out.validate(); err != nil {
		return nil, err
	}
	return out, nil
}

// Cancel drops the pending entry.
func (l List) Cancel() List { return l.Bound() }

// WithBound adds (t, τ), as the seed and live adoption do. A different token for
// the same id is ErrFork.
func (l List) WithBound(t uint32, tok Token) (List, error) {
	if have, ok := l.Get(t); ok {
		if have != tok {
			return nil, fmt.Errorf("%w: id %d holds %s, not %s", ErrFork, t, have, tok)
		}
		return l, nil
	}
	out := append(l.Bound(), Entry{TLI: t, Token: tok})
	sortBound(out)
	if pe, ok := l.Pending(); ok {
		out = append(out, pe)
	}
	if err := out.validate(); err != nil {
		return nil, err
	}
	return out, nil
}

func sortBound(l List) {
	for i := 1; i < len(l); i++ {
		for j := i; j > 0 && l[j].TLI < l[j-1].TLI; j-- {
			l[j], l[j-1] = l[j-1], l[j]
		}
	}
}

// Adopt merges the leader's bound list into l: the ids l lacks are added, a
// different token on a shared id is ErrFork (refuse to stream, alert).
func (l List) Adopt(leader List) (List, error) {
	out := l
	for _, e := range leader {
		if e.Pending {
			continue
		}
		var err error
		if out, err = out.WithBound(e.TLI, e.Token); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// Compare is the bootstrap check: on every id both lists hold, the tokens must
// be equal. A difference is ErrFork. A list that does not cover the timeline of
// either member is checked by the caller with Covers.
func Compare(a, b List) error {
	for _, e := range a {
		if e.Pending {
			continue
		}
		if t, ok := b.Get(e.TLI); ok && t != e.Token {
			return fmt.Errorf("%w: id %d holds %s on one member and %s on the other", ErrFork, e.TLI, e.Token, t)
		}
	}
	return nil
}

// Marshal renders the list: a header, one line per entry, and a checksum line
// over everything before it.
func (l List) Marshal() ([]byte, error) {
	if err := l.validate(); err != nil {
		return nil, err
	}
	var b strings.Builder
	b.WriteString(header + "\n")
	for _, e := range l {
		if e.Pending {
			fmt.Fprintf(&b, "pending %d %x %s\n", e.Parent, e.P, e.Token)
		} else {
			fmt.Fprintf(&b, "bound %d %s\n", e.TLI, e.Token)
		}
	}
	sum := sha256.Sum256([]byte(b.String()))
	b.WriteString("sum " + hex.EncodeToString(sum[:]) + "\n")
	if b.Len() > MaxBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrDamaged, b.Len())
	}
	return []byte(b.String()), nil
}

// Unmarshal is strict: any deviation, a bad checksum, a trailing byte, an
// invariant broken, is ErrDamaged. It never returns an empty list for bad input.
func Unmarshal(data []byte) (List, error) {
	if len(data) > MaxBytes {
		return nil, fmt.Errorf("%w: %d bytes", ErrDamaged, len(data))
	}
	s := string(data)
	if !strings.HasSuffix(s, "\n") {
		return nil, fmt.Errorf("%w: no final newline", ErrDamaged)
	}
	lines := strings.Split(strings.TrimSuffix(s, "\n"), "\n")
	if lines[0] != header {
		return nil, fmt.Errorf("%w: header", ErrDamaged)
	}
	last := lines[len(lines)-1]
	body := s[:len(s)-len(last)-1]
	want, ok := strings.CutPrefix(last, "sum ")
	if !ok {
		return nil, fmt.Errorf("%w: no checksum", ErrDamaged)
	}
	sum := sha256.Sum256([]byte(body))
	if want != hex.EncodeToString(sum[:]) {
		return nil, fmt.Errorf("%w: checksum", ErrDamaged)
	}
	var out List
	for _, ln := range lines[1 : len(lines)-1] {
		f := strings.Split(ln, " ")
		var e Entry
		switch {
		case len(f) == 3 && f[0] == "bound":
			t, err := parseU32(f[1])
			if err != nil {
				return nil, err
			}
			tok, err := ParseToken(f[2])
			if err != nil {
				return nil, err
			}
			e = Entry{TLI: t, Token: tok}
		case len(f) == 4 && f[0] == "pending":
			par, err := parseU32(f[1])
			if err != nil {
				return nil, err
			}
			p, err := strconv.ParseUint(f[2], 16, 64)
			if err != nil || strconv.FormatUint(p, 16) != f[2] {
				return nil, fmt.Errorf("%w: position %q", ErrDamaged, f[2])
			}
			tok, err := ParseToken(f[3])
			if err != nil {
				return nil, err
			}
			e = Entry{Pending: true, Parent: par, P: p, Token: tok}
		default:
			return nil, fmt.Errorf("%w: line %q", ErrDamaged, ln)
		}
		out = append(out, e)
	}
	if err := out.validate(); err != nil {
		return nil, err
	}
	return out, nil
}

func parseU32(s string) (uint32, error) {
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil || strconv.FormatUint(v, 10) != s {
		return 0, fmt.Errorf("%w: number %q", ErrDamaged, s)
	}
	return uint32(v), nil
}

// Path is the list's file under a data directory.
func Path(dataDir string) string { return filepath.Join(dataDir, FileName) }

// Load reads the list. A missing file is an empty list and a nil error ONLY for
// a caller that asks (ok=false): absent is not damaged, and the caller decides
// what an absent list means (before the first token, an upgrade seed).
func Load(path string) (l List, ok bool, err error) {
	f, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("lineage: %w", err)
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, MaxBytes+1))
	if err != nil {
		return nil, false, fmt.Errorf("lineage: read %s: %w", path, err)
	}
	l, err = Unmarshal(data)
	if err != nil {
		return nil, true, err
	}
	return l, true, nil
}

// Save replaces the file atomically and durably: temporary file in the same
// directory, write, fsync, rename, fsync of the directory. After a power loss
// the file is the old list or the new, never a prefix.
func Save(path string, l List) error {
	data, err := l.Marshal()
	if err != nil {
		return err
	}
	dir := filepath.Dir(path)
	var rnd [8]byte
	if _, err := io.ReadFull(randSource, rnd[:]); err != nil {
		return fmt.Errorf("lineage: temporary name: %w", err)
	}
	// The name is ours, not CreateTemp's, so removing a failed attempt never
	// needs the file value that a failed open does not give.
	name := path + ".tmp" + hex.EncodeToString(rnd[:])
	tmp, err := fsOpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return fmt.Errorf("lineage: %w", err)
	}
	fail := func(err error) error {
		_ = tmp.Close()
		_ = os.Remove(name)
		return fmt.Errorf("lineage: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fail(err)
	}
	if err := fsSync(tmp); err != nil {
		return fail(err)
	}
	if err := fsClose(tmp); err != nil {
		return fail(err)
	}
	if err := fsRename(name, path); err != nil {
		return fail(err)
	}
	d, err := fsOpenFile(dir, os.O_RDONLY, 0)
	if err != nil {
		return fmt.Errorf("lineage: %w", err)
	}
	defer func() { _ = d.Close() }()
	if err := fsSync(d); err != nil {
		return fmt.Errorf("lineage: sync directory: %w", err)
	}
	return nil
}
