package postgres

// Lineage tokens, the local half (SUPERVISOR.md:2819-2843 @
// 0690cd189709dc39830b268e71a2a889bf9bbcc3). The node keeps a list of
// (timeline id, token) in PGDATA/weft.lineage with at most one pending entry
// written before pg_promote. Whether that pending entry became a timeline is
// decided from the files of the data directory alone, never from the answer of
// pg_promote (which may be false while the promotion goes on).

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	lin "github.com/openweft/weft-ha-postgresql/internal/lineage"
)

// ErrLineageUncertain is returned when the files do not decide the outcome of a
// pending promotion: the node neither announces nor campaigns until they do.
var ErrLineageUncertain = errors.New("lineage uncertain")

// BindKind is the outcome of BindLineage.
type BindKind int

const (
	// BindNone: there is no pending entry.
	BindNone BindKind = iota
	// BindWait: Postgres is up and still recovering; decide at a later tick.
	BindWait
	// BindBound: outcome (a), a new timeline above the parent exists.
	BindBound
	// BindCancelled: outcome (b), none exists and the node is down.
	BindCancelled
)

// BindResult carries what the store needs: for BindBound the new timeline and
// its switch point P′; for BindCancelled nothing more than the token.
type BindResult struct {
	Kind   BindKind
	Token  lin.Token
	TLI    uint32
	Parent uint32
	Switch uint64

	stray []string // WAL files above the parent, quarantined by CommitLineage on a cancellation
}

// Hole is a timeline of the node's own history that its list does not cover:
// the child of Parent, left at Switch.
type Hole struct {
	TLI    uint32
	Parent uint32
	Switch uint64
}

// WithDataDir names the data directory, for the decisions taken while Postgres is
// down (SHOW data_directory cannot be asked then). Empty keeps the SQL answer.
func WithDataDir(dir string) Option {
	return func(c *LocalController) { c.dataDirPath = dir }
}

func (c *LocalController) dataDirectory(ctx context.Context) (string, error) {
	if c.dataDirPath != "" {
		return filepath.Clean(c.dataDirPath), nil
	}
	pool, err := c.connect(ctx)
	if err != nil {
		return "", err
	}
	return dataDir(ctx, pool)
}

// pgState reports whether Postgres is up and, if so, whether it is in recovery.
// When the SQL fails, the server is called down only if postmaster.pid is absent
// or names a dead process; a live process that does not answer is an error.
func (c *LocalController) pgState(ctx context.Context, dd string) (up, recovering bool, err error) {
	if c.stateFn != nil {
		return c.stateFn(ctx)
	}
	pool, perr := c.connect(ctx)
	if perr == nil {
		qctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		qerr := pool.QueryRow(qctx, "SELECT pg_is_in_recovery()").Scan(&recovering)
		if qerr == nil {
			return true, recovering, nil
		}
		perr = qerr
	}
	alive, aerr := postmasterAlive(dd)
	if aerr != nil {
		return false, false, fmt.Errorf("%w: SQL failed (%v) and postmaster.pid is unreadable: %v", ErrLineageUncertain, perr, aerr)
	}
	if alive {
		return false, false, fmt.Errorf("%w: SQL failed (%v) while the postmaster is alive", ErrLineageUncertain, perr)
	}
	return false, false, nil
}

// killFn is the liveness probe of postmasterAlive (signal 0: nothing is
// delivered, only the existence of the process and the right to signal it are
// checked); a seam so a test can make the probe fail in any way.
var killFn = syscall.Kill

// postmasterAlive reads <dd>/postmaster.pid: absent means down, a dead pid means
// down, anything unreadable is an error.
func postmasterAlive(dd string) (bool, error) {
	b, err := os.ReadFile(filepath.Join(dd, "postmaster.pid"))
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	first, _, _ := strings.Cut(string(b), "\n")
	pid, err := strconv.Atoi(strings.TrimSpace(first))
	if err != nil || pid <= 0 {
		return false, fmt.Errorf("postmaster.pid first line %q is not a pid", first)
	}
	if err := killFn(pid, 0); err != nil {
		if errors.Is(err, syscall.ESRCH) {
			return false, nil
		}
		if errors.Is(err, syscall.EPERM) {
			return true, nil
		}
		return false, err
	}
	return true, nil
}

// Lineage returns the local list; an absent file is an empty list, a damaged one
// is an error, never an empty list.
func (c *LocalController) Lineage(ctx context.Context) (lin.List, error) {
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return nil, err
	}
	l, _, err := lin.Load(lin.Path(dd))
	return l, err
}

// RecordPending is phase 1 on the node: it re-checks the two refusals of Promote
// (restore_command empty, EXECUTE granted), then appends the pending entry and
// syncs the file. It must return before pg_promote is called.
func (c *LocalController) RecordPending(ctx context.Context, tok lin.Token, parent uint32, p uint64) error {
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	if !c.restoreCommandClear(ctx, pool, "promote") {
		return fmt.Errorf("promotion refused: %w", ErrRestoreCommand)
	}
	if !c.promoteGranted(ctx, pool) {
		return fmt.Errorf("promotion refused: %w", ErrPrivileges)
	}
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return err
	}
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		return err
	}
	l, err = l.WithPending(tok, parent, p)
	if err != nil {
		return err
	}
	return lin.Save(lin.Path(dd), l)
}

// BindLineage resolves the pending entry from the data directory (see scanBind).
func (c *LocalController) BindLineage(ctx context.Context) (BindResult, error) {
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return BindResult{}, err
	}
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		return BindResult{}, err
	}
	pe, ok := l.Pending()
	if !ok {
		return BindResult{}, nil
	}
	up, rec, err := c.pgState(ctx, dd)
	if err != nil {
		return BindResult{}, err
	}
	if up && rec {
		return BindResult{Kind: BindWait, Token: pe.Token}, nil
	}
	sc, err := scanBind(dd, pe.Parent, pe.P)
	if err != nil {
		return BindResult{}, err
	}
	switch {
	case sc.bound:
		return BindResult{Kind: BindBound, Token: pe.Token, TLI: sc.tli, Parent: pe.Parent, Switch: sc.switchPoint}, nil
	case up:
		return BindResult{}, fmt.Errorf("%w: no timeline above %d while Postgres is running; the cancellation needs it down", ErrLineageUncertain, pe.Parent)
	}
	return BindResult{Kind: BindCancelled, Token: pe.Token, Parent: pe.Parent, stray: sc.stray}, nil
}

// CommitLineage applies a decision of BindLineage to the node, once the store
// holds it: the pending entry becomes bound, or is dropped after the WAL of the
// promotion that never completed was quarantined and the next start made a
// standby. It is repeatable: BindLineage decides again from the files until the
// pending entry is gone.
func (c *LocalController) CommitLineage(ctx context.Context, res BindResult) error {
	if res.Kind != BindBound && res.Kind != BindCancelled {
		return nil
	}
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return err
	}
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		return err
	}
	if pe, ok := l.Pending(); !ok || pe.Token != res.Token {
		return fmt.Errorf("%w: the pending entry changed since it was decided", ErrLineageUncertain)
	}
	if res.Kind == BindBound {
		nl, err := l.Bind(res.TLI)
		if err != nil {
			return err
		}
		return lin.Save(lin.Path(dd), nl)
	}
	if err := quarantine(dd, res.stray, c.log.Warn); err != nil {
		return err
	}
	if err := ensureStandbySignal(dd); err != nil {
		return err
	}
	if err := lin.Save(lin.Path(dd), l.Cancel()); err != nil {
		return err
	}
	c.log.Error("promotion cancelled: no timeline above the parent exists; the node restarts as a standby", "parent", res.Parent, "token", res.Token.String(), "quarantined", len(res.stray))
	return nil
}

// scan is the verdict of scanBind.
type scan struct {
	bound       bool
	tli         uint32
	switchPoint uint64
	stray       []string // WAL files above the parent, to quarantine on cancellation
}

// scanBind decides, from <dd>/pg_wal alone, the outcome of a promotion from
// parent at P:
//
//	(a) exactly one history file above parent, whose last entry has parent as
//	    its parent and a switch point P′ <= P, and every WAL segment above parent
//	    is of that timeline: bound;
//	(b) no history file above parent: cancelled (the segments above parent, a
//	    new timeline that never completed, are listed as stray);
//	(c) anything else: ErrLineageUncertain.
func scanBind(dd string, parent uint32, p uint64) (scan, error) {
	uncertain := func(f string, a ...any) (scan, error) {
		return scan{}, fmt.Errorf("%w: %s", ErrLineageUncertain, fmt.Sprintf(f, a...))
	}
	ents, err := os.ReadDir(filepath.Join(dd, "pg_wal"))
	if err != nil {
		return uncertain("%v", err)
	}
	var hist []uint32
	type seg struct {
		tli  uint32
		name string
	}
	var segs []seg
	for _, e := range ents {
		n := e.Name()
		if t, ok := walTLI(n, ".history", 8); ok {
			if t > parent {
				hist = append(hist, t)
			}
			continue
		}
		if t, ok := walTLI(n, "", 24); ok && t > parent {
			segs = append(segs, seg{t, n})
		} else if t, ok := walTLI(n, ".partial", 24); ok && t > parent {
			segs = append(segs, seg{t, n})
		}
	}
	switch len(hist) {
	case 0:
		s := scan{}
		for _, sg := range segs {
			s.stray = append(s.stray, sg.name)
		}
		return s, nil
	case 1:
	default:
		return uncertain("%d history files above timeline %d", len(hist), parent)
	}
	t := hist[0]
	h, err := readHistoryFile(dd, t)
	if err != nil || len(h) == 0 {
		return uncertain("history of timeline %d is unreadable (%v)", t, err)
	}
	last := h[len(h)-1]
	if last.TLI != parent {
		return uncertain("timeline %d leaves timeline %d, not %d", t, last.TLI, parent)
	}
	if last.Switch > p {
		return uncertain("timeline %d switches at %X/%X, beyond the announced %X/%X", t, uint32(last.Switch>>32), uint32(last.Switch), uint32(p>>32), uint32(p))
	}
	for _, sg := range segs {
		if sg.tli != t {
			return uncertain("WAL segment %s is of timeline %d, not %d", sg.name, sg.tli, t)
		}
	}
	return scan{bound: true, tli: t, switchPoint: last.Switch}, nil
}

// walTLI parses name as 8 hex digits of timeline, then (for a segment) 16 more,
// then suffix; hexLen is the length of the part before the suffix.
func walTLI(name, suffix string, hexLen int) (uint32, bool) {
	if !strings.HasSuffix(name, suffix) {
		return 0, false
	}
	core := strings.TrimSuffix(name, suffix)
	if len(core) != hexLen {
		return 0, false
	}
	var v uint32
	for i, r := range core {
		d, ok := upperHexDigit(r)
		if !ok {
			return 0, false
		}
		if i < 8 {
			v = v<<4 | d
		}
	}
	return v, true
}

// upperHexDigit is the value of r when it is 0-9 or A-F: Postgres writes WAL
// names in upper case only.
func upperHexDigit(r rune) (uint32, bool) {
	switch {
	case r >= '0' && r <= '9':
		return uint32(r - '0'), true
	case r >= 'A' && r <= 'F':
		return uint32(r-'A') + 10, true
	}
	return 0, false
}

// quarantine moves files of <dd>/pg_wal to a directory beside the data
// directory: renamed, never deleted.
func quarantine(dd string, names []string, warn func(string, ...any)) error {
	if len(names) == 0 {
		return nil
	}
	q := filepath.Join(dd+".weft-quarantine", time.Now().UTC().Format("20060102T150405Z"))
	if err := os.MkdirAll(q, 0o700); err != nil {
		return fmt.Errorf("quarantine: %w", err)
	}
	for _, n := range names {
		if err := os.Rename(filepath.Join(dd, "pg_wal", n), filepath.Join(q, n)); err != nil {
			return fmt.Errorf("quarantine %s: %w", n, err)
		}
	}
	if err := syncDirFn(q); err != nil {
		return err
	}
	if err := syncDirFn(filepath.Join(dd, "pg_wal")); err != nil {
		return err
	}
	warn("WAL of a promotion that never completed was moved out of PGDATA", "to", q, "files", len(names))
	return nil
}

// ensureStandbySignal makes the next start a standby, so a cancelled promotion
// cannot come back as a primary on the old timeline.
func ensureStandbySignal(dd string) error {
	p := filepath.Join(dd, "standby.signal")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		return fmt.Errorf("standby.signal: %w", err)
	}
	if err := syncFileFn(f); err != nil {
		f.Close()
		return err
	}
	if err := closeFileFn(f); err != nil {
		return err
	}
	return syncDirFn(dd)
}

// Seams of the durability calls of quarantine and ensureStandbySignal, which a
// test cannot make fail on a regular file or an existing directory.
var (
	syncDirFn   = syncDir
	syncFileFn  = func(f *os.File) error { return f.Sync() }
	closeFileFn = func(f *os.File) error { return f.Close() }
)

// Holes lists the timelines of the node's own history that its list does not
// cover (timeline 1 never needs a token), from the history file of the current
// timeline.
func (c *LocalController) Holes(ctx context.Context) ([]Hole, error) {
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return nil, err
	}
	t, err := c.Timeline(ctx)
	if err != nil || t <= 1 {
		return nil, err
	}
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		return nil, err
	}
	h, err := readHistoryFile(dd, t)
	if err != nil {
		return nil, err
	}
	var out []Hole
	for i, e := range h {
		child := t
		if i+1 < len(h) {
			child = h[i+1].TLI
		}
		if !l.Covers(child) {
			out = append(out, Hole{TLI: child, Parent: e.TLI, Switch: e.Switch})
		}
	}
	return out, nil
}

// CurrentSwitch is the last entry of the history of the current timeline: the
// timeline, its parent and the switch point, as the seed records it.
func (c *LocalController) CurrentSwitch(ctx context.Context) (t, parent uint32, sw uint64, err error) {
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return 0, 0, 0, err
	}
	if t, err = c.Timeline(ctx); err != nil || t <= 1 {
		return t, 0, 0, err
	}
	h, err := readHistoryFile(dd, t)
	if err != nil {
		return 0, 0, 0, err
	}
	if len(h) == 0 {
		return 0, 0, 0, fmt.Errorf("history of timeline %d is empty", t)
	}
	last := h[len(h)-1]
	return t, last.TLI, last.Switch, nil
}

func readHistoryFile(dd string, t uint32) ([]historyEntry, error) {
	f, err := os.Open(filepath.Join(dd, "pg_wal", fmt.Sprintf("%08X.history", t)))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, historyMaxBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > historyMaxBytes {
		return nil, fmt.Errorf("history of timeline %d is larger than %d bytes", t, historyMaxBytes)
	}
	return parseHistory(data, t)
}

// AdoptToken binds (t, tok) in the local list, as the seed and the adoption from
// the store do; a different token on the same id is lineage.ErrFork.
func (c *LocalController) AdoptToken(ctx context.Context, t uint32, tok lin.Token) error {
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return err
	}
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		return err
	}
	nl, err := l.WithBound(t, tok)
	if err != nil {
		return err
	}
	return lin.Save(lin.Path(dd), nl)
}

// AdoptLineage merges the leader's list into the local one and saves it; a
// different token on a shared id is lineage.ErrFork and nothing is written.
func (c *LocalController) AdoptLineage(ctx context.Context, leader lin.List) (lin.List, error) {
	dd, err := c.dataDirectory(ctx)
	if err != nil {
		return nil, err
	}
	l, _, err := lin.Load(lin.Path(dd))
	if err != nil {
		return nil, err
	}
	merged, err := l.Adopt(leader)
	if err != nil {
		return nil, err
	}
	if len(merged) != len(l) {
		if err := lin.Save(lin.Path(dd), merged); err != nil {
			return nil, err
		}
	}
	return merged, nil
}
