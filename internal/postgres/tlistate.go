package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/openweft/weft-ha-postgresql/internal/metrics"
)

// The persisted timeline.
//
// SQL exposes no exact REPLAY timeline of a standby (see Timeline), and a
// standby that has no walreceiver (a full-cluster cold start, one agent restart
// during a failover) has nothing to read it from: without a persisted value
// every member would announce 0, keyedGate and isMostAdvanced would refuse them
// all, and nobody would be promoted. So the agent writes the timeline it
// announces to a file beside the data directory and reads it back only when
// the file can be shown to describe THIS data directory's lineage.
//
// The announced timeline is EXACT or it is 0 ("not fresh"). A value that is too
// HIGH lets the node win an election for WAL it does not hold; one that is too
// LOW is just as unsafe, because the election ranks by (timeline, LSN): a node
// really ahead on timeline T that announces T-1 loses to a peer on T that holds
// less, and the acknowledged commits between them are rewound away. So no path
// here ever derives a timeline from pg_control or pg_wal to rank with (they are
// lower bounds only: they refuse a file, they never replace it). Every refusal
// announces 0, which the reconciler treats as "not heard from": the election
// WAITS for the member, it does not exclude it. The file can be wrong after a
// restore, a pg_rewind or a re-clone, so it is bound to the cluster and checked
// against pg_control before it is trusted.

// tliStateVersion is the file format version; an unknown one is refused.
const tliStateVersion = 1

// tliStateMaxBytes bounds what is read back: the file holds four short fields.
const tliStateMaxBytes = 4096

// tliRecord is the persisted announcement.
//
// CheckpointLSN is the pg_control checkpoint location when the timeline was
// first recorded. A checkpoint location only grows along one lineage, so a
// current one BELOW it means the data directory went back in time (restored
// from an older backup, rewound): the file then describes a lineage this
// directory no longer holds and is refused.
type tliRecord struct {
	Version       int    `json:"version"`
	SystemID      string `json:"system_identifier"`
	CheckpointLSN uint64 `json:"checkpoint_lsn"`
	Timeline      uint32 `json:"timeline"`
}

// controlFacts is what pg_control and pg_wal say about this data directory.
type controlFacts struct {
	SystemID       string  // pg_control_system().system_identifier
	CheckpointLSN  uint64  // pg_control_checkpoint().checkpoint_lsn
	CheckpointTLI  uint32  // pg_control_checkpoint().timeline_id: a lower bound
	MinRecoveryTLI uint32  // pg_control_recovery().min_recovery_end_timeline: a lower bound
	WaldirMaxTLI   uint32  // highest timeline named by a file in pg_wal (segments, .history, .partial)
	Lineage        lineage // zero (admits nothing) unless readFacts could prove where WaldirMaxTLI's history left each parent
}

// lineage is what the history file of the highest timeline M in pg_wal says
// about the member's own timeline T below it. A standby catching up after a
// failover holds M.history yet may still be on T. It is on T exactly while the
// files of pg_wal hold no valid WAL past the switch point S that M.history
// records for T as a parent, on T or on any later timeline of its history; past
// S it holds WAL of a later timeline and T is too low. The rules are those of
// walscan.go (go-supervise#10 at 2864f6a).
type lineage struct {
	Switch map[uint32]uint64 // parent timeline -> its switch point, from M.history
	Max    uint32            // M: the highest timeline of pg_wal, whose history file this is
	Dir    string            // <PGDATA>/pg_wal, where the files are read
	Geom   walGeom           // wal_segment_size and wal_block_size
	// Log receives the alert when the files cannot be read to a verdict; nil is silent.
	Log *slog.Logger
	// scan is a test seam; nil means scanParentWAL.
	scan func(dir string, t uint32, desc []uint32, s uint64, g walGeom) (bool, error)
}

// descendants are the timelines U above t that follow t in M's history: exactly
// the ids listed in the history file after t, and M itself. Ids can skip
// (1->2->4: 3 is not a descendant). The history file lists a chain, so the parent
// of each id is the id before it (t for the first); From is the switch point of
// that parent, the start of U's scan (with S_T, whichever is higher).
func (l lineage) descendants(t uint32) []descendant {
	ids := make([]uint32, 0, len(l.Switch)+1)
	for u := range l.Switch {
		if u > t {
			ids = append(ids, u)
		}
	}
	if _, dup := l.Switch[l.Max]; l.Max > t && !dup {
		ids = append(ids, l.Max)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	out := make([]descendant, len(ids))
	parent := t
	for i, u := range ids {
		out[i] = descendant{TLI: u, From: l.Switch[parent]}
		parent = u
	}
	return out
}

// admits reports whether a member on tli may keep it: the files of pg_wal hold no
// valid WAL past tli's switch point S on tli or on a later timeline of the
// member's history (rules 0-2 of walscan.go). Admission rests on them ALONE: no
// SQL position takes part (see walEndPosition for ranking). An unknown parent or
// a zero lineage admit nothing; WAL that cannot be read to a verdict is not fresh
// and raises an ERROR alert on the controller's logger.
func (l lineage) admits(tli uint32) bool {
	s, ok := l.Switch[tli]
	if !ok {
		return false
	}
	var holds bool
	var err error
	if l.scan == nil { // rule 0': a segment of a timeline outside h's lineage refuses
		ids := make(map[uint32]bool, len(l.Switch)+1)
		for u := range l.Switch {
			ids[u] = true
		}
		ids[l.Max] = true
		file, err := scanOffLineage(l.Dir, tli, ids, l.Geom)
		if err != nil || file != "" {
			if l.Log != nil {
				l.Log.Error("pg_wal holds a WAL segment of a timeline outside the lineage of the highest history file (or it cannot be read): treating this member as not fresh (rule 0')", "timeline", tli, "dir", l.Dir, "file", file, "err", err)
			}
			return false
		}
	}
	if l.scan != nil {
		ids := []uint32(nil)
		for _, u := range l.descendants(tli) {
			ids = append(ids, u.TLI)
		}
		holds, err = l.scan(l.Dir, tli, ids, s, l.Geom)
	} else {
		holds, err = scanLineage(l.Dir, tli, l.descendants(tli), s, l.Geom)
	}
	if err != nil && l.Log != nil {
		l.Log.Error("WAL of the parent timeline cannot be read to a verdict: treating this member as not fresh (it cannot be proven to hold no WAL past the switch point)", "timeline", tli, "dir", l.Dir, "err", err)
	}
	return err == nil && !holds
}

// historyEntry is one parsed line of a timeline history file.
type historyEntry struct {
	TLI    uint32 // the parent timeline
	Switch uint64 // where the child left it
}

// parseLSN reads "H/L", each half hex, padded or not, each within 32 bits. A
// half with a non-hex character, an empty half or a value over 32 bits is refused.
func parseLSN(s string) (uint64, error) {
	h, l, _ := strings.Cut(s, "/") // a missing half is "", which ParseUint refuses
	hi, err := strconv.ParseUint(h, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid LSN %q: %w", s, err)
	}
	lo, err := strconv.ParseUint(l, 16, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid LSN %q: %w", s, err)
	}
	return hi<<32 | lo, nil
}

// historyMaxBytes bounds what is read of a history file: one short line per
// ancestor.
const historyMaxBytes = 1 << 20

// parseHistory reads a timeline history file the way readTimeLineHistory does
// (REL_17_STABLE src/backend/access/transam/timeline.c): leading whitespace is
// skipped, blank lines and lines starting with '#' are ignored, every other line
// is "%u\t%X/%X" (parent timeline, switch point; the rest is the free-text
// reason), parent timelines must strictly increase, and all of them must be
// below the child timeline whose file this is. Anything else is refused.
func parseHistory(data []byte, child uint32) ([]historyEntry, error) {
	var out []historyEntry
	var last uint32
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimLeft(line, " \t\r\v\f")
		if line == "" || line[0] == '#' {
			continue
		}
		// Two empty tokens are appended: a short line then fails the parses below.
		fields := append(strings.Fields(line), "", "")
		t64, terr := strconv.ParseUint(fields[0], 10, 32)
		sw, lerr := parseLSN(fields[1])
		if terr != nil || lerr != nil {
			return nil, fmt.Errorf("syntax error in history file: %q", line)
		}
		tli, hi, lo := uint32(t64), uint32(sw>>32), uint32(sw)
		if len(out) > 0 && tli <= last {
			return nil, fmt.Errorf("invalid data in history file: timeline IDs must be in increasing sequence (%q)", line)
		}
		last = tli
		out = append(out, historyEntry{TLI: tli, Switch: uint64(hi)<<32 | uint64(lo)})
	}
	if len(out) > 0 && child <= last {
		return nil, fmt.Errorf("invalid data in history file: timeline IDs must be less than child timeline's ID %d", child)
	}
	return out, nil
}

// readLineage reads <dd>/pg_wal/<M>.history and the WAL geometry.
func readLineage(ctx context.Context, pool rowQuerier, dd string, m uint32, log *slog.Logger) (*lineage, error) {
	f, err := os.Open(filepath.Join(dd, "pg_wal", fmt.Sprintf("%08X.history", m)))
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, historyMaxBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read history of timeline %d: %w", m, err)
	}
	if len(data) > historyMaxBytes {
		return nil, fmt.Errorf("history of timeline %d is larger than %d bytes", m, historyMaxBytes)
	}
	entries, err := parseHistory(data, m)
	if err != nil {
		return nil, err
	}
	g, err := readWalGeometry(ctx, pool, dd)
	if err != nil {
		if log != nil {
			log.Error("the WAL geometry or major version cannot be read offline (PG_VERSION, pg_control) or disagrees with the running server: treating this member as not fresh, no WAL file is scanned", "err", err)
		}
		return nil, err
	}
	l := &lineage{Switch: make(map[uint32]uint64, len(entries)), Max: m, Dir: filepath.Join(dd, "pg_wal"), Geom: g, Log: log}
	for _, e := range entries {
		l.Switch[e.TLI] = e.Switch
	}
	return l, nil
}

// controlQuery returns the five facts as one space-separated text row. The
// timeline of a WAL file is the first 8 hex digits of its name, for a segment
// (24 hex digits) and for a history file (8 hex digits, then ".history").
// pg_ls_waldir lists every regular file of pg_wal (genfile.c, pg_ls_waldir ->
// pg_ls_dir_files(XLOGDIR) with no name filter), so a .history file counts.
const controlQuery = `SELECT
	(SELECT system_identifier::text FROM pg_control_system()) || ' ' ||
	(SELECT pg_wal_lsn_diff(checkpoint_lsn, '0/0'::pg_lsn)::numeric(40,0)::text FROM pg_control_checkpoint()) || ' ' ||
	(SELECT timeline_id::text FROM pg_control_checkpoint()) || ' ' ||
	(SELECT min_recovery_end_timeline::text FROM pg_control_recovery()) || ' ' ||
	COALESCE((SELECT max(('x' || substr(name, 1, 8))::bit(32)::bigint) FROM pg_ls_waldir()
		WHERE name ~ '^[0-9A-F]{24}' OR name ~ '^[0-9A-F]{8}[.]history$'), 0)::text`

func readControl(ctx context.Context, pool rowQuerier) (controlFacts, error) {
	var row string
	if err := pool.QueryRow(ctx, controlQuery).Scan(&row); err != nil {
		return controlFacts{}, fmt.Errorf("read pg_control: %w", err)
	}
	return parseControl(row)
}

func parseControl(row string) (controlFacts, error) {
	f := strings.Fields(row)
	if len(f) != 5 {
		return controlFacts{}, fmt.Errorf("pg_control facts: unexpected answer %q", row)
	}
	var out controlFacts
	var err error
	out.SystemID = f[0]
	if _, err = strconv.ParseUint(out.SystemID, 10, 64); err != nil {
		return controlFacts{}, fmt.Errorf("pg_control facts: system identifier: %w", err)
	}
	if out.CheckpointLSN, err = strconv.ParseUint(f[1], 10, 64); err != nil {
		return controlFacts{}, fmt.Errorf("pg_control facts: checkpoint lsn: %w", err)
	}
	for i, dst := range []*uint32{&out.CheckpointTLI, &out.MinRecoveryTLI, &out.WaldirMaxTLI} {
		v, err := strconv.ParseUint(f[2+i], 10, 32)
		if err != nil {
			return controlFacts{}, fmt.Errorf("pg_control facts: timeline %d: %w", i, err)
		}
		*dst = uint32(v)
	}
	return out, nil
}

// lowerBound refuses a timeline the node's own files prove too low: below the
// checkpoint's or the minimum recovery end timeline (pg_control lower bounds,
// not exact values), or below a timeline some file in pg_wal already names (the
// node received or replayed WAL of that timeline after the value was recorded).
func (f controlFacts) lowerBound(tli uint32) error {
	switch {
	case tli == 0:
		return errors.New("timeline 0")
	case tli < f.CheckpointTLI:
		return fmt.Errorf("timeline %d is below the checkpoint timeline %d", tli, f.CheckpointTLI)
	case tli < f.MinRecoveryTLI:
		return fmt.Errorf("timeline %d is below min_recovery_end_timeline %d", tli, f.MinRecoveryTLI)
	case tli < f.WaldirMaxTLI && !f.Lineage.admits(tli):
		return fmt.Errorf("timeline %d is below a timeline named in pg_wal (%d)", tli, f.WaldirMaxTLI)
	}
	return nil
}

// validate checks a persisted record against the facts: same format, same
// cluster, a checkpoint that has not gone back, and the lower bounds.
func (r tliRecord) validate(f controlFacts) error {
	switch {
	case r.Version != tliStateVersion:
		return fmt.Errorf("unknown file version %d", r.Version)
	case r.SystemID != f.SystemID:
		return fmt.Errorf("system identifier %s is not this cluster's %s", r.SystemID, f.SystemID)
	case f.CheckpointLSN < r.CheckpointLSN:
		return fmt.Errorf("checkpoint %d is behind the recorded %d: the data directory went back in time", f.CheckpointLSN, r.CheckpointLSN)
	}
	return f.lowerBound(r.Timeline)
}

// writeTLIFile replaces path atomically and durably: a temporary file in the
// same directory is written and fsynced, renamed over path, and the directory is
// fsynced, so after a power loss the file is the old content or the new, never
// a prefix.
func writeTLIFile(path string, r tliRecord) error {
	dir := filepath.Dir(path)
	var (
		data []byte
		tmp  *os.File
	)
	// One loop, one guard: the first failing step ends the write, and the
	// temporary file is removed whenever it was created.
	steps := []func() (err error){
		func() (err error) { data, err = json.Marshal(r); return },
		func() (err error) { tmp, err = os.CreateTemp(dir, filepath.Base(path)+".tmp*"); return },
		func() error { _, err := tmp.Write(data); return err },
		func() error { return tmp.Sync() },
		func() error { return tmp.Close() },
		func() error { return os.Rename(tmp.Name(), path) },
		func() error { return syncDir(dir) },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			if tmp != nil { // after the rename the name no longer exists: the removal is a no-op
				_ = tmp.Close()
				_ = os.Remove(tmp.Name())
			}
			return err
		}
	}
	return nil
}

// syncDir makes the directory entries durable. The error of a missing
// directory is the Open error itself (errors.Is os.ErrNotExist).
func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err == nil {
		err = d.Sync()
		_ = d.Close()
	}
	return err
}

// readTLIFile reads at most tliStateMaxBytes; a missing file is os.ErrNotExist.
func readTLIFile(path string) (tliRecord, error) {
	f, err := os.Open(path)
	if err != nil {
		return tliRecord{}, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, tliStateMaxBytes+1))
	if err != nil {
		return tliRecord{}, fmt.Errorf("read %s: %w", path, err)
	}
	if len(data) > tliStateMaxBytes {
		return tliRecord{}, errors.New("file too large")
	}
	var r tliRecord
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&r); err != nil {
		return tliRecord{}, err
	}
	return r, nil
}

// removeTLIFile deletes the file and makes the deletion durable.
func removeTLIFile(path string) error {
	if err := os.Remove(path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	return syncDir(filepath.Dir(path))
}

// WithTimelineFile sets where the timeline is persisted. The default is
// <data_directory>.weft-timeline.json, next to the data directory (read from
// SHOW data_directory, which needs superuser or pg_read_all_settings). An empty
// path keeps the default.
func WithTimelineFile(path string) Option {
	return func(c *LocalController) { c.tliPath = path }
}

// timelinePath resolves the file, once.
func (c *LocalController) timelinePath(ctx context.Context, pool rowQuerier) (string, error) {
	c.mu.Lock()
	p := c.tliPath
	c.mu.Unlock()
	if p != "" {
		return p, nil
	}
	dd, err := dataDir(ctx, pool)
	if err != nil {
		return "", err
	}
	p = dd + ".weft-timeline.json"
	c.mu.Lock()
	c.tliPath = p
	c.mu.Unlock()
	return p, nil
}

// dataDir reads the server's data_directory (superuser or pg_read_all_settings).
func dataDir(ctx context.Context, pool rowQuerier) (string, error) {
	var dd string
	if err := pool.QueryRow(ctx, `SELECT current_setting('data_directory')`).Scan(&dd); err != nil {
		return "", fmt.Errorf("read data_directory: %w", err)
	}
	dd = filepath.Clean(dd)
	if !filepath.IsAbs(dd) || dd == string(filepath.Separator) {
		return "", fmt.Errorf("data_directory %q is not usable", dd)
	}
	return dd, nil
}

// readFacts is readControl plus, when pg_wal names a timeline above the
// checkpoint's, the lineage proof that lets a member that has not crossed the
// switch point keep its own timeline (see lineage). A lineage that cannot be
// read is not an error: without it the member stays refused, as before.
func (c *LocalController) readFacts(ctx context.Context, pool rowQuerier) (controlFacts, error) {
	f, err := readControl(ctx, pool)
	if err != nil || f.WaldirMaxTLI <= f.CheckpointTLI {
		return f, err
	}
	dd, derr := dataDir(ctx, pool)
	if derr == nil {
		var l *lineage
		if l, derr = readLineage(ctx, pool, dd, f.WaldirMaxTLI, c.log); derr == nil {
			f.Lineage = *l
		}
	}
	if derr != nil {
		c.log.Debug("no lineage proof for the higher timeline in pg_wal: the recorded timeline stays refused", "pg_wal_timeline", f.WaldirMaxTLI, "err", derr)
	}
	return f, nil
}

// persistTimeline records tli, which the node is announcing now from a receiver
// or as a primary. It writes only when the value changed since the last write of
// this process, and never fails the announcement: without the file only the
// cold-start liveness is lost, and that is logged.
func (c *LocalController) persistTimeline(ctx context.Context, pool rowQuerier, tli uint32) {
	if tli == 0 {
		return
	}
	c.mu.Lock()
	written := c.persistedTLI == tli
	c.mu.Unlock()
	path, err := c.timelinePath(ctx, pool)
	var f controlFacts
	if err == nil {
		f, err = c.readFacts(ctx, pool)
	}
	if err == nil {
		// The identity the in-memory timeline is vouched for under: a later
		// restore under a running agent changes it (see recordedTimeline).
		seen := f
		c.mu.Lock()
		c.seenFacts = &seen
		c.mu.Unlock()
	}
	if err == nil && written {
		// Written by this process, but the file may since have been lost, torn
		// by a crash between write and fsync, or refused: re-establish it on
		// the next period instead of waiting for the next timeline switch.
		rec, rerr := readTLIFile(path)
		if rerr == nil && rec.Timeline == tli && rec.validate(f) == nil {
			return
		}
		if rerr == nil {
			rerr = rec.validate(f)
		}
		if rerr != nil {
			c.noteRefusal("rewritten", fmt.Errorf("record for timeline %d lost or refused while streaming: %w", tli, rerr))
		} else {
			c.noteRefusal("rewritten", fmt.Errorf("record names timeline %d, the receiver is on %d", rec.Timeline, tli))
		}
	}
	if err == nil {
		err = writeTLIFile(path, tliRecord{Version: tliStateVersion, SystemID: f.SystemID, CheckpointLSN: f.CheckpointLSN, Timeline: tli})
	}
	if err != nil {
		c.log.Warn("cannot persist the announced timeline: a cold start of this node will announce timeline 0 until it receives WAL", "timeline", tli, "err", err)
		return
	}
	c.mu.Lock()
	c.persistedTLI = tli
	c.mu.Unlock()
}

// recoverTimeline answers for a standby without a receiver whose WAL gate is
// open: the timeline this process last saw, else the persisted one, either only
// if the node's own files do not contradict it. 0 means unknown.
func (c *LocalController) recoverTimeline(ctx context.Context, pool rowQuerier) (uint32, error) {
	facts, err := c.readFacts(ctx, pool)
	if err != nil {
		return 0, err
	}
	c.mu.Lock()
	cached := c.lastTLI
	c.mu.Unlock()
	tli, reason, refusal := c.recordedTimeline(ctx, pool, facts, cached)
	if refusal == nil {
		// The view only refuses, and only an accepted value is put to it.
		if err := c.crossCheckReplayed(ctx, pool, tli); err != nil {
			reason := "replayed-sibling"
			if errors.Is(err, errCrossCheckUnread) {
				reason = "replayed-unreadable"
			}
			c.noteRefusal(reason, err)
			return 0, nil
		}
		return tli, nil
	}
	// No second source announces a value: R never stands in for a lost record.
	c.noteRefusal(reason, refusal)
	return 0, nil
}

// recordedTimeline is the in-memory value, else the persisted one, accepted only
// when the node's own files do not contradict it. A non-nil error is a refusal,
// with its reason label.
func (c *LocalController) recordedTimeline(ctx context.Context, pool rowQuerier, facts controlFacts, cached uint32) (uint32, string, error) {
	if cached != 0 {
		// The in-memory value was seen under an identity; a restore done while
		// the agent keeps running (another cluster, or an older checkpoint) makes
		// it a statement about a data directory that is gone. Drop it, as the
		// persisted record is dropped for the same two reasons (validate).
		c.mu.Lock()
		seen := c.seenFacts
		c.mu.Unlock()
		if seen != nil && (seen.SystemID != facts.SystemID || facts.CheckpointLSN < seen.CheckpointLSN) {
			c.mu.Lock()
			c.lastTLI, c.seenFacts = 0, nil
			c.mu.Unlock()
			return 0, "cached-identity", fmt.Errorf("the cached timeline %d was seen on system identifier %s at checkpoint %d, this data directory is %s at %d: it was restored under a running agent", cached, seen.SystemID, seen.CheckpointLSN, facts.SystemID, facts.CheckpointLSN)
		}
		if err := facts.lowerBound(cached); err != nil {
			return 0, "cached", err
		}
		return cached, "", nil
	}
	path, err := c.timelinePath(ctx, pool)
	if err != nil {
		return 0, "no-path", err
	}
	rec, err := readTLIFile(path)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return 0, "unreadable", err
		}
		return 0, "absent", err
	}
	if err := rec.validate(facts); err != nil {
		return 0, "mismatch", err
	}
	return rec.Timeline, "", nil
}

// replayedTimeline reads pg_stat_recovery.last_replayed_tli, the timeline of the
// last record the startup process replayed, where the server has the view
// (to_regclass answers NULL where it does not: the view exists on 19, not on 16
// or 17). It is used only to refuse (crossCheckReplayed). ok is false, with a nil
// error, only when the view is absent or has no row or a NULL (or zero) value:
// the only "no cross-check" answers. A query or parse failure is an error, never
// an empty answer (spec W1d: a failed read is not an empty result).
func (c *LocalController) replayedTimeline(ctx context.Context, pool rowQuerier) (uint32, bool, error) {
	var ans string
	if err := pool.QueryRow(ctx, `SELECT COALESCE(to_regclass('pg_catalog.pg_stat_recovery')::text, '')`).Scan(&ans); err != nil {
		return 0, false, fmt.Errorf("probe pg_stat_recovery: %w", err)
	}
	if ans == "" {
		return 0, false, nil
	}
	var row string
	if err := pool.QueryRow(ctx, `SELECT COALESCE((SELECT last_replayed_tli::text FROM pg_catalog.pg_stat_recovery LIMIT 1), '')`).Scan(&row); err != nil {
		return 0, false, fmt.Errorf("read pg_stat_recovery.last_replayed_tli: %w", err)
	}
	if row == "" {
		return 0, false, nil
	}
	v, err := strconv.ParseUint(row, 10, 32)
	if err != nil {
		return 0, false, fmt.Errorf("pg_stat_recovery.last_replayed_tli %q: %w", row, err)
	}
	if v == 0 {
		return 0, false, nil
	}
	return uint32(v), true, nil
}

// listHistories lists the timelines that have a .history file in pg_wal. It is
// a variable so a test can script the two listings of the race below.
var listHistories = func(ctx context.Context, pool rowQuerier) ([]uint32, error) {
	var row string
	err := pool.QueryRow(ctx, `SELECT COALESCE(string_agg(substr(name, 1, 8), ' '), '') FROM pg_ls_waldir() WHERE name ~ '^[0-9A-F]{8}[.]history$'`).Scan(&row)
	if err != nil {
		return nil, fmt.Errorf("list pg_wal histories: %w", err)
	}
	var out []uint32
	for _, f := range strings.Fields(row) {
		v, perr := strconv.ParseUint(f, 16, 32)
		if perr != nil {
			return nil, fmt.Errorf("history file name %q: %w", f, perr)
		}
		out = append(out, uint32(v))
	}
	return out, nil
}

// highestAbove is h*: the highest history timeline above t, else t.
func highestAbove(hs []uint32, t uint32) uint32 {
	h := t
	for _, v := range hs {
		if v > h {
			h = v
		}
	}
	return h
}

// errCrossCheckUnread marks a cross-check that could not read what it needs
// once R was known: a refusal, not a skip.
var errCrossCheckUnread = errors.New("replayed-timeline cross-check unreadable")

// crossCheckReplayed is the refuse-only use of pg_stat_recovery.last_replayed_tli
// (R). T is the accepted recorded timeline; h* is the highest history above T in
// pg_wal, else T; the lineage is the parents named in h*'s history plus h*. R is
// read BEFORE pg_wal is listed; if it is then outside the lineage and above h*,
// the listing is redone once, since the startup process may have switched after
// the first listing. Only an R still outside refuses. R is never announced and
// never persisted. Only an absent view, no row or a NULL R means no cross-check.
// Once R is read, any failure to list pg_wal, to read or to parse a history is an
// error: the member is not fresh (spec W1d, a failed read is never taken for an
// empty result), and the caller counts and logs the refusal. It runs only where
// the record is the answer, the no-receiver recovery path: a streaming receiver
// announces its own received_tli, which is exact, so the view has nothing to add.
func (c *LocalController) crossCheckReplayed(ctx context.Context, pool rowQuerier, t uint32) error {
	r, ok, err := c.replayedTimeline(ctx, pool)
	if err != nil {
		return fmt.Errorf("%w: last_replayed_tli, timeline %d: %w", errCrossCheckUnread, t, err)
	}
	if !ok {
		return nil
	}
	unread := func(what string, h uint32, err error) error {
		return fmt.Errorf("%w (last_replayed_tli %d, timeline %d, recorded %d): %s: %w", errCrossCheckUnread, r, h, t, what, err)
	}
	hs, err := listHistories(ctx, pool)
	if err != nil {
		return unread("pg_wal cannot be listed", t, err)
	}
	h := highestAbove(hs, t)
	in, err := c.inLineage(ctx, pool, h, r)
	if err != nil {
		return unread("history unreadable", h, err)
	}
	if in {
		return nil
	}
	if r > h {
		hs, err = listHistories(ctx, pool)
		if err != nil {
			return unread("pg_wal cannot be listed the second time", h, err)
		}
		h = highestAbove(hs, t)
		in, err = c.inLineage(ctx, pool, h, r)
		if err != nil {
			return unread("history unreadable the second time", h, err)
		}
		if in {
			return nil
		}
	}
	return fmt.Errorf("pg_stat_recovery.last_replayed_tli is %d, outside the lineage of timeline %d (recorded %d): the member replayed a sibling timeline", r, h, t)
}

// inLineage reports whether r is h or a parent named in h's history file.
func (c *LocalController) inLineage(ctx context.Context, pool rowQuerier, h, r uint32) (bool, error) {
	if r == h {
		return true, nil
	}
	if h == 1 {
		return false, nil
	}
	dd, err := dataDir(ctx, pool)
	if err != nil {
		return false, err
	}
	f, err := os.Open(filepath.Join(dd, "pg_wal", fmt.Sprintf("%08X.history", h)))
	if err != nil {
		return false, err
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, historyMaxBytes+1))
	if err != nil {
		return false, fmt.Errorf("read history of timeline %d: %w", h, err)
	}
	if len(data) > historyMaxBytes {
		return false, fmt.Errorf("history of timeline %d is larger than %d bytes", h, historyMaxBytes)
	}
	entries, err := parseHistory(data, h)
	if err != nil {
		return false, err
	}
	for _, e := range entries {
		if e.TLI == r {
			return true, nil
		}
	}
	return false, nil
}

// noteRefusal counts a refusal of the recorded timeline and logs it, with its
// reason, when the reason changes. The member then announces 0 (not fresh): the
// election waits for it.
func (c *LocalController) noteRefusal(reason string, err error) {
	metrics.TimelineRefusals.WithLabelValues(reason).Inc()
	// Every refusal is logged: a member that is not fresh blocks the decision,
	// and an operator must see each period it stays so.
	c.log.Warn("recorded timeline refused: not fresh unless its receiver is streaming, so no election proceeds without this member until it streams or an operator runs timeline-override", "reason", reason, "err", err)
}

// OverrideTimeline is the documented operator override for a member whose
// recorded timeline is lost or refused and that has no receiver: it records tli,
// which the operator asserts is the exact replay timeline of this member, bound
// to the cluster and the current checkpoint like any other record. It is logged
// at WARN naming the member. Values below pg_control's lower bounds are refused.
func OverrideTimeline(ctx context.Context, uri, member string, tli uint32, log *slog.Logger) error {
	if member == "" {
		return errors.New("timeline override: --member is required")
	}
	c := NewLocalController(uri, log)
	defer c.Close()
	pool, err := c.connect(ctx)
	if err != nil {
		return err
	}
	facts, err := c.readFacts(ctx, pool)
	if err != nil {
		return err
	}
	if err := facts.lowerBound(tli); err != nil {
		return fmt.Errorf("timeline override refused: %w", err)
	}
	path, err := c.timelinePath(ctx, pool)
	if err != nil {
		return err
	}
	if err := writeTLIFile(path, tliRecord{Version: tliStateVersion, SystemID: facts.SystemID, CheckpointLSN: facts.CheckpointLSN, Timeline: tli}); err != nil {
		return fmt.Errorf("timeline override: %w", err)
	}
	log.Warn("OPERATOR OVERRIDE: persisted timeline set by hand", "member", member, "timeline", tli, "system_identifier", facts.SystemID, "file", path)
	return nil
}

// forgetTimeline clears what is remembered about the timeline, in memory and on
// disk: after Demote the node is going to follow another lineage, and after a
// rewind or a re-clone the file describes one it no longer holds.
func (c *LocalController) forgetTimeline(ctx context.Context, pool rowQuerier) {
	c.mu.Lock()
	c.lastTLI = 0
	c.persistedTLI = 0
	c.mu.Unlock()
	path, err := c.timelinePath(ctx, pool)
	if err == nil {
		err = removeTLIFile(path)
	}
	if err != nil {
		c.log.Warn("cannot clear the persisted timeline", "err", err)
	}
}
