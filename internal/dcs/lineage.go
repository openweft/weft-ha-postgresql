package dcs

// Lineage records of W1e (SUPERVISOR.md:2819-2843 @ 0690cd189709dc39830b268e71a2a889bf9bbcc3).
//
// The records carry NO lease and are never deleted or compacted (round 12,
// A-P1): the leader key is on a lease, a record written beside it would vanish
// with its leader, and a missing record must stay detectable. The store keeps a
// dense epoch counter. Each leadership transaction increments it by
// compare-and-swap and writes, in the same transaction, the record of that
// epoch: a pending promotion, or a "continued on (T, τ)" range. A gap in the
// epochs is a missing record.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Record kinds.
const (
	KindPending   = "pending"   // phase 1: (τ, parent T, P), written with the leadership
	KindBound     = "bound"     // phase 2: (τ, t, parent T, switch point P′); also the seed
	KindCancelled = "cancelled" // the promotion did not complete
	KindContinued = "continued" // no promotion: the leader continued on (T, τ), epochs [From, To]
)

// MaxRecordBytes bounds one decoded record.
const MaxRecordBytes = 4096

// DefaultRecordAlert is the record count above which the operator alerts: it
// shows a promotion loop long before the store's quota matters.
const DefaultRecordAlert = 10000

// MaxLeadershipRecords is the floor of the bound on the records the leadership
// transaction and ReadLineage read: four times the default alert. The bound in
// force is the larger of this floor and four times the configured alert
// (SetRecordAlert), so it is always above the alert. A store above it is refused
// with ErrLineageTooLarge instead of read whole. Records are never compacted: a
// store past the bound loses leadership until the agents restart with a higher
// --lineage-record-alert (see the README); the records are never deleted.
const MaxLeadershipRecords = 4 * DefaultRecordAlert

// MaxRecordAlert is the largest alert the agent accepts, and MaxRecordBound the
// largest bound: every bound+k used as an etcd limit stays far below the int64
// range, where a wrapped limit (<= 0) would mean "unlimited".
const (
	MaxRecordAlert = 1 << 22
	MaxRecordBound = 4 * MaxRecordAlert
)

// recCompareWindow is how many of the newest records the leadership commit
// compares one by one (ModRevision), so a deletion among them fails the commit.
// etcd bounds a transaction's compares by --max-txn-ops (default 128), far below
// MaxRecordBound: every record cannot be compared. etcd refuses a transaction whose
// compares, success ops or failure ops exceed it (the largest of the three, not
// their sum). The window leaves room for the three other compares under the
// default; an operator who lowers --max-txn-ops under MinTxnOps must raise it back.
const recCompareWindow = 64

// MinTxnOps is the smallest etcd --max-txn-ops under which the leadership
// transaction commits over a store of at least recCompareWindow records: the
// window, plus the election key, the counter and the range compare (neither
// BeginPromotion nor Continue adds a compare of its own). Measured against an
// embedded etcd: 66 refuses ("too many operations in txn request"), 67 commits.
const MinTxnOps uint = recCompareWindow + 3

// ValidateRecordAlert refuses an alert the bound cannot follow: negative, or
// above MaxRecordAlert. 0 keeps the default.
func ValidateRecordAlert(n int) error {
	if n < 0 || n > MaxRecordAlert {
		return fmt.Errorf("lineage-record-alert %d is out of range: 0 (the default) or 1..%d", n, MaxRecordAlert)
	}
	return nil
}

// boundFor is the record bound for an alert: max(floor, 4*alert), capped at
// MaxRecordBound. alert <= 0 means the default.
func boundFor(alert, floor int) int {
	if alert <= 0 {
		alert = DefaultRecordAlert
	}
	if alert > MaxRecordAlert {
		return MaxRecordBound
	}
	return min(max(floor, 4*alert), MaxRecordBound)
}

// Record is one lineage record. A pending, bound or cancelled record covers one
// epoch (From == To == Token.Epoch); a continued record covers a range.
type Record struct {
	Kind   string `json:"kind"`
	From   uint64 `json:"from"`
	To     uint64 `json:"to"`
	Token  string `json:"token,omitempty"`  // τ; empty only on a continued record before the seed
	TLI    uint32 `json:"tli,omitempty"`    // bound: t; continued: T
	Parent uint32 `json:"parent,omitempty"` // pending, bound, cancelled: T₀
	P      uint64 `json:"p,omitempty"`      // pending: the announced end of WAL
	Switch uint64 `json:"switch,omitempty"` // bound: P′, the switch point of t.history
	Member string `json:"member,omitempty"` // continued: the member that wrote it
}

// Errors of the lineage store.
var (
	// ErrLineageConflict is a lost compare-and-swap: re-read and retry.
	ErrLineageConflict = errors.New("dcs: lineage state changed concurrently")
	// ErrNotWon means another node holds the election: nothing was written that
	// stays pending (the pending record is cancelled).
	ErrNotWon = errors.New("dcs: another node holds the election")
	// ErrAdoptionBlocked is returned by Adopt: the store cannot prove which
	// promotion made a timeline, so a human decides.
	ErrAdoptionBlocked = errors.New("lineage unproven: adoption from the store is blocked")
	// ErrSuperseded means the store records a later timeline than the one a
	// member asked to continue on: that member's timeline was left.
	ErrSuperseded = errors.New("dcs: the lineage store records a later timeline")
	// ErrLineageTooLarge means the store holds more records than a leadership
	// transaction reads: nothing is written and no leadership is taken.
	ErrLineageTooLarge = errors.New("dcs: the lineage store is larger than a leadership transaction reads")
	// ErrBadRecord is a record that does not decode or break an invariant.
	ErrBadRecord = errors.New("dcs: bad lineage record")
)

// DecodeRecord is strict: unknown fields, trailing data, an unknown kind, an
// unparsable token or a range that does not fit its kind are ErrBadRecord.
func DecodeRecord(data []byte) (Record, error) {
	if len(data) > MaxRecordBytes {
		return Record{}, fmt.Errorf("%w: %d bytes", ErrBadRecord, len(data))
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	var r Record
	if err := dec.Decode(&r); err != nil {
		return Record{}, fmt.Errorf("%w: %v", ErrBadRecord, err)
	}
	// Anything after the value, a stray closer included, is refused: the next
	// Decode must report the end of the input and nothing else.
	var extra json.RawMessage
	if err := dec.Decode(&extra); err != io.EOF {
		return Record{}, fmt.Errorf("%w: trailing data", ErrBadRecord)
	}
	if err := r.validate(); err != nil {
		return Record{}, err
	}
	return r, nil
}

func (r Record) validate() error {
	bad := func(f string, a ...any) error { return fmt.Errorf("%w: %s", ErrBadRecord, fmt.Sprintf(f, a...)) }
	if r.From == 0 || r.To < r.From {
		return bad("epochs [%d,%d]", r.From, r.To)
	}
	var tok lineage.Token
	if r.Token != "" {
		var err error
		if tok, err = lineage.ParseToken(r.Token); err != nil {
			return bad("%v", err)
		}
	}
	if r.Member != "" && r.Kind != KindContinued {
		return bad("%s record names a member", r.Kind)
	}
	switch r.Kind {
	case KindPending, KindBound, KindCancelled:
		if r.From != r.To || r.Token == "" || tok.Epoch != r.From {
			return bad("%s record not on its token's epoch", r.Kind)
		}
		if r.Parent == 0 {
			return bad("%s record without a parent", r.Kind)
		}
		if r.Kind == KindBound && (r.TLI <= r.Parent || r.Switch == 0) {
			return bad("bound record: timeline %d, parent %d, switch %d", r.TLI, r.Parent, r.Switch)
		}
		// A pending record has no timeline yet and a cancellation writes none: one
		// that names a timeline would read as a later timeline to Superseded.
		if r.Kind != KindBound && r.TLI != 0 {
			return bad("%s record names timeline %d", r.Kind, r.TLI)
		}
	case KindContinued:
		if r.TLI == 0 || r.Parent != 0 || r.P != 0 || r.Switch != 0 {
			return bad("continued record fields")
		}
		if r.Token != "" && tok.Epoch > r.To {
			return bad("continued record names a token of a later epoch")
		}
	default:
		return bad("kind %q", r.Kind)
	}
	return nil
}

// Snapshot is the lineage state of the store as read.
type Snapshot struct {
	Counter     uint64
	Records     []Record
	AdoptionOff bool
}

// Gap reports a hole, an overlap, or a record beyond the counter: the epochs
// 1..Counter must lie each in exactly one record's range.
func (s Snapshot) Gap() error {
	rs := append([]Record(nil), s.Records...)
	sort.Slice(rs, func(i, j int) bool { return rs[i].From < rs[j].From })
	next := uint64(1)
	for _, r := range rs {
		if r.From != next {
			return fmt.Errorf("epoch %d is missing or overlapped (record starts at %d)", next, r.From)
		}
		next = r.To + 1
	}
	if next != s.Counter+1 {
		return fmt.Errorf("records end at epoch %d, the counter is %d", next-1, s.Counter)
	}
	return nil
}

// Adopt is the adoption from the store for a standby that crashed before
// adopting: exactly one record, bound or pending, names parent t0 at l (bound:
// its switch point equals l; pending: l <= its P, as in outcome (a)). None, or
// more than one, blocks. maxListEpoch is the highest epoch any member's list or
// record names: above the counter, the store was rolled back. Every block is an
// ErrAdoptionBlocked with its reason.
func (s Snapshot) Adopt(t0 uint32, l uint64, maxListEpoch uint64) (lineage.Token, error) {
	return s.adopt(0, t0, l, maxListEpoch)
}

// AdoptTimeline is Adopt for the hole of timeline tli: a bound record must also
// name that timeline id, so a record of another child of the same parent at the
// same switch point is not adopted for it.
func (s Snapshot) AdoptTimeline(tli, t0 uint32, l uint64, maxListEpoch uint64) (lineage.Token, error) {
	if tli == 0 {
		return lineage.Token{}, fmt.Errorf("%w: timeline id 0", ErrAdoptionBlocked)
	}
	return s.adopt(tli, t0, l, maxListEpoch)
}

// BoundBy is the token of the bound record of timeline tli that member wrote
// itself (a seed whose local write failed leaves one): the member takes it back
// instead of seeding a second time, which would give the timeline two bound
// records and block every later adoption of it. More than one such record is not
// a token to take.
func (s Snapshot) BoundBy(member string, tli uint32) (lineage.Token, bool) {
	var found lineage.Token
	n := 0
	for _, r := range s.Records {
		if r.Kind != KindBound || r.TLI != tli {
			continue
		}
		tok, err := lineage.ParseToken(r.Token)
		if err != nil || tok.Member != member {
			continue
		}
		found = tok
		n++
	}
	return found, n == 1
}

// ContinuedBy reports whether the last record of the store is an untokened
// continuation of timeline tli that member wrote itself (a seed that committed
// Continue and failed before Seed leaves one): the member takes it back, as
// BoundBy does for a bound record. A record written by another member, or by an
// earlier release that did not name its writer, is not taken back.
func (s Snapshot) ContinuedBy(member string, tli uint32) bool {
	var last *Record
	for i := range s.Records {
		if last == nil || s.Records[i].From > last.From {
			last = &s.Records[i]
		}
	}
	return last != nil && last.Kind == KindContinued && last.Token == "" && last.TLI == tli && member != "" && last.Member == member
}

// Superseded reports the first record that says timeline t has been left: a
// bound or pending record whose parent is t or later, or any record of a later
// timeline. A primary on t must not lead on such a store.
func (s Snapshot) Superseded(t uint32) (Record, bool) {
	for _, r := range s.Records {
		switch r.Kind {
		case KindBound, KindPending:
			if r.Parent >= t || r.TLI > t {
				return r, true
			}
		case KindContinued:
			if r.TLI > t {
				return r, true
			}
		}
	}
	return Record{}, false
}

// Last is the record with the highest epoch that is not a cancellation.
func (s Snapshot) Last() (Record, bool) {
	var last Record
	found := false
	for _, r := range s.Records {
		if r.Kind == KindCancelled {
			continue
		}
		if !found || r.From > last.From {
			last, found = r, true
		}
	}
	return last, found
}

// Proves reports whether the store vouches for tok as the token of timeline tli:
// a bound record of that timeline carries exactly tok. A continued record is NOT
// a proof: a losing candidate commits an epoch before it learns it lost, so its
// own continued record would vouch for itself. forks is true when a bound record
// of tli names ANOTHER token: the local lineage then contradicts the store.
func (s Snapshot) Proves(tli uint32, tok lineage.Token) (proven, forks bool) {
	want := tok.String()
	for _, r := range s.Records {
		if r.TLI != tli || r.Kind != KindBound || r.Token == "" {
			continue
		}
		if r.Token == want {
			proven = true
		} else {
			forks = true
		}
	}
	return proven, forks
}

func (s Snapshot) adopt(tli, t0 uint32, l uint64, maxListEpoch uint64) (lineage.Token, error) {
	block := func(f string, a ...any) (lineage.Token, error) {
		return lineage.Token{}, fmt.Errorf("%w: %s", ErrAdoptionBlocked, fmt.Sprintf(f, a...))
	}
	if s.AdoptionOff {
		return block("the adoption-off marker is set")
	}
	if err := s.Gap(); err != nil {
		return block("%v", err)
	}
	if maxListEpoch > s.Counter {
		return block("a member names epoch %d above the store's counter %d: the store was rolled back", maxListEpoch, s.Counter)
	}
	var match []Record
	for _, r := range s.Records {
		switch {
		case r.Kind == KindBound && r.Parent == t0 && r.Switch == l && (tli == 0 || r.TLI == tli):
			match = append(match, r)
		case r.Kind == KindPending && r.Parent == t0 && l <= r.P:
			match = append(match, r)
		}
	}
	if len(match) == 1 {
		tok, err := lineage.ParseToken(match[0].Token)
		if err != nil {
			return block("%v", err)
		}
		return tok, nil
	}
	return block("%d records name parent %d at %X/%X, exactly one is needed", len(match), t0, uint32(l>>32), uint32(l))
}

func (d *EtcdDCS) lineagePrefix() string {
	return path.Join("/weft-ha-postgresql", d.cluster, "lineage")
}
func (d *EtcdDCS) counterKey() string { return d.lineagePrefix() + "/counter" }
func (d *EtcdDCS) offKey() string     { return d.lineagePrefix() + "/adoption-off" }
func (d *EtcdDCS) recPrefix() string  { return d.lineagePrefix() + "/rec/" }
func (d *EtcdDCS) recKey(from uint64) string {
	return d.recPrefix() + fmt.Sprintf("%020d", from)
}

// Response accessors that cannot panic. A failed call leaves a nil response; the
// error is what the caller must act on, and these keep a caller that forgot to
// look at it from dereferencing nil: it sees an empty answer, never a crash, so
// a test that forces the failure fails by assertion on the error it expects.

// kvsOf is the keys of a Get response (none for a nil response).
func kvsOf(r *clientv3.GetResponse) []*mvccpb.KeyValue { return (*pb.RangeResponse)(r).GetKvs() }

// txnOK reports whether a transaction response is a committed one.
func txnOK(r *clientv3.TxnResponse) bool { return (*pb.TxnResponse)(r).GetSucceeded() }

// txnKvs is the keys answered by the i-th operation of a transaction.
func txnKvs(r *clientv3.TxnResponse, i int) []*mvccpb.KeyValue {
	for j, op := range (*pb.TxnResponse)(r).GetResponses() {
		if j == i {
			return op.GetResponseRange().GetKvs()
		}
	}
	return nil
}

// txnRevision is the store revision a transaction response carries.
func txnRevision(r *clientv3.TxnResponse) int64 {
	return (*pb.TxnResponse)(r).GetHeader().GetRevision()
}

// electionRevision is the creation revision the election key carries: the one it
// already had when the node held it before the transaction, the transaction's own
// revision when the key was just created.
func electionRevision(r *clientv3.TxnResponse, existing int64) int64 {
	if existing != 0 {
		return existing
	}
	return txnRevision(r)
}

// leaseOf is the lease of a session (0 for none).
func leaseOf(s *concurrency.Session) clientv3.LeaseID {
	if s == nil {
		return 0
	}
	return s.Lease()
}

// electionKey is the key of an election ("" for none or before the campaign).
func electionKey(e *concurrency.Election) string {
	if e == nil {
		return ""
	}
	return e.Key()
}

// encodeJSON encodes a fixed structure of strings and integers (a Record, a
// Member). Encoding such a value cannot fail, so there is no error to return and
// no unreachable guard to keep; TestEncodeJSONRoundTrips holds that claim.
func encodeJSON(v any) []byte {
	var b bytes.Buffer
	_ = json.NewEncoder(&b).Encode(v)
	return bytes.TrimSuffix(b.Bytes(), []byte("\n"))
}

func parseCounter(kvs []byte) (uint64, error) {
	if len(kvs) == 0 {
		return 0, nil
	}
	n, err := strconv.ParseUint(string(kvs), 10, 64)
	if err != nil {
		return 0, fmt.Errorf("%w: counter %q: %v", ErrBadRecord, kvs, err)
	}
	if strconv.FormatUint(n, 10) != string(kvs) {
		return 0, fmt.Errorf("%w: counter %q is not canonical", ErrBadRecord, kvs)
	}
	return n, nil
}

// ReadLineage reads the counter, every record and the adoption-off marker.
func (d *EtcdDCS) ReadLineage(ctx context.Context) (Snapshot, error) {
	if _, _, err := d.connect(ctx); err != nil {
		return Snapshot{}, err
	}
	// The counter and the marker sort before the records: the bound plus those two
	// keys is all a store within the bound holds. Anything more is reported by
	// More, which is what refuses a truncated read, not the margin arithmetic.
	resp, err := d.client.Get(ctx, d.lineagePrefix()+"/", clientv3.WithPrefix(), clientv3.WithLimit(d.fetchLimit(2)))
	if over := tooLarge(err, d.dialledCap()); over != nil {
		return Snapshot{}, over
	}
	if err != nil {
		return Snapshot{}, fmt.Errorf("read lineage: %w", err)
	}
	if resp.More {
		return Snapshot{}, fmt.Errorf("%w: more than %d records", ErrLineageTooLarge, d.recordLimit())
	}
	var s Snapshot
	for _, kv := range kvsOf(resp) {
		switch k := string(kv.Key); {
		case k == d.counterKey():
			if s.Counter, err = parseCounter(kv.Value); err != nil {
				return Snapshot{}, err
			}
		case k == d.offKey():
			s.AdoptionOff = true
		default:
			r, err := DecodeRecord(kv.Value)
			if err != nil {
				return Snapshot{}, fmt.Errorf("%s: %w", k, err)
			}
			if k != d.recKey(r.From) {
				return Snapshot{}, fmt.Errorf("%s: %w: stored under the wrong epoch", k, ErrBadRecord)
			}
			if len(s.Records) >= d.recordLimit() {
				return Snapshot{}, fmt.Errorf("%w: more than %d records", ErrLineageTooLarge, d.recordLimit())
			}
			s.Records = append(s.Records, r)
		}
	}
	return s, nil
}

// becomeLeader is the leadership transaction: the election key is created, the
// counter incremented by compare-and-swap, and rec(epoch) written, all in ONE
// transaction. build receives the new epoch and the last record and returns the
// operations that write the epoch's record (a new one, or an extension of the
// last one's range).
func (d *EtcdDCS) becomeLeader(ctx context.Context, self Member, build func(epoch uint64, last *Record, all Snapshot) ([]clientv3.Op, []clientv3.Cmp, error)) (uint64, error) {
	sess, _, err := d.connect(ctx)
	if err != nil {
		return 0, err
	}
	val := encodeJSON(self)
	ownKey := fmt.Sprintf("%s/%x", d.electionPrefix(), leaseOf(sess))
	for range 5 {
		key := ownKey
		resp, err := d.client.Txn(ctx).Then(
			clientv3.OpGet(d.counterKey()),
			// One record beyond the bound proves the store exceeds it: the read never
			// returns more than limit+1 records, however many the store holds.
			clientv3.OpGet(d.recPrefix(), clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend), clientv3.WithLimit(d.fetchLimit(1))),
			clientv3.OpGet(ownKey),
			clientv3.OpGet(d.electionPrefix()+"/", clientv3.WithFirstCreate()...),
		).Commit()
		if over := tooLarge(err, d.dialledCap()); over != nil {
			return 0, over
		}
		if err != nil {
			return 0, fmt.Errorf("read lineage counter: %w", err)
		}
		var n uint64
		// A node that already leads (the upgrade seed continues a leadership it
		// holds) owns this key under its own session: the transaction then
		// requires the key to be the one read, instead of absent, and the
		// election keeps the key's own creation revision.
		held := txnKvs(resp, 2)
		keyRev := int64(0)
		if len(held) == 1 {
			keyRev = held[0].CreateRevision
		} else if first := txnKvs(resp, 3); len(first) == 1 && sameMember(first[0].Value, self) {
			// A restarted process: the oldest key belongs to this member under
			// the lease of its previous process, which is still running out. The
			// leadership is taken over in place (the same key, now on the new
			// lease, keeps its creation revision), so the upgrade seed can run:
			// creating a second key would lose the rank to the old one and burn an
			// epoch at every attempt.
			key, keyRev = string(first[0].Key), first[0].CreateRevision
		}
		cmps := []clientv3.Cmp{clientv3.Compare(clientv3.CreateRevision(key), "=", keyRev)}
		if kvs := txnKvs(resp, 0); len(kvs) == 1 {
			if n, err = parseCounter(kvs[0].Value); err != nil {
				return 0, err
			}
			cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(d.counterKey()), "=", kvs[0].ModRevision))
		} else {
			cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(d.counterKey()), "=", 0))
		}
		var last *Record
		// Every record is read in the same transaction, highest key first: the
		// supersession check must see a bound child hidden behind a
		// cancellation, which the last record alone does not show.
		var all []Record
		kvs := txnKvs(resp, 1)
		if len(kvs) > d.recordLimit() {
			return 0, fmt.Errorf("%w: more than %d records", ErrLineageTooLarge, d.recordLimit())
		}
		for _, kv := range kvs {
			r, err := DecodeRecord(kv.Value)
			if err != nil {
				return 0, err
			}
			all = append(all, r)
		}
		if len(kvs) > 0 {
			r := all[0]
			if r.To != n {
				return 0, fmt.Errorf("%w: last record ends at %d, the counter is %d", ErrBadRecord, r.To, n)
			}
			// Every epoch 1..counter must lie in a record: a store without its
			// oldest (superseding) records must not let a leader continue a
			// superseded timeline.
			if gerr := (Snapshot{Counter: n, Records: all}).Gap(); gerr != nil {
				return 0, fmt.Errorf("%w: %v", ErrBadRecord, gerr)
			}
			last = &r
			// The gap check above holds for what this read saw; the commit must
			// fail if a record it relied on changed since. A compare on an
			// existing key fails when the key was rewritten OR deleted, so the
			// newest recCompareWindow records (the last one included) are each
			// compared on their ModRevision. etcd caps a transaction at
			// --max-txn-ops (128) compares, below the record bound, so the
			// records are not all compared one by one; one range compare, always
			// present, covers every record: none may have been modified after the
			// read's revision (a rewrite or an insert fails it). Only the
			// deletion of a record older than the window, between this read and
			// this commit, is not seen; the next Continue, adopt or
			// mayContinue refuses that store.
			for _, kv := range kvs[:min(len(kvs), recCompareWindow)] {
				cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(string(kv.Key)), "=", kv.ModRevision))
			}
			cmps = append(cmps, clientv3.Compare(clientv3.ModRevision(d.recPrefix()), "<", resp.Header.Revision+1).WithPrefix())
		} else if n != 0 {
			return 0, fmt.Errorf("%w: counter %d with no record", ErrBadRecord, n)
		} else {
			cmps = append(cmps, clientv3.Compare(clientv3.CreateRevision(d.recPrefix()+fmt.Sprintf("%020d", 1)), "=", 0))
		}
		epoch := n + 1
		ops, extra, err := build(epoch, last, Snapshot{Records: all})
		if err != nil {
			return 0, err
		}
		ops = append(ops,
			clientv3.OpPut(key, string(val), clientv3.WithLease(leaseOf(sess))),
			clientv3.OpPut(d.counterKey(), strconv.FormatUint(epoch, 10)))
		tx, err := d.client.Txn(ctx).If(append(cmps, extra...)...).Then(ops...).Commit()
		// etcd's too-many-operations refusal names --max-txn-ops (nil stays nil).
		err = txnOpsError(err)
		if err != nil {
			if keyRev == 0 {
				// A transaction that fails on the wire may have been applied: the
				// key it creates would hold a leadership this process does not
				// know. Closing the session revokes the lease and the key with it.
				d.dropSession(sess)
			}
			return 0, fmt.Errorf("leadership transaction: %w", err)
		}
		if !txnOK(tx) {
			continue
		}
		d.mu.Lock()
		// ResumeElection takes the key prefix as is, where NewElection appends the
		// "/": without it this election would range over a sibling "leaderX".
		d.election = concurrency.ResumeElection(sess, d.electionPrefix()+"/", key, electionRevision(tx, keyRev))
		d.mu.Unlock()
		// The election is won only if our key is the oldest under the prefix:
		// the same rule concurrency.Election.Campaign waits for.
		first, err := d.client.Get(ctx, d.electionPrefix()+"/", clientv3.WithFirstCreate()...)
		if err != nil {
			// The transaction committed: the epoch is returned with the error so
			// a caller that wrote a record in it can cancel it.
			if keyRev != 0 {
				// The node held this key before the transaction: one failed
				// read is not a loss, and deleting the key would force a
				// failover (and take the member row with the session). The
				// next attempt reads the rank again.
				return epoch, fmt.Errorf("check election rank: %w", err)
			}
			// A key this transaction created is not left behind to be taken
			// for a won election.
			if _, derr := d.client.Delete(ctx, key); derr != nil {
				d.log.Error("could not delete the election key after an unreadable rank", "key", key, "err", derr)
			}
			d.dropSession(sess)
			return epoch, fmt.Errorf("check election rank: %w", err)
		}
		if fk := kvsOf(first); len(fk) != 1 || string(fk[0].Key) != key {
			if _, derr := d.client.Delete(ctx, key); derr != nil {
				d.log.Error("could not delete the election key of a lost election", "key", key, "err", derr)
			}
			d.dropSession(sess)
			return epoch, ErrNotWon
		}
		return epoch, nil
	}
	return 0, ErrLineageConflict
}

// recordLimit is the most records a leadership transaction reads.
func (d *EtcdDCS) recordLimit() int {
	if d.maxRecords > 0 {
		return d.maxRecords
	}
	floor := MaxLeadershipRecords
	if d.floor > 0 {
		floor = d.floor
	}
	return boundFor(d.alert, floor)
}

// fetchLimit is the etcd limit of a read that must see the bound plus extra
// keys. etcd reads a limit <= 0 as unlimited, so it must stay positive: the
// bound is capped at MaxRecordBound for that.
func (d *EtcdDCS) fetchLimit(extra int) int64 { return int64(d.recordLimit()) + int64(extra) }

const (
	// maxStoredValue is the largest value etcd stores under its default
	// --max-request-bytes (1.5 MiB): a value one put can write. An operator who
	// raises that limit above the default must accept a response up to the new
	// value per election key and marker.
	maxStoredValue = 1536 * 1024
	// recvValues is how many such values one response can hold beyond the
	// records: ReadLineage carries one (the adoption-off marker, a free-text
	// reason), the leadership transaction two (the node's own election key and the
	// first created, each a Member JSON); the budget is the larger, since no
	// response carries both.
	recvValues = 2
	// respHeader is a ResponseHeader at its widest: cluster, member and term as
	// 10-byte varints, the revision as 9, four tag bytes, in a length field.
	respHeader = 1 + 1 + (4 + 3*10 + 9)
	// rangeFixed is what a range response holds besides its keys: the header, the
	// count (a tag and a 9-byte varint) and the more flag.
	rangeFixed = respHeader + (1 + 9) + 2
	// recvHeaders covers the fixed part of a response that no key or value
	// accounts for, in the leadership transaction, the larger of the two: its
	// header, its flag, and four ranges, each in an operation wrapper whose two
	// length fields take up to 5 bytes each (a response is under 2 GiB). The keys,
	// which grow with the cluster name, are not here: recvSlack adds them.
	recvHeaders = respHeader + 2 + 4*(2*(1+5)+rangeFixed)
	// kvOverhead is the fixed protobuf size of one key-value besides its key and
	// value: the four int64 fields (create revision, mod revision, version, lease),
	// each a tag byte and a varint of at most 9 bytes, revisions being non-negative.
	kvOverhead = 4 * (1 + 9)
)

// varintLen is the size in bytes of n as a protobuf varint.
func varintLen(n int) int {
	l := 1
	for ; n >= 1<<7; n >>= 7 {
		l++
	}
	return l
}

// lenField is the size of a length-delimited protobuf field of n bytes: its tag,
// its length and its content.
func lenField(n int) int { return 1 + varintLen(n) + n }

// counterValueBytes is the longest counter value: a uint64 in decimal.
const counterValueBytes = 20

// maxElectionKey is the longest election key: the prefix, a slash and a lease ID
// in hexadecimal, 16 digits at most.
func (d *EtcdDCS) maxElectionKey() string { return d.electionPrefix() + "/ffffffffffffffff" }

// valueFrame is the protobuf size of one key-value of the given key and value
// length, as a field of a range response.
func valueFrame(keyLen, valueLen int) int {
	return lenField(lenField(keyLen) + lenField(valueLen) + kvOverhead)
}

// recvSlack is what a response holds besides the records and the values that
// recvValues counts: the fixed headers, the counter, and the key and framing of
// the election values (the leadership transaction reads two; ReadLineage reads
// the marker instead, whose frame is smaller than the two election frames: the
// election key is the longer, so 2*election >= marker always and the marker
// needs no term of its own; TestRecvSlackNeedsNoMarkerTerm holds it). The keys
// all begin with the cluster name, which is bounded only by
// config.ValidateClusterName, so they are measured here and not left to a
// constant: a long name once made the margin negative.
func (d *EtcdDCS) recvSlack() int {
	counter := valueFrame(len(d.counterKey()), counterValueBytes)
	election := valueFrame(len(d.maxElectionKey()), maxStoredValue) - maxStoredValue
	return recvHeaders + counter + 2*election
}

// recvLimit is the largest response the etcd client accepts, in bytes: the
// bound plus the proof keys the reads fetch (the leadership transaction reads
// bound+1 records and two election keys, ReadLineage bound+2 keys), each record
// as heavy as can be (MaxRecordBytes, the longest key recKey builds, kvOverhead),
// plus recvValues values at maxStoredValue and recvSlack. The count bound alone
// does not bound bytes: etcd's client default is 2 GiB, so a few huge records
// would be read whole before DecodeRecord refused them. gRPC refuses an
// over-limit message from its length prefix, before reading the body. The limit
// is fixed when the client is dialled, so SetRecordAlert must come first; it is
// clamped to MaxInt32. TestRecvLimitCoversTheLargestLegitimateResponses holds it
// against real protobuf sizes.
func (d *EtcdDCS) recvLimit() int {
	keyLen := len(d.recKey(math.MaxUint64))
	perKey := int64(lenField(lenField(keyLen) + lenField(MaxRecordBytes) + kvOverhead))
	total := (int64(d.recordLimit())+1)*perKey + recvValues*maxStoredValue + int64(d.recvSlack())
	if total > math.MaxInt32 {
		return math.MaxInt32
	}
	return int(total)
}

// dialledCap is the receive cap the client was dialled with (recvCap).
func (d *EtcdDCS) dialledCap() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.recvCap
}

// tooLarge classifies a ResourceExhausted refusal of "received message larger
// than max", which gRPC words identically on both ends: the client refusing a
// RESPONSE above its cap (the limit argument, d.dialledCap()), and etcd's server
// refusing our REQUEST above its own limit (1.5 MiB plus 512 KiB by default, less
// if the operator lowered --max-request-bytes). Only the first says the store is
// too large, ErrLineageTooLarge; the second is a configuration error (a name so
// long that the transaction's keys do not fit a request) and is not wrapped in
// it. The message ends "(size vs. max)", and max is what tells them apart: the
// client's cap is known. Any other error gives nil: a ResourceExhausted that is
// not a receive refusal (the send-size cap, an HTTP/2 ENHANCE_YOUR_CALM) says
// nothing about the store's size.
func tooLarge(err error, limit int) error {
	if status.Code(err) != codes.ResourceExhausted {
		return nil
	}
	if strings.Contains(status.Convert(err).Message(), "received message larger than max") {
		msg := status.Convert(err).Message()
		if max, ok := refusedAt(msg); ok && max != int64(limit) {
			return fmt.Errorf("etcd refused the request as larger than its own limit of %d bytes (the cluster name is too long for the transaction's keys, or etcd's --max-request-bytes is low): %w", max, err)
		}
		return fmt.Errorf("%w: a response above the byte cap: %w", ErrLineageTooLarge, err)
	}
	return nil
}

// refusedAt reads the limit out of "... larger than max (N vs. M)": M.
func refusedAt(msg string) (int64, bool) {
	// No " vs. " leaves tail empty, which does not parse: unknown, not zero.
	_, tail, _ := strings.Cut(msg, " vs. ")
	digits, _, _ := strings.Cut(tail, ")")
	n, err := strconv.ParseInt(strings.TrimSpace(digits), 10, 64)
	return n, err == nil
}

// RecordBound is the record bound in force.
func (d *EtcdDCS) RecordBound() int { return d.recordLimit() }

// SetRecordAlert tells the store the alert threshold the operator configured
// (0 keeps the default), from which the record bound derives. Call it before
// the store is used.
func (d *EtcdDCS) SetRecordAlert(n int) { d.alert = n }

// sameMember reports whether an election key's value names the same member.
func sameMember(value []byte, self Member) bool {
	var m Member
	return json.Unmarshal(value, &m) == nil && m.Name != "" && m.Name == self.Name
}

// dropSession forgets the election of a leadership that was not won and closes
// its session, which revokes the lease: connect opens a new session for the next
// attempt, and the old one would otherwise keep its lease alive for good.
func (d *EtcdDCS) dropSession(sess *concurrency.Session) {
	d.mu.Lock()
	d.election = nil
	if d.session == sess {
		d.session = nil
	}
	d.mu.Unlock()
	if err := sess.Close(); err != nil {
		d.log.Warn("closing the session of a lost election failed", "err", err)
	}
}

// BeginPromotion is phase 1, store half: in the SAME transaction that makes the
// member leader for epoch e, it writes the pending record (τ, parent T, P) with
// τ = (member, e, ν), ν drawn from the operating system's generator. If the
// election is then found held by another node, the key is deleted and the
// record cancelled. Nothing is promoted yet.
func (d *EtcdDCS) BeginPromotion(ctx context.Context, self Member, parent uint32, p uint64) (lineage.Token, error) {
	d.retryOrphans(ctx)
	var tok lineage.Token
	epoch, err := d.becomeLeader(ctx, self, func(e uint64, _ *Record, _ Snapshot) ([]clientv3.Op, []clientv3.Cmp, error) {
		var err error
		if tok, err = lineage.NewToken(self.Name, e); err != nil {
			return nil, nil, err
		}
		b := encodeJSON(Record{Kind: KindPending, From: e, To: e, Token: tok.String(), Parent: parent, P: p})
		return []clientv3.Op{clientv3.OpPut(d.recKey(e), string(b))}, nil, nil
	})
	if err != nil && (epoch != 0 || tok.Epoch != 0) {
		// The leadership transaction committed (epoch != 0), or may have: a
		// transaction that fails on the wire can have been applied. The pending
		// record then exists, and every error after it (a lost election, an
		// unreadable rank) cancels it. A record that is not there (the
		// transaction did not commit) is nothing to cancel.
		if cerr := d.CancelPromotion(ctx, tok); cerr != nil && !(epoch == 0 && errors.Is(cerr, ErrBadRecord)) {
			return lineage.Token{}, errors.Join(err, cerr)
		}
		return lineage.Token{}, err
	}
	if err != nil {
		return lineage.Token{}, err
	}
	return tok, nil
}

// Continue is the leadership transaction of a member that does NOT promote: it
// continues on (T, τ) (τ nil before the seed). When the previous record is a
// continuation of the same (T, τ), its range [a, b] is extended to [a, e] in the
// same transaction and no record is added, so a flapping network adds nothing.
// It returns the epoch of the leadership.
func (d *EtcdDCS) Continue(ctx context.Context, self Member, t uint32, tok *lineage.Token) (uint64, error) {
	want := ""
	if tok != nil {
		want = tok.String()
	}
	return d.becomeLeader(ctx, self, func(e uint64, last *Record, all Snapshot) ([]clientv3.Op, []clientv3.Cmp, error) {
		// A record that leaves this member's timeline anywhere in the store: it
		// must not lead. Decided inside the transaction on every record it read,
		// not on the last one: a cancellation (TLI 0) can sit behind a bound
		// child. A pending or cancelled record that does not leave t does not
		// refuse here.
		if r, ok := all.Superseded(t); ok {
			return nil, nil, fmt.Errorf("%w: a %s record on timeline %d, parent %d, leaves timeline %d", ErrSuperseded, r.Kind, r.TLI, r.Parent, t)
		}
		if last != nil && last.Kind == KindContinued && last.TLI == t && last.Token == want && last.Member == self.Name {
			ext := *last
			ext.To = e
			return []clientv3.Op{clientv3.OpPut(d.recKey(last.From), string(encodeJSON(ext)))}, nil, nil
		}
		b := encodeJSON(Record{Kind: KindContinued, From: e, To: e, TLI: t, Token: want, Member: self.Name})
		return []clientv3.Op{clientv3.OpPut(d.recKey(e), string(b))}, nil, nil
	})
}

// transition rewrites the record of tok's epoch from pending to next, by
// compare-and-swap on its revision. It is idempotent: a record already in the
// wanted state answers nil. It needs no leadership: binding is retried at every
// start of the agent, by a member that may not be the leader.
func (d *EtcdDCS) transition(ctx context.Context, tok lineage.Token, to func(cur Record) Record) error {
	if _, _, err := d.connect(ctx); err != nil {
		return err
	}
	key := d.recKey(tok.Epoch)
	resp, err := d.client.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("read lineage record: %w", err)
	}
	cur, rev, err := recordAt(resp, tok.Epoch)
	if err != nil {
		return err
	}
	if cur.Token != tok.String() {
		return fmt.Errorf("%w: epoch %d holds another token", ErrBadRecord, tok.Epoch)
	}
	next := to(cur)
	if cur == next {
		return nil
	}
	if cur.Kind != KindPending {
		return fmt.Errorf("%w: record of epoch %d is %s, not pending", ErrLineageConflict, tok.Epoch, cur.Kind)
	}
	if err := next.validate(); err != nil {
		return err
	}
	tx, err := d.client.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", rev)).
		Then(clientv3.OpPut(key, string(encodeJSON(next)))).Commit()
	if err != nil {
		return fmt.Errorf("write lineage record: %w", err)
	}
	if !txnOK(tx) {
		return ErrLineageConflict
	}
	return nil
}

// BindPromotion is phase 2 of the binding: (t, P′) is added to the record, with
// P′ the switch point of the new t.history.
func (d *EtcdDCS) BindPromotion(ctx context.Context, tok lineage.Token, t uint32, parent uint32, switchPoint uint64) error {
	return d.transition(ctx, tok, func(Record) Record {
		return Record{Kind: KindBound, From: tok.Epoch, To: tok.Epoch, Token: tok.String(), TLI: t, Parent: parent, Switch: switchPoint}
	})
}

// recordAt decodes the one record a Get on a record key returned, and its
// revision. It is written as a selection, not as a guarded index: an absent
// record is an error, never a panic.
func recordAt(resp *clientv3.GetResponse, epoch uint64) (Record, int64, error) {
	if kvs := kvsOf(resp); len(kvs) == 1 {
		r, err := DecodeRecord(kvs[0].Value)
		return r, kvs[0].ModRevision, err
	}
	return Record{}, 0, fmt.Errorf("%w: no record for epoch %d", ErrBadRecord, epoch)
}

// CancelPromotion cancels a pending record: outcome (b). A cancellation that
// fails because the store could not be read or written is remembered and retried
// (at every announcement and promotion), so the record does not stay pending for
// good.
func (d *EtcdDCS) CancelPromotion(ctx context.Context, tok lineage.Token) error {
	if tok.Epoch == 0 {
		return nil
	}
	err := d.cancel(ctx, tok)
	if retryable(err) {
		d.mu.Lock()
		d.orphans = append(d.orphans, tok)
		d.mu.Unlock()
	}
	return err
}

func (d *EtcdDCS) cancel(ctx context.Context, tok lineage.Token) error {
	return d.transition(ctx, tok, func(cur Record) Record {
		return Record{Kind: KindCancelled, From: cur.From, To: cur.To, Token: cur.Token, Parent: cur.Parent}
	})
}

// retryable is true for a failure of the store itself. A record that is gone,
// holds another token or is no longer pending is settled, not to retry.
func retryable(err error) bool {
	return err != nil && !errors.Is(err, ErrBadRecord) && !errors.Is(err, ErrLineageConflict)
}

// retryOrphans retries the cancellations that failed.
func (d *EtcdDCS) retryOrphans(ctx context.Context) {
	d.mu.Lock()
	todo := d.orphans
	d.orphans = nil
	d.mu.Unlock()
	for _, tok := range todo {
		if err := d.cancel(ctx, tok); retryable(err) {
			d.log.Warn("cancelling an orphan pending record failed; retrying", "epoch", tok.Epoch, "err", err)
			d.mu.Lock()
			d.orphans = append(d.orphans, tok)
			d.mu.Unlock()
		}
	}
}

// Seed is the upgrade seed: the first release with tokens, running as leader on
// T > 1 with no bound token, writes a bound record (τ, T, the last entry of its
// T.history) over its own epoch's "continued" record, guarded by its leadership,
// and clears the adoption-off marker (which blocks "until the next seed"). A
// continued range [a, e] is split: [a, e-1] stays, e becomes the seed.
func (d *EtcdDCS) Seed(ctx context.Context, tok lineage.Token, t, parent uint32, switchPoint uint64) error {
	sess, elec, err := d.connect(ctx)
	if err != nil {
		return err
	}
	if electionKey(elec) == "" {
		return ErrNotLeader
	}
	seed := Record{Kind: KindBound, From: tok.Epoch, To: tok.Epoch, Token: tok.String(), TLI: t, Parent: parent, Switch: switchPoint}
	if err := seed.validate(); err != nil {
		return err
	}
	resp, err := d.client.Get(ctx, d.recPrefix(), clientv3.WithPrefix(), clientv3.WithSort(clientv3.SortByKey, clientv3.SortDescend), clientv3.WithLimit(1))
	if err != nil {
		return fmt.Errorf("read lineage record: %w", err)
	}
	cur, rev, err := recordAt(resp, tok.Epoch)
	if err != nil {
		return err
	}
	if cur.Kind != KindContinued || cur.Token != "" || cur.TLI != t || cur.To != tok.Epoch {
		return fmt.Errorf("%w: the leader's epoch %d holds %s, not an untokened continuation of timeline %d", ErrLineageConflict, tok.Epoch, cur.Kind, t)
	}
	ops := []clientv3.Op{clientv3.OpPut(d.recKey(tok.Epoch), string(encodeJSON(seed))), clientv3.OpDelete(d.offKey())}
	if cur.From < cur.To {
		cur.To--
		ops = append(ops, clientv3.OpPut(d.recKey(cur.From), string(encodeJSON(cur))))
	}
	tx, err := d.client.Txn(ctx).If(
		clientv3.Compare(clientv3.CreateRevision(elec.Key()), "=", elec.Rev()),
		// A takeover keeps the creation revision and moves the key to the new
		// process's lease: the old process's lease no longer matches.
		clientv3.Compare(clientv3.LeaseValue(elec.Key()), "=", int64(leaseOf(sess))),
		clientv3.Compare(clientv3.ModRevision(d.recKey(cur.From)), "=", rev),
	).Then(ops...).Commit()
	if err != nil {
		return fmt.Errorf("write seed: %w", err)
	}
	if !txnOK(tx) {
		return ErrLineageConflict
	}
	return nil
}

// SetAdoptionOff writes the logged marker a human sets after restoring the
// store or promoting by hand; it blocks adoption until the next seed.
func (d *EtcdDCS) SetAdoptionOff(ctx context.Context, reason string) error {
	if _, _, err := d.connect(ctx); err != nil {
		return err
	}
	if _, err := d.client.Put(ctx, d.offKey(), reason); err != nil {
		return fmt.Errorf("set adoption-off marker: %w", err)
	}
	d.log.Warn("ADOPTION OFF marker set: lineage adoption from the store is blocked until the next seed", "reason", reason)
	return nil
}

// PublishLineage republishes the leader key with the member's bound list, a
// copy for live adoption. The key stays on its lease; the write is guarded by
// the leadership.
func (d *EtcdDCS) PublishLineage(ctx context.Context, self Member) error {
	sess, elec, err := d.connect(ctx)
	if err != nil {
		return err
	}
	if electionKey(elec) == "" {
		return ErrNotLeader
	}
	val := encodeJSON(self)
	tx, err := d.client.Txn(ctx).
		If(clientv3.Compare(clientv3.CreateRevision(elec.Key()), "=", elec.Rev()),
			clientv3.Compare(clientv3.LeaseValue(elec.Key()), "=", int64(leaseOf(sess)))).
		Then(clientv3.OpPut(elec.Key(), string(val), clientv3.WithIgnoreLease())).Commit()
	if err != nil {
		return fmt.Errorf("publish lineage: %w", err)
	}
	if !txnOK(tx) {
		return ErrNotLeader
	}
	return nil
}
