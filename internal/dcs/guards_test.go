package dcs

// Guard tests of the lineage store: each refusal below is asserted by NAME (an
// error class and a message fragment, or the state left behind), so removing the
// guard fails an assertion and never only panics. I/O errors are reached
// through kvHook, a seam over the etcd client's KV.

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/lineage"
	clientv3 "go.etcd.io/etcd/client/v3"
)

var errBoom = errors.New("boom")

// kvHook wraps the client's KV: every method passes through unless a hook is set.
type kvHook struct {
	clientv3.KV
	mu      sync.Mutex
	txns    int
	ifs     [][]clientv3.Cmp // the compares of each transaction, in order
	thens   [][]clientv3.Op  // the success ops of each transaction, in order
	getErr  func(key string) error
	getResp func(key string) *clientv3.GetResponse
	putErr  error
	delErr  error
	txnErr  func(n int) error
	before  func(n int) // runs before the n-th transaction is built (1-based)
}

func (h *kvHook) Get(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	if h.getErr != nil {
		if err := h.getErr(key); err != nil {
			return nil, err
		}
	}
	if h.getResp != nil {
		if r := h.getResp(key); r != nil {
			return r, nil
		}
	}
	return h.KV.Get(ctx, key, opts...)
}

func (h *kvHook) Put(ctx context.Context, key, val string, opts ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	if h.putErr != nil {
		return nil, h.putErr
	}
	return h.KV.Put(ctx, key, val, opts...)
}

func (h *kvHook) Delete(ctx context.Context, key string, opts ...clientv3.OpOption) (*clientv3.DeleteResponse, error) {
	if h.delErr != nil {
		return nil, h.delErr
	}
	return h.KV.Delete(ctx, key, opts...)
}

func (h *kvHook) Txn(ctx context.Context) clientv3.Txn {
	h.mu.Lock()
	h.txns++
	n := h.txns
	h.mu.Unlock()
	if h.before != nil {
		h.before(n)
	}
	var tx clientv3.Txn = recTxn{h.KV.Txn(ctx), h}
	if h.txnErr != nil {
		if err := h.txnErr(n); err != nil {
			return failTxn{tx, err}
		}
	}
	return tx
}

// recTxn records the compares and the success ops of every transaction in
// kvHook.ifs and kvHook.thens.
type recTxn struct {
	clientv3.Txn
	h *kvHook
}

func (r recTxn) If(c ...clientv3.Cmp) clientv3.Txn {
	r.h.mu.Lock()
	r.h.ifs = append(r.h.ifs, append([]clientv3.Cmp(nil), c...))
	r.h.mu.Unlock()
	r.Txn = r.Txn.If(c...)
	return r
}
func (r recTxn) Then(o ...clientv3.Op) clientv3.Txn {
	r.h.mu.Lock()
	r.h.thens = append(r.h.thens, append([]clientv3.Op(nil), o...))
	r.h.mu.Unlock()
	r.Txn = r.Txn.Then(o...)
	return r
}
func (r recTxn) Else(o ...clientv3.Op) clientv3.Txn { r.Txn = r.Txn.Else(o...); return r }

type failTxn struct {
	clientv3.Txn
	err error
}

func (f failTxn) If(c ...clientv3.Cmp) clientv3.Txn      { f.Txn = f.Txn.If(c...); return f }
func (f failTxn) Then(o ...clientv3.Op) clientv3.Txn     { f.Txn = f.Txn.Then(o...); return f }
func (f failTxn) Else(o ...clientv3.Op) clientv3.Txn     { f.Txn = f.Txn.Else(o...); return f }
func (f failTxn) Commit() (*clientv3.TxnResponse, error) { return nil, f.err }

// memLog keeps the log lines of a store.
type memLog struct {
	mu    sync.Mutex
	lines []string
}

func (m *memLog) Enabled(context.Context, slog.Level) bool { return true }
func (m *memLog) Handle(_ context.Context, r slog.Record) error {
	var b strings.Builder
	b.WriteString(r.Level.String() + " " + r.Message)
	r.Attrs(func(a slog.Attr) bool { b.WriteString(" " + a.Key + "=" + a.Value.String()); return true })
	m.mu.Lock()
	m.lines = append(m.lines, b.String())
	m.mu.Unlock()
	return nil
}
func (m *memLog) WithAttrs([]slog.Attr) slog.Handler { return m }
func (m *memLog) WithGroup(string) slog.Handler      { return m }
func (m *memLog) has(sub string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, l := range m.lines {
		if strings.Contains(l, sub) {
			return true
		}
	}
	return false
}

func newStore(t *testing.T, ep, cluster string, log *slog.Logger) *EtcdDCS {
	t.Helper()
	if log == nil {
		log = quietLog()
	}
	st := NewEtcdDCS([]string{ep}, cluster, 5, log)
	t.Cleanup(func() { _ = st.Close() })
	return st
}

// connectedStore is a store whose session exists (no leadership yet).
func connectedStore(t *testing.T, ep, cluster string) *EtcdDCS {
	t.Helper()
	st := newStore(t, ep, cluster, nil)
	if _, _, err := st.connect(context.Background()); err != nil {
		t.Fatalf("connect: %v", err)
	}
	return st
}

func hookOf(st *EtcdDCS) *kvHook {
	h := &kvHook{KV: st.client.KV}
	st.client.KV = h
	return h
}

func cancelledCtx() context.Context {
	c, cancel := context.WithCancel(context.Background())
	cancel()
	return c
}

func mustErr(t *testing.T, what string, err error, sub string) {
	t.Helper()
	if err == nil {
		t.Errorf("%s: accepted", what)
		return
	}
	if sub != "" && !strings.Contains(err.Error(), sub) {
		t.Errorf("%s: %q does not mention %q", what, err, sub)
	}
}

func mustIs(t *testing.T, what string, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Errorf("%s = %v, want %v", what, err, want)
	}
}

func TestDecodeRecordBounds(t *testing.T) {
	base := `{"kind":"continued","from":1,"to":1,"tli":2}`
	atMax := base + strings.Repeat(" ", MaxRecordBytes-len(base))
	if _, err := DecodeRecord([]byte(atMax)); err != nil {
		t.Errorf("a record of exactly MaxRecordBytes: %v", err)
	}
	_, err := DecodeRecord([]byte(atMax + " "))
	mustIs(t, "a valid record one byte over the bound", err, ErrBadRecord)
	mustErr(t, "over the bound", err, "bytes")

	if _, err := DecodeRecord([]byte(base + "\n")); err != nil {
		t.Errorf("a trailing newline: %v", err)
	}
	_, err = DecodeRecord([]byte(base + "}"))
	mustIs(t, "a stray closer", err, ErrBadRecord)
	mustErr(t, "a stray closer", err, "trailing data")
	_, err = DecodeRecord([]byte(base + `{"kind":"continued"}`))
	mustErr(t, "a second value", err, "trailing data")
	_, err = DecodeRecord([]byte(`{"kind":`))
	mustIs(t, "a truncated value", err, ErrBadRecord)
	if err != nil && strings.Contains(err.Error(), "trailing") {
		t.Errorf("a truncated value is not trailing data: %v", err)
	}
}

func TestRecordValidateReasons(t *testing.T) {
	good := mustTok(t, "a", 1).String()
	later := mustTok(t, "a", 9).String()
	for name, c := range map[string]struct{ in, sub string }{
		"bad token on a continued record": {`{"kind":"continued","from":1,"to":1,"tli":2,"token":"zz"}`, "list damaged"},
		"bad token on a pending record":   {`{"kind":"pending","from":1,"to":1,"token":"zz","parent":1}`, ""},
		"token of a later epoch":          {`{"kind":"continued","from":1,"to":2,"tli":2,"token":"` + later + `"}`, "later epoch"},
		"continued with p":                {`{"kind":"continued","from":1,"to":1,"tli":2,"p":4}`, "continued record fields"},
		"continued with switch":           {`{"kind":"continued","from":1,"to":1,"tli":2,"switch":4}`, "continued record fields"},
		"continued with parent":           {`{"kind":"continued","from":1,"to":1,"tli":2,"parent":1}`, "continued record fields"},
		"pending without a token":         {`{"kind":"pending","from":1,"to":1,"parent":1}`, "not on its token"},
		"cancelled range":                 {`{"kind":"cancelled","from":1,"to":2,"token":"` + good + `","parent":1}`, "not on its token"},
		"cancelled without parent":        {`{"kind":"cancelled","from":1,"to":1,"token":"` + good + `"}`, "without a parent"},
		"bound equal timeline":            {`{"kind":"bound","from":1,"to":1,"token":"` + good + `","tli":2,"parent":2,"switch":1}`, "bound record"},
		"bound without switch":            {`{"kind":"bound","from":1,"to":1,"token":"` + good + `","tli":3,"parent":2}`, "bound record"},
		"epochs reversed":                 {`{"kind":"continued","from":2,"to":1,"tli":2}`, "epochs [2,1]"},
		"epoch zero":                      {`{"kind":"continued","from":0,"to":0,"tli":2}`, "epochs [0,0]"},
	} {
		_, err := DecodeRecord([]byte(c.in))
		mustIs(t, name, err, ErrBadRecord)
		if c.sub != "" {
			mustErr(t, name, err, c.sub)
		}
		if name == "bad token on a pending record" && err != nil && strings.Contains(err.Error(), "not on its token") {
			t.Errorf("%s: the token must be refused as unparsable first: %v", name, err)
		}
	}
	// Accepted: a continued record may name the token of its own last epoch.
	for name, in := range map[string]string{
		"token at the range end":     `{"kind":"continued","from":1,"to":1,"tli":2,"token":"` + good + `"}`,
		"bound with parent below":    `{"kind":"bound","from":1,"to":1,"token":"` + good + `","tli":3,"parent":2,"switch":7}`,
		"cancelled keeps its parent": `{"kind":"cancelled","from":1,"to":1,"token":"` + good + `","parent":4}`,
	} {
		if _, err := DecodeRecord([]byte(in)); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
}

func TestParseCounterForms(t *testing.T) {
	if n, err := parseCounter(nil); err != nil || n != 0 {
		t.Errorf("empty counter = %d, %v; want 0, nil", n, err)
	}
	if n, err := parseCounter([]byte("12")); err != nil || n != 12 {
		t.Errorf("12 = %d, %v", n, err)
	}
	if n, err := parseCounter([]byte("0")); err != nil || n != 0 {
		t.Errorf("0 = %d, %v", n, err)
	}
	for in, sub := range map[string]string{
		"abc":                  "invalid syntax",
		"-1":                   "invalid syntax",
		"18446744073709551616": "out of range",
		"007":                  "not canonical",
		"+7":                   "invalid syntax",
		"1 ":                   "invalid syntax",
	} {
		_, err := parseCounter([]byte(in))
		mustIs(t, "counter "+in, err, ErrBadRecord)
		mustErr(t, "counter "+in, err, sub)
	}
}

func TestAdoptBlocksInsteadOfPanicking(t *testing.T) {
	a := mustTok(t, "a", 1)
	_, err := Snapshot{}.Adopt(1, 1, 0)
	mustIs(t, "an empty store", err, ErrAdoptionBlocked)
	mustErr(t, "an empty store", err, "0 records")

	bad := Record{Kind: KindBound, From: 1, To: 1, Token: "zz", TLI: 2, Parent: 1, Switch: 5}
	_, err = Snapshot{Counter: 1, Records: []Record{bad}}.Adopt(1, 5, 1)
	mustIs(t, "an unparsable token", err, ErrAdoptionBlocked)
	if err != nil && strings.Contains(err.Error(), "records name parent") {
		t.Errorf("the match was found, its token is what is wrong: %v", err)
	}

	s := Snapshot{Counter: 2, Records: []Record{recBound(t, a, 2, 1, 100), recPending(mustTok(t, "b", 2), 2, 500)}}
	for name, c := range map[string]struct {
		t0 uint32
		l  uint64
	}{
		"bound, wrong parent":    {4, 100},
		"bound, wrong switch":    {1, 101},
		"pending, wrong parent":  {1, 400},
		"pending, beyond P":      {2, 501},
		"pending, nothing below": {3, 1},
	} {
		if tok, err := s.Adopt(c.t0, c.l, 2); !errors.Is(err, ErrAdoptionBlocked) || tok != (lineage.Token{}) {
			t.Errorf("%s: Adopt = %v, %v", name, tok, err)
		}
	}
	if _, err := s.Adopt(1, 100, 2); err != nil {
		t.Errorf("a rollback bound equal to the counter must not block: %v", err)
	}
	_, err = s.Adopt(1, 100, 3)
	mustErr(t, "a member above the counter", err, "rolled back")
	off := s
	off.AdoptionOff = true
	_, err = off.Adopt(1, 100, 2)
	mustErr(t, "the marker", err, "adoption-off")
	_, err = Snapshot{Counter: 3, Records: s.Records}.Adopt(1, 100, 3)
	mustErr(t, "a gap", err, "records end at epoch 2")
}

func TestAdoptTimelineChecksTheHoleTimelineId(t *testing.T) {
	a := mustTok(t, "a", 1)
	s := Snapshot{Counter: 1, Records: []Record{recBound(t, a, 2, 1, 100)}}
	if got, err := s.AdoptTimeline(2, 1, 100, 1); err != nil || got != a {
		t.Fatalf("the record of the hole's own timeline: %v, %v", got, err)
	}
	for _, tli := range []uint32{3, 0} {
		_, err := s.AdoptTimeline(tli, 1, 100, 1)
		mustIs(t, "a hole of another timeline id", err, ErrAdoptionBlocked)
	}
}

func TestReadLineageRefusals(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()

	_, err := newStore(t, ep, "rl-cancel", nil).ReadLineage(cancelledCtx())
	mustErr(t, "a read with no session", err, "etcd session")

	st := connectedStore(t, ep, "rl-get")
	h := hookOf(st)
	h.getErr = func(string) error { return errBoom }
	_, err = st.ReadLineage(ctx)
	mustIs(t, "a failing read", err, errBoom)
	mustErr(t, "a failing read", err, "read lineage")

	for name, c := range map[string]struct{ key, val, sub string }{
		"counter text":     {"counter", "abc", "counter"},
		"counter format":   {"counter", "007", "not canonical"},
		"record text":      {"rec/00000000000000000001", `{"kind":"x","from":1,"to":1}`, "rec/00000000000000000001"},
		"record wrong key": {"rec/00000000000000000002", `{"kind":"continued","from":1,"to":1,"tli":2}`, "wrong epoch"},
		"record trailing":  {"rec/00000000000000000001", `{"kind":"continued","from":1,"to":1,"tli":2}}`, "trailing"},
	} {
		s := connectedStore(t, ep, "rl-"+strings.ReplaceAll(name, " ", "-"))
		if _, err := s.client.Put(ctx, s.lineagePrefix()+"/"+c.key, c.val); err != nil {
			t.Fatal(err)
		}
		_, err := s.ReadLineage(ctx)
		mustIs(t, name, err, ErrBadRecord)
		mustErr(t, name, err, c.sub)
		if name != "record wrong key" && err != nil && strings.Contains(err.Error(), "wrong epoch") {
			t.Errorf("%s: the decode error was dropped for the key check: %v", name, err)
		}
	}

	ok := connectedStore(t, ep, "rl-ok")
	if _, err := ok.Continue(ctx, Member{Name: "n1"}, 2, nil); err != nil {
		t.Fatal(err)
	}
	if err := ok.SetAdoptionOff(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	s, err := ok.ReadLineage(ctx)
	if err != nil || s.Counter != 1 || !s.AdoptionOff || len(s.Records) != 1 || s.Records[0].Kind != KindContinued {
		t.Fatalf("a healthy store: %+v %v", s, err)
	}
	clean := connectedStore(t, ep, "rl-clean")
	if s, err := clean.ReadLineage(ctx); err != nil || s.AdoptionOff || s.Counter != 0 || len(s.Records) != 0 {
		t.Fatalf("an empty store: %+v %v", s, err)
	}
}

func TestLeadershipTransactionRefusals(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}
	put := func(st *EtcdDCS, key, val string) {
		t.Helper()
		if _, err := st.client.Put(ctx, st.lineagePrefix()+"/"+key, val); err != nil {
			t.Fatal(err)
		}
	}

	_, err := newStore(t, ep, "lt-cancel", nil).Continue(cancelledCtx(), self, 2, nil)
	mustErr(t, "a leadership with no session", err, "etcd session")

	st := connectedStore(t, ep, "lt-counter")
	put(st, "counter", "x")
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a garbled counter", err, ErrBadRecord)
	mustErr(t, "a garbled counter", err, "counter")

	st = connectedStore(t, ep, "lt-norecord")
	put(st, "counter", "5")
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a counter with no record", err, ErrBadRecord)
	mustErr(t, "a counter with no record", err, "counter 5 with no record")

	st = connectedStore(t, ep, "lt-end")
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	put(st, "counter", "2")
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a last record short of the counter", err, ErrBadRecord)
	mustErr(t, "a last record short of the counter", err, "last record ends at 1, the counter is 2")

	st = connectedStore(t, ep, "lt-garbage")
	put(st, "counter", "1")
	put(st, "rec/00000000000000000001", "garbage")
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a garbled last record", err, ErrBadRecord)
	if err != nil && strings.Contains(err.Error(), "ends at") {
		t.Errorf("a garbled last record was read as a zero record: %v", err)
	}

	st = connectedStore(t, ep, "lt-read")
	h := hookOf(st)
	h.txnErr = func(n int) error {
		if n == 1 {
			return errBoom
		}
		return nil
	}
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a failing counter read", err, errBoom)
	mustErr(t, "a failing counter read", err, "read lineage counter")

	st = connectedStore(t, ep, "lt-commit")
	h = hookOf(st)
	h.txnErr = func(n int) error {
		if n == 2 {
			return errBoom
		}
		return nil
	}
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a failing commit", err, errBoom)
	mustErr(t, "a failing commit", err, "leadership transaction")

	st = connectedStore(t, ep, "lt-spin")
	h = hookOf(st)
	h.before = func(n int) {
		if n%2 == 0 {
			if _, err := h.KV.Put(ctx, st.counterKey(), "0"); err != nil {
				t.Error(err)
			}
		}
	}
	_, err = st.Continue(ctx, self, 2, nil)
	mustIs(t, "a counter that moves at every attempt", err, ErrLineageConflict)
	if h.txns != 10 {
		t.Errorf("transactions = %d, want 5 attempts of 2", h.txns)
	}

	st = connectedStore(t, ep, "lt-retry")
	h = hookOf(st)
	h.before = func(n int) {
		if n == 2 {
			if _, err := h.KV.Put(ctx, st.counterKey(), "0"); err != nil {
				t.Error(err)
			}
		}
	}
	if e, err := st.Continue(ctx, self, 2, nil); err != nil || e != 1 {
		t.Errorf("a counter that moves once: epoch %d, %v; want a retry to epoch 1", e, err)
	}
	if h.txns != 4 {
		t.Errorf("transactions = %d, want 2 attempts of 2", h.txns)
	}

	st = connectedStore(t, ep, "lt-badname")
	tok, err := st.BeginPromotion(ctx, Member{Name: ""}, 1, 5)
	if err == nil || errors.Is(err, ErrNotWon) || tok != (lineage.Token{}) {
		t.Errorf("a promotion by an unnamed member = %v, %v", tok, err)
	}
	if s, err := st.ReadLineage(ctx); err != nil || s.Counter != 0 || len(s.Records) != 0 {
		t.Errorf("a refused token wrote: %+v %v", s, err)
	}
	if _, has, _ := st.Leader(ctx); has {
		t.Errorf("a refused token left a leader")
	}
}

func TestLostElectionPaths(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	elect := func(cluster string) *EtcdDCS {
		t.Helper()
		first := newStore(t, ep, cluster, nil)
		if _, err := first.BeginPromotion(ctx, Member{Name: "n1"}, 1, 10); err != nil {
			t.Fatal(err)
		}
		return first
	}

	elect("le-delete")
	logs := &memLog{}
	second := newStore(t, ep, "le-delete", slog.New(logs))
	if _, _, err := second.connect(ctx); err != nil {
		t.Fatal(err)
	}
	hookOf(second).delErr = errBoom
	_, err := second.BeginPromotion(ctx, Member{Name: "n2"}, 1, 10)
	mustIs(t, "a lost election", err, ErrNotWon)
	if !logs.has("could not delete the election key") {
		t.Errorf("a failed delete of the lost key must be logged: %v", logs.lines)
	}
	second.mu.Lock()
	el := second.election
	second.mu.Unlock()
	if el == nil || el.Key() != "" {
		t.Errorf("the loser kept an election it did not win")
	}

	elect("le-rank")
	second = connectedStore(t, ep, "le-rank")
	h := hookOf(second)
	h.getErr = func(key string) error {
		if key == second.electionPrefix()+"/" {
			return errBoom
		}
		return nil
	}
	_, err = second.BeginPromotion(ctx, Member{Name: "n2"}, 1, 10)
	mustIs(t, "a failing rank read", err, errBoom)
	mustErr(t, "a failing rank read", err, "check election rank")
	// The transaction had committed: the pending record of epoch 2 must not stay
	// behind as an orphan that blocks every later adoption (SUPERVISOR.md:2819-2843
	// @ 0690cd189709dc39830b268e71a2a889bf9bbcc3).
	h.getErr = nil
	rs, rerr := second.ReadLineage(ctx)
	if rerr != nil {
		t.Fatal(rerr)
	}
	var orphans int
	for _, r := range rs.Records {
		if r.From == 2 && r.Kind != KindCancelled {
			orphans++
		}
	}
	if orphans != 0 || len(rs.Records) != 2 {
		t.Errorf("an error after the leadership transaction left %d uncancelled records of epoch 2: %+v", orphans, rs.Records)
	}

	elect("le-empty")
	second = connectedStore(t, ep, "le-empty")
	h = hookOf(second)
	h.getResp = func(key string) *clientv3.GetResponse {
		if key == second.electionPrefix()+"/" {
			return &clientv3.GetResponse{}
		}
		return nil
	}
	_, err = second.BeginPromotion(ctx, Member{Name: "n2"}, 1, 10)
	mustIs(t, "an election with no key under the prefix", err, ErrNotWon)

	elect("le-cancel")
	second = connectedStore(t, ep, "le-cancel")
	h = hookOf(second)
	h.getErr = func(key string) error {
		if key == second.recKey(2) {
			return errBoom
		}
		return nil
	}
	_, err = second.BeginPromotion(ctx, Member{Name: "n2"}, 1, 10)
	mustIs(t, "a lost election whose cancel fails", err, ErrNotWon)
	mustIs(t, "a lost election whose cancel fails", err, errBoom)

	won := newStore(t, ep, "le-won", nil)
	tok, err := won.BeginPromotion(ctx, Member{Name: "n7"}, 3, 0x77)
	if err != nil || tok.Member != "n7" || tok.Epoch != 1 {
		t.Fatalf("BeginPromotion: %v %v", tok, err)
	}
	s, _ := won.ReadLineage(ctx)
	if len(s.Records) != 1 || s.Records[0] != recPending(tok, 3, 0x77) {
		t.Errorf("the pending record: %+v", s.Records)
	}
}

func TestContinueMerging(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}
	again := func(st *EtcdDCS, tli uint32, tok *lineage.Token) {
		t.Helper()
		if err := st.Resign(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := st.Continue(ctx, self, tli, tok); err != nil {
			t.Fatal(err)
		}
	}
	records := func(st *EtcdDCS) []Record {
		t.Helper()
		s, err := st.ReadLineage(ctx)
		if err != nil || s.Gap() != nil {
			t.Fatalf("store: %+v %v", s, err)
		}
		return s.Records
	}
	tokA, tokB := mustTok(t, "n1", 1), mustTok(t, "n1", 2)

	st := newStore(t, ep, "cm-same", nil)
	if _, err := st.Continue(ctx, self, 2, &tokA); err != nil {
		t.Fatal(err)
	}
	again(st, 2, &tokA)
	rs := records(st)
	if len(rs) != 1 || rs[0].From != 1 || rs[0].To != 2 || rs[0].Token != tokA.String() || rs[0].TLI != 2 {
		t.Errorf("the same (T, tau) must extend: %+v", rs)
	}

	st = newStore(t, ep, "cm-token", nil)
	if _, err := st.Continue(ctx, self, 2, &tokA); err != nil {
		t.Fatal(err)
	}
	again(st, 2, &tokB)
	if rs := records(st); len(rs) != 2 || rs[1].Token != tokB.String() {
		t.Errorf("another tau must start a record: %+v", rs)
	}

	st = newStore(t, ep, "cm-notoken", nil)
	if _, err := st.Continue(ctx, self, 2, nil); err != nil {
		t.Fatal(err)
	}
	again(st, 2, &tokA)
	if rs := records(st); len(rs) != 2 || rs[1].Token != tokA.String() {
		t.Errorf("a token after an untokened range must start a record: %+v", rs)
	}

	st = newStore(t, ep, "cm-timeline", nil)
	if _, err := st.Continue(ctx, self, 2, &tokA); err != nil {
		t.Fatal(err)
	}
	again(st, 3, &tokA)
	if rs := records(st); len(rs) != 2 || rs[1].TLI != 3 {
		t.Errorf("another timeline must start a record: %+v", rs)
	}

	st = newStore(t, ep, "cm-pending", nil)
	if _, err := st.BeginPromotion(ctx, self, 2, 5); err != nil {
		t.Fatal(err)
	}
	if err := st.Resign(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Continue(ctx, self, 2, nil); !errors.Is(err, ErrSuperseded) {
		t.Errorf("a continuation of the timeline a pending record leaves = %v, want ErrSuperseded", err)
	}
	again(st, 3, nil)
	if rs := records(st); len(rs) != 2 || rs[0].Kind != KindPending || rs[1].Kind != KindContinued || rs[1].From != 2 {
		t.Errorf("a continuation after a pending record: %+v", rs)
	}

	st = newStore(t, ep, "cm-bound", nil)
	tok, err := st.BeginPromotion(ctx, self, 2, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.BindPromotion(ctx, tok, 3, 2, 9); err != nil {
		t.Fatal(err)
	}
	again(st, 3, &tok)
	if rs := records(st); len(rs) != 2 || rs[0].Kind != KindBound || rs[1].Kind != KindContinued || rs[1].Token != tok.String() {
		t.Errorf("a continuation after a bound record: %+v", rs)
	}
}

func TestTransitionRefusals(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}

	// Epoch 0 is no promotion: nothing is read, not even a session opened.
	if err := newStore(t, ep, "tr-zero", nil).CancelPromotion(cancelledCtx(), lineage.Token{}); err != nil {
		t.Errorf("cancelling the zero token = %v, want nil", err)
	}
	tokX := mustTok(t, "n1", 1)
	mustErr(t, "a bind with no session", newStore(t, ep, "tr-nosess", nil).BindPromotion(cancelledCtx(), tokX, 3, 2, 9), "etcd session")
	mustErr(t, "a cancel with no session", newStore(t, ep, "tr-nosess2", nil).CancelPromotion(cancelledCtx(), tokX), "etcd session")

	pending := func(cluster string) (*EtcdDCS, lineage.Token) {
		t.Helper()
		st := newStore(t, ep, cluster, nil)
		tok, err := st.BeginPromotion(ctx, self, 2, 0x40)
		if err != nil {
			t.Fatal(err)
		}
		return st, tok
	}
	state := func(st *EtcdDCS) Record {
		t.Helper()
		s, err := st.ReadLineage(ctx)
		if err != nil || len(s.Records) != 1 {
			t.Fatalf("store: %+v %v", s, err)
		}
		return s.Records[0]
	}

	st, tok := pending("tr-get")
	h := hookOf(st)
	h.getErr = func(key string) error {
		if key == st.recKey(1) {
			return errBoom
		}
		return nil
	}
	err := st.BindPromotion(ctx, tok, 3, 2, 9)
	mustIs(t, "a failing record read", err, errBoom)
	mustErr(t, "a failing record read", err, "read lineage record")

	st, tok = pending("tr-absent")
	absent := mustTok(t, "n1", 7)
	err = st.BindPromotion(ctx, absent, 3, 2, 9)
	mustIs(t, "a bind of an unknown epoch", err, ErrBadRecord)
	mustErr(t, "a bind of an unknown epoch", err, "no record for epoch 7")
	err = st.CancelPromotion(ctx, absent)
	mustErr(t, "a cancel of an unknown epoch", err, "no record for epoch 7")

	st, tok = pending("tr-other")
	other := mustTok(t, "n1", 1)
	err = st.BindPromotion(ctx, other, 3, 2, 9)
	mustIs(t, "a bind with another token", err, ErrBadRecord)
	mustErr(t, "a bind with another token", err, "another token")
	mustErr(t, "a cancel with another token", st.CancelPromotion(ctx, other), "another token")
	if r := state(st); r.Kind != KindPending {
		t.Errorf("a foreign token changed the record: %+v", r)
	}

	err = st.BindPromotion(ctx, tok, 2, 2, 9)
	mustIs(t, "a bind to a timeline not above the parent", err, ErrBadRecord)
	if r := state(st); r.Kind != KindPending {
		t.Errorf("an invalid bind changed the record: %+v", r)
	}

	st, tok = pending("tr-txn")
	h = hookOf(st)
	h.txnErr = func(int) error { return errBoom }
	err = st.BindPromotion(ctx, tok, 3, 2, 9)
	mustIs(t, "a failing write", err, errBoom)
	mustErr(t, "a failing write", err, "write lineage record")

	st, tok = pending("tr-race")
	h = hookOf(st)
	h.before = func(int) {
		b, _ := st.client.Get(ctx, st.recKey(1))
		if _, err := h.KV.Put(ctx, st.recKey(1), string(b.Kvs[0].Value)); err != nil {
			t.Error(err)
		}
	}
	err = st.BindPromotion(ctx, tok, 3, 2, 9)
	mustIs(t, "a record rewritten between the read and the write", err, ErrLineageConflict)
	if r := state(st); r.Kind != KindPending {
		t.Errorf("a lost compare-and-swap wrote: %+v", r)
	}

	st, tok = pending("tr-cancel")
	if err := st.CancelPromotion(ctx, tok); err != nil {
		t.Fatal(err)
	}
	if err := st.CancelPromotion(ctx, tok); err != nil {
		t.Errorf("a second cancel = %v, want nil", err)
	}
	want := Record{Kind: KindCancelled, From: 1, To: 1, Token: tok.String(), Parent: 2}
	if r := state(st); r != want {
		t.Errorf("cancelled record = %+v, want %+v", r, want)
	}
	mustIs(t, "a bind of a cancelled record", st.BindPromotion(ctx, tok, 3, 2, 9), ErrLineageConflict)

	st, tok = pending("tr-bind")
	if err := st.BindPromotion(ctx, tok, 3, 2, 0x99); err != nil {
		t.Fatal(err)
	}
	if r := state(st); r != recBound(t, tok, 3, 2, 0x99) {
		t.Errorf("bound record = %+v", r)
	}
}

func TestSeedRefusals(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()
	self := Member{Name: "n1"}
	leader := func(cluster string, tli uint32, n int, tok *lineage.Token) *EtcdDCS {
		t.Helper()
		st := newStore(t, ep, cluster, nil)
		for i := 0; i < n; i++ {
			if i > 0 {
				if err := st.Resign(ctx); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := st.Continue(ctx, self, tli, tok); err != nil {
				t.Fatal(err)
			}
		}
		return st
	}
	records := func(st *EtcdDCS) []Record {
		t.Helper()
		s, err := st.ReadLineage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return s.Records
	}

	mustErr(t, "a seed with no session", newStore(t, ep, "sd-nosess", nil).Seed(cancelledCtx(), mustTok(t, "n1", 1), 2, 1, 5), "etcd session")

	st := leader("sd-invalid", 2, 1, nil)
	err := st.Seed(ctx, mustTok(t, "n1", 1), 2, 2, 5)
	mustIs(t, "a seed on a timeline not above its parent", err, ErrBadRecord)
	if rs := records(st); len(rs) != 1 || rs[0].Kind != KindContinued {
		t.Errorf("an invalid seed wrote: %+v", rs)
	}

	st = leader("sd-get", 2, 1, nil)
	h := hookOf(st)
	h.getErr = func(key string) error {
		if key == st.recPrefix() {
			return errBoom
		}
		return nil
	}
	err = st.Seed(ctx, mustTok(t, "n1", 1), 3, 2, 5)
	mustIs(t, "a failing record read", err, errBoom)
	mustErr(t, "a failing record read", err, "read lineage record")

	st = leader("sd-norecord", 2, 1, nil)
	if _, err := st.client.Delete(ctx, st.recPrefix(), clientv3.WithPrefix()); err != nil {
		t.Fatal(err)
	}
	err = st.Seed(ctx, mustTok(t, "n1", 1), 3, 2, 5)
	mustIs(t, "a seed over no record", err, ErrBadRecord)
	mustErr(t, "a seed over no record", err, "no record for epoch 1")

	tokOld := mustTok(t, "n1", 1)
	for name, c := range map[string]struct {
		st  *EtcdDCS
		tok lineage.Token
		tli uint32
	}{
		"a tokened continuation": {leader("sd-tokened", 2, 1, &tokOld), mustTok(t, "n1", 1), 2},
		"another timeline":       {leader("sd-timeline", 2, 1, nil), mustTok(t, "n1", 1), 4},
		"another epoch":          {leader("sd-epoch", 2, 1, nil), mustTok(t, "n1", 2), 2},
	} {
		err := c.st.Seed(ctx, c.tok, c.tli, 1, 5)
		mustIs(t, name, err, ErrLineageConflict)
		mustErr(t, name, err, "not an untokened continuation")
	}
	if tli := uint32(2); true {
		st := newStore(t, ep, "sd-pending", nil)
		tok, err := st.BeginPromotion(ctx, self, 1, 5)
		if err != nil {
			t.Fatal(err)
		}
		err = st.Seed(ctx, tok, tli, 1, 5)
		mustIs(t, "a seed over a pending record", err, ErrLineageConflict)
		mustErr(t, "a seed over a pending record", err, "holds pending")
	}

	st = leader("sd-txn", 2, 1, nil)
	h = hookOf(st)
	h.txnErr = func(int) error { return errBoom }
	err = st.Seed(ctx, mustTok(t, "n1", 1), 2, 1, 5)
	mustIs(t, "a failing write", err, errBoom)
	mustErr(t, "a failing write", err, "write seed")

	st = leader("sd-race", 2, 1, nil)
	h = hookOf(st)
	h.before = func(int) {
		b, _ := st.client.Get(ctx, st.recKey(1))
		if _, err := h.KV.Put(ctx, st.recKey(1), string(b.Kvs[0].Value)); err != nil {
			t.Error(err)
		}
	}
	mustIs(t, "a record rewritten before the seed", st.Seed(ctx, mustTok(t, "n1", 1), 2, 1, 5), ErrLineageConflict)
	if rs := records(st); rs[0].Kind != KindContinued {
		t.Errorf("a lost compare-and-swap wrote: %+v", rs)
	}

	st = leader("sd-lost", 2, 1, nil)
	_, elec, _ := st.connect(ctx)
	if _, err := st.client.Delete(ctx, elec.Key()); err != nil {
		t.Fatal(err)
	}
	mustIs(t, "a seed by a leader that lost its key", st.Seed(ctx, mustTok(t, "n1", 1), 2, 1, 5), ErrLineageConflict)
	if rs := records(st); rs[0].Kind != KindContinued {
		t.Errorf("a deposed leader seeded: %+v", rs)
	}

	st = leader("sd-single", 2, 1, nil)
	if err := st.SetAdoptionOff(ctx, "r"); err != nil {
		t.Fatal(err)
	}
	tok := mustTok(t, "n1", 1)
	if err := st.Seed(ctx, tok, 2, 1, 5); err != nil {
		t.Fatal(err)
	}
	if rs := records(st); len(rs) != 1 || rs[0] != recBound(t, tok, 2, 1, 5) {
		t.Errorf("a one-epoch seed: %+v", rs)
	}
	if s, _ := st.ReadLineage(ctx); s.AdoptionOff {
		t.Errorf("the seed left the marker")
	}

	st = leader("sd-split", 2, 3, nil)
	tok = mustTok(t, "n1", 3)
	if err := st.Seed(ctx, tok, 2, 1, 5); err != nil {
		t.Fatal(err)
	}
	rs := records(st)
	if len(rs) != 2 || rs[0] != (Record{Kind: KindContinued, From: 1, To: 2, TLI: 2, Member: "n1"}) || rs[1] != recBound(t, tok, 2, 1, 5) {
		t.Errorf("a split seed: %+v", rs)
	}
}

func TestMarkerAndPublishRefusals(t *testing.T) {
	ep := startEmbeddedEtcd(t)
	ctx := context.Background()

	mustErr(t, "a marker with no session", newStore(t, ep, "mp-nosess", nil).SetAdoptionOff(cancelledCtx(), "x"), "etcd session")
	mustErr(t, "a publish with no session", newStore(t, ep, "mp-nosess2", nil).PublishLineage(cancelledCtx(), Member{Name: "x"}), "etcd session")

	logs := &memLog{}
	st := newStore(t, ep, "mp-marker", slog.New(logs))
	if _, _, err := st.connect(ctx); err != nil {
		t.Fatal(err)
	}
	h := hookOf(st)
	h.putErr = errBoom
	err := st.SetAdoptionOff(ctx, "restored")
	mustIs(t, "a failing marker write", err, errBoom)
	mustErr(t, "a failing marker write", err, "set adoption-off marker")
	if logs.has("ADOPTION OFF") {
		t.Errorf("a failed write was logged as done")
	}
	h.putErr = nil
	if err := st.SetAdoptionOff(ctx, "restored from a backup"); err != nil {
		t.Fatal(err)
	}
	if !logs.has("ADOPTION OFF") || !logs.has("restored from a backup") {
		t.Errorf("the marker must be logged with its reason: %v", logs.lines)
	}

	st = connectedStore(t, ep, "mp-txn")
	if _, err := st.BeginPromotion(ctx, Member{Name: "n1"}, 1, 1); err != nil {
		t.Fatal(err)
	}
	h = hookOf(st)
	h.txnErr = func(int) error { return errBoom }
	err = st.PublishLineage(ctx, Member{Name: "n1", Lineage: "x"})
	mustIs(t, "a failing publish", err, errBoom)
	mustErr(t, "a failing publish", err, "publish lineage")

	st = connectedStore(t, ep, "mp-lost")
	if _, err := st.BeginPromotion(ctx, Member{Name: "n1"}, 1, 1); err != nil {
		t.Fatal(err)
	}
	_, elec, _ := st.connect(ctx)
	if _, err := st.client.Delete(ctx, elec.Key()); err != nil {
		t.Fatal(err)
	}
	mustIs(t, "a publish by a leader that lost its key", st.PublishLineage(ctx, Member{Name: "n1", Lineage: "x"}), ErrNotLeader)
}
