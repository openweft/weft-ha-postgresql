package dcs

import (
	"encoding/json"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// The accessors answer "nothing" for the nil response of a failed call: a caller
// that dropped the error sees an empty answer, not a crash.
func TestResponseAccessorsAreNilSafe(t *testing.T) {
	if len(kvsOf(nil)) != 0 || txnOK(nil) || len(txnKvs(nil, 0)) != 0 || txnRevision(nil) != 0 {
		t.Fatal("a nil response must read as empty")
	}
	if leaseOf(nil) != 0 || electionKey(nil) != "" {
		t.Fatal("a nil session or election must read as empty")
	}
}

func TestResponseAccessorsReadValues(t *testing.T) {
	kv := &mvccpb.KeyValue{Key: []byte("k"), Value: []byte("v"), ModRevision: 7}
	g := &clientv3.GetResponse{Kvs: []*mvccpb.KeyValue{kv}}
	if got := kvsOf(g); len(got) != 1 || got[0] != kv {
		t.Fatalf("kvsOf = %v", got)
	}
	tx := &clientv3.TxnResponse{
		Header:    &etcdserverpb.ResponseHeader{Revision: 42},
		Succeeded: true,
		Responses: []*etcdserverpb.ResponseOp{
			{Response: &etcdserverpb.ResponseOp_ResponseRange{ResponseRange: &etcdserverpb.RangeResponse{Kvs: []*mvccpb.KeyValue{kv}}}},
		},
	}
	if !txnOK(tx) || txnRevision(tx) != 42 {
		t.Fatalf("txnOK/txnRevision = %v/%d", txnOK(tx), txnRevision(tx))
	}
	if got := txnKvs(tx, 0); len(got) != 1 || got[0] != kv {
		t.Fatalf("txnKvs(0) = %v", got)
	}
	if len(txnKvs(tx, 1)) != 0 || len(txnKvs(tx, -1)) != 0 {
		t.Fatal("an index outside the responses must answer nothing")
	}
}

// encodeJSON is the encoder that cannot fail: what it writes is what the
// decoders read back, for every field of a Record and a Member.
func TestEncodeJSONRoundTrips(t *testing.T) {
	recs := []Record{
		{Kind: KindPending, From: 3, To: 3, Token: mustTok(t, "n1", 3).String(), Parent: 2, P: 99},
		{Kind: KindContinued, From: 1, To: 4, TLI: 2, Token: ""},
		{Kind: KindBound, From: 5, To: 5, Token: mustTok(t, "n2", 5).String(), TLI: 3, Parent: 2, Switch: 12},
	}
	for _, r := range recs {
		b := encodeJSON(r)
		if len(b) == 0 || b[len(b)-1] == '\n' {
			t.Fatalf("%+v: bad framing %q", r, b)
		}
		got, err := DecodeRecord(b)
		if err != nil || got != r {
			t.Fatalf("round trip of %+v = %+v, %v", r, got, err)
		}
	}
	m := Member{Name: "n1", DC: "dc<1>", APIAddr: "a&b", ConnURI: "postgres://x", LSN: 9, Lineage: "l\n1"}
	var back Member
	if err := json.Unmarshal(encodeJSON(m), &back); err != nil || back != m {
		t.Fatalf("member round trip = %+v, %v", back, err)
	}
}
