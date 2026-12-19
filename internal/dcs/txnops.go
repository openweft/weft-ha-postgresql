package dcs

import (
	"context"
	"errors"
	"fmt"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrMaxTxnOpsTooLow is returned when etcd refuses a transaction for having too
// many operations: its --max-txn-ops is under MinTxnOps, and no leadership
// transaction over a store of recCompareWindow records or more can commit.
var ErrMaxTxnOpsTooLow = errors.New("dcs: etcd --max-txn-ops is too low")

// txnOpsError names the setting when err is etcd's refusal for too many
// operations in a transaction. Any other error keeps its own meaning.
func txnOpsError(err error) error {
	if !errors.Is(err, rpctypes.ErrTooManyOps) {
		return err
	}
	return fmt.Errorf("%w: etcd refused a transaction as holding too many operations; set etcd --max-txn-ops to at least %d (the default is 128): %w", ErrMaxTxnOpsTooLow, MinTxnOps, err)
}

// probeMaxTxnOps asks etcd, once per client, whether it accepts a transaction of
// MinTxnOps compares. etcd counts the largest of the compares, success ops and
// failure ops against --max-txn-ops (server/etcdserver/api/v3rpc/key.go,
// checkTxnRequest: opc := len(r.Compare) ... if opc > maxTxnOps). The probe has
// MinTxnOps compares on one key and no operation: it writes nothing. The key is
// the counter, which every leadership commit already compares: under etcd auth a
// compare needs READ on its key (apply_auth.go), so a role scoped to the keys the
// agent uses passes, where a key of its own would fail the probe falsely.
func (d *EtcdDCS) probeMaxTxnOps(ctx context.Context, kv clientv3.KV) error {
	key := d.counterKey()
	cmps := make([]clientv3.Cmp, MinTxnOps)
	for i := range cmps {
		cmps[i] = clientv3.Compare(clientv3.CreateRevision(key), "=", 0)
	}
	if _, err := kv.Txn(ctx).If(cmps...).Commit(); err != nil {
		if errors.Is(err, rpctypes.ErrTooManyOps) {
			return txnOpsError(err)
		}
		// The probe sends the key MinTxnOps times. A request over a size limit is
		// the same configuration error the reads report, never a store size: gRPC
		// answers ResourceExhausted when it exceeds the client's send cap or
		// etcd's receive limit (--max-request-bytes plus overhead).
		if status.Code(err) == codes.ResourceExhausted {
			return errProbeTooLarge(err)
		}
		// Defensive: etcd's own size check (InvalidArgument) is on the raft write
		// path only (v3_server.go, processInternalRaftRequestOnce), which a
		// read-only transaction such as this probe does not take.
		if errors.Is(err, rpctypes.ErrRequestTooLarge) {
			return errProbeTooLarge(err)
		}
		return fmt.Errorf("etcd session: probe --max-txn-ops: %w", err)
	}
	return nil
}

func errProbeTooLarge(err error) error {
	return fmt.Errorf("etcd session: etcd refused the request of the --max-txn-ops probe as too large (the cluster name is too long for the transaction's keys, or --max-request-bytes is low): %w", err)
}
