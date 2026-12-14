package dcs

import (
	"errors"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// txnOpsError names the setting only for etcd's too-many-operations refusal; any
// other error, nil included, comes back as it is.
func TestTxnOpsErrorMapsOnlyTooManyOps(t *testing.T) {
	other := errors.New("some other failure")
	if got := txnOpsError(other); got != other {
		t.Errorf("txnOpsError(other) = %v, want the same error", got)
	}
	if errors.Is(txnOpsError(other), ErrMaxTxnOpsTooLow) {
		t.Error("another error is relabelled as ErrMaxTxnOpsTooLow")
	}
	if got := txnOpsError(nil); got != nil {
		t.Errorf("txnOpsError(nil) = %v, want nil", got)
	}
	got := txnOpsError(rpctypes.ErrTooManyOps)
	if !errors.Is(got, ErrMaxTxnOpsTooLow) || !errors.Is(got, rpctypes.ErrTooManyOps) {
		t.Errorf("txnOpsError(ErrTooManyOps) = %v, want both ErrMaxTxnOpsTooLow and the etcd error", got)
	}
}
