package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"
)

// refuses runs f and reports a panic as a failed assertion: a refusal path that
// is only "caught" because the code after it dereferences a nil pool is luck, not
// an assertion.
func refuses(t *testing.T, name string, f func() error) {
	t.Helper()
	defer func() {
		if r := recover(); r != nil {
			t.Errorf("%s: went on past a failed connection (%v); want the connection error returned", name, r)
		}
	}()
	err := f()
	if err == nil {
		t.Errorf("%s: nil error on an unparseable URI; want the connection error", name)
		return
	}
	if errors.Is(err, ErrPrivileges) || errors.Is(err, ErrRestoreCommand) {
		t.Errorf("%s: %v; want the connection error, not a refusal on the privilege or the restore command", name, err)
	}
}

// Every entry point that opens the pool returns the connection error and does
// nothing else (no query on a nil pool, no refusal for another reason).
func TestEveryEntryPointReturnsTheConnectionError(t *testing.T) {
	defer failOnPanic(t)
	c := NewLocalController("postgres://%zz", slogDiscard())
	defer c.Close()
	ctx := newCtx(t)
	cases := map[string]func() error{
		"Role":               func() error { _, err := c.Role(ctx); return err },
		"FlushLSN":           func() error { _, err := c.FlushLSN(ctx); return err },
		"Timeline":           func() error { _, err := c.Timeline(ctx); return err },
		"StreamingAmong":     func() error { _, err := c.StreamingAmong(ctx, []string{"a"}); return err },
		"PromotePrivilege":   func() error { return c.PromotePrivilege(ctx) },
		"Promote":            func() error { return c.Promote(ctx) },
		"Demote":             func() error { return c.Demote(ctx, "postgres://x") },
		"ConfigureSyncStbys": func() error { return c.ConfigureSyncStandbys(ctx, []string{"a"}) },
		"SyncStandbysInForce": func() error {
			_, err := c.SyncStandbysInForce(ctx, []string{"a"})
			return err
		},
		"SyncCommitInForce":   func() error { _, err := c.SyncCommitInForce(ctx); return err },
		"EnsureSyncCommit":    func() error { return c.EnsureSyncCommit(ctx) },
		"AuditSyncCommit":     func() error { _, err := c.AuditSyncCommitOverrides(ctx); return err },
		"SyncStandbysSettled": func() error { _, err := c.SyncStandbysSettled(ctx, []string{"a"}); return err },
	}
	for name, f := range cases {
		refuses(t, name, f)
	}
}

// A server that answers ” (no timeline known) gives 0 and no error: the
// election is blocked, nothing is announced, and nothing reads past the answer.
func TestTimeline_EmptyAnswerIsZeroNotAnError(t *testing.T) {
	defer failOnPanic(t)
	dsn := startMockPostgres(t, []mockQuery{
		promotePrivAnswer("t", ""),
		{match: "pg_is_in_recovery", colName: "coalesce", colOID: 25, value: ""},
	})
	c := NewLocalController(dsn, slogDiscard())
	defer c.Close()
	var tli uint32
	var err error
	func() {
		defer func() {
			if r := recover(); r != nil {
				err = fmt.Errorf("panic: %v", r)
			}
		}()
		tli, err = c.Timeline(context.Background())
	}()
	if err != nil || tli != 0 {
		t.Fatalf("Timeline on '' = %d, %v; want 0, nil", tli, err)
	}
}
