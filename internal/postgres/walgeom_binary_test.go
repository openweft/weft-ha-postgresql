//go:build !windows

package postgres

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The production runControlVersion, against a pg_controldata that is a script on
// a PATH of its own: absent, failing, and answering.
func TestRunControlVersion_RealRunner(t *testing.T) {
	defer failOnPanic(t)
	ctx := newCtx(t)
	empty := t.TempDir()
	t.Setenv("PATH", empty)
	if out, err := realRunControlVersion(ctx, ""); err == nil {
		t.Errorf("no pg_controldata on PATH: %q, nil; want an error", out)
	}

	script := func(body string) {
		t.Helper()
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "pg_controldata"), []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
		t.Setenv("PATH", dir+string(os.PathListSeparator)+"/bin:/usr/bin")
	}
	script("exit 3")
	if out, err := realRunControlVersion(ctx, ""); err == nil {
		t.Errorf("a failing pg_controldata: %q, nil; want an error", out)
	}
	script(`[ "$1" = "--version" ] || exit 4; echo "pg_controldata (PostgreSQL) 17.2"`)
	out, err := realRunControlVersion(ctx, "")
	if err != nil || !strings.Contains(string(out), "17.2") {
		t.Errorf("a working pg_controldata: %q, %v; want its output", out, err)
	}
}
