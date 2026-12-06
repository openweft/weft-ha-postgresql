package postgres

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// failOnPanic, deferred first in every test, turns a panic (a nil pool or reader
// reached because a mutant removed a refusal) into a test FAILURE, so that the
// mutant is caught by an assertion whatever the test order (-shuffle), and the
// panic cannot abort the binary before the assertion tests have run.
func failOnPanic(t *testing.T) {
	t.Helper()
	if r := recover(); r != nil {
		t.Errorf("unexpected panic (a refusal guard is missing?): %v", r)
	}
}

// realRunControlVersion is the production runControlVersion, which TestMain
// replaces for the other tests.
var realRunControlVersion func(context.Context, string) ([]byte, error)

// TestMain runs the package's tests from an empty temporary directory. The
// timeline file's path comes from the server's data_directory, so a test whose
// mock answers a relative or empty one would otherwise write
// .weft-timeline.json into the source tree (9615c1e committed one such file).
func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "weft-postgres-test-")
	if err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		os.Exit(1)
	}
	if err := os.Chdir(dir); err != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", err)
		os.Exit(1)
	}
	// The installed pg_controldata is of the data directory's own major unless a
	// test says otherwise.
	realRunControlVersion = runControlVersion
	runControlVersion = func(_ context.Context, dd string) ([]byte, error) {
		b, err := os.ReadFile(filepath.Join(dd, "PG_VERSION"))
		if err != nil {
			return nil, err
		}
		return []byte("pg_controldata (PostgreSQL) " + strings.TrimSpace(string(b)) + ".0\n"), nil
	}
	code := m.Run()
	_ = os.Chdir(os.TempDir())
	_ = os.RemoveAll(dir)
	os.Exit(code)
}
