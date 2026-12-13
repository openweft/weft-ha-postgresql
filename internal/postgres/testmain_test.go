package postgres

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/fuzzcorpus"
)

// realRunControlVersion is the production runControlVersion, which TestMain
// replaces for the other tests.
// sourceDir is the package directory, where testdata lives, before TestMain
// moves the process away from it.
var sourceDir string

var realRunControlVersion func(context.Context, string) ([]byte, error)

// corpusDir points a fuzz target at the package's testdata/fuzz. TestMain moves
// the process to an empty directory, and the testing package reads the seed
// corpus relative to the working directory, so without this every committed
// corpus entry was silently never run by plain `go test`. A missing or empty
// corpus directory fails the target (the testing package would read it as empty).
func corpusDir(f *testing.F) {
	f.Helper()
	fuzzcorpus.Require(f, sourceDir)
	f.Chdir(sourceDir)
}

func TestEveryFuzzTargetReadsItsCorpus(t *testing.T) {
	bad, err := fuzzcorpus.Unguarded(sourceDir, "corpusDir")
	if err != nil || len(bad) != 0 {
		t.Fatalf("fuzz targets that skip corpusDir: %v, %v", bad, err)
	}
}

// TestMain runs the package's tests from an empty temporary directory. The
// timeline file's path comes from the server's data_directory, so a test whose
// mock answers a relative or empty one would otherwise write
// .weft-timeline.json into the source tree (9615c1e committed one such file).
func TestMain(m *testing.M) {
	var werr error
	if sourceDir, werr = os.Getwd(); werr != nil {
		fmt.Fprintln(os.Stderr, "TestMain:", werr)
		os.Exit(1)
	}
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
