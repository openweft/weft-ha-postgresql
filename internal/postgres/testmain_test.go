package postgres

import (
	"fmt"
	"os"
	"testing"
)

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
	code := m.Run()
	_ = os.Chdir(os.TempDir())
	_ = os.RemoveAll(dir)
	os.Exit(code)
}
