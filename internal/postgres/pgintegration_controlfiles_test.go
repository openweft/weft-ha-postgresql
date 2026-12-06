//go:build pgintegration

// Real pg_control files (PG16, PG17, PG19, made by each major's initdb, see
// testdata/pgcontrol/README.md) read by the real pg_controldata of the lane.
package postgres

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestPG_ServerVersionPrecondition prints the exact server build of the lane, so
// that a moving package version is visible in the log of every run.
func TestPG_ServerVersionPrecondition(t *testing.T) {
	out := run(t, "postgres", "--version")
	t.Logf("lane server: %s", out)
	if m := os.Getenv("WEFT_PG_MAJOR"); m != "" && !strings.Contains(out, ") "+m+".") {
		t.Fatalf("postgres --version %q is not major %s", out, m)
	}
}

// controlScratch makes a data directory whose PG_VERSION says major and whose
// global/pg_control is the fixture.
func controlScratch(t *testing.T, major, fixture string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(sourceDir, "testdata", "pgcontrol", "pg_control_"+fixture))
	if err != nil {
		t.Fatal(err)
	}
	dd := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dd, "global"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte(major+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dd, "global", "pg_control"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return dd
}

// TestPG_RealControlFilesOfThreeMajors runs the lane's real pg_controldata on
// the three real pg_control files. The lane's own major is accepted with 16 MiB
// / 8192; each of the other two is refused by name (errControlVersion), whatever
// the exit status and the warnings of the foreign file turn out to be (they are
// logged, as measured).
func TestPG_RealControlFilesOfThreeMajors(t *testing.T) {
	lane := os.Getenv("WEFT_PG_MAJOR")
	if lane == "" {
		t.Skip("WEFT_PG_MAJOR is not set (CI sets it per lane)")
	}
	old := runControlVersion
	runControlVersion = realRunControlVersion
	t.Cleanup(func() { runControlVersion = old })

	ctx := context.Background()
	for _, fx := range []string{"16", "17", "19"} {
		dd := controlScratch(t, lane, fx)
		cmd := exec.Command("pg_controldata", "--", dd)
		cmd.Env = append(os.Environ(), "LC_ALL=C")
		var so, se strings.Builder
		cmd.Stdout, cmd.Stderr = &so, &se
		rerr := cmd.Run()
		t.Logf("lane %s, fixture %s: pg_controldata exit err=%v\nstdout head: %q\nstderr: %q",
			lane, fx, rerr, firstLines(so.String(), 3), se.String())

		g, err := readWalGeometry(ctx, nil, dd)
		if fx == lane {
			if err != nil || g.Seg != 16<<20 || g.Blk != 8192 {
				t.Errorf("own major %s: %+v, %v; want 16 MiB / 8192", fx, g, err)
			}
			continue
		}
		if !errors.Is(err, errControlVersion) || g != (walGeom{}) {
			t.Errorf("fixture %s under lane %s: %+v, %v; want errControlVersion", fx, lane, g, err)
			continue
		}
		if want := "pg_control version " + versionOfFixture(fx); !strings.Contains(err.Error(), want) {
			t.Errorf("fixture %s under lane %s: %q does not name %q", fx, lane, err, want)
		}
	}

	// The binary of the lane on a data directory whose PG_VERSION names another
	// major refuses before anything is trusted (19's binary on a 17 directory,
	// 17's on a 19 directory, ...), with the lane's own real control file.
	for _, other := range []string{"16", "17", "19"} {
		if other == lane {
			continue
		}
		dd := controlScratch(t, other, lane)
		if _, err := readWalGeometry(ctx, nil, dd); !errors.Is(err, errControlBinaryMajor) {
			t.Errorf("pg_controldata %s on a PG_VERSION %s directory: %v; want errControlBinaryMajor", lane, other, err)
		}
	}

	// The lane's own real file with the four bytes of pg_control_version (offset
	// 8, after system_identifier) swapped: the real pg_controldata of the lane
	// reports a byte-order mismatch (and a CRC warning, which must not hide it).
	raw, err := os.ReadFile(filepath.Join(sourceDir, "testdata", "pgcontrol", "pg_control_"+lane))
	if err != nil {
		t.Fatal(err)
	}
	raw[8], raw[9], raw[10], raw[11] = raw[11], raw[10], raw[9], raw[8]
	sw := controlScratch(t, lane, lane)
	if err := os.WriteFile(filepath.Join(sw, "global", "pg_control"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	swc := exec.Command("pg_controldata", "--", sw)
	swc.Env = append(os.Environ(), "LC_ALL=C")
	swo, swe := swc.CombinedOutput()
	t.Logf("byte-swapped %s: pg_controldata err=%v\n%s", lane, swe, swo)
	if _, err := readWalGeometry(ctx, nil, sw); !errors.Is(err, errControlByteOrder) {
		t.Errorf("byte-swapped version on lane %s: %v; want errControlByteOrder", lane, err)
	}

	if lane != "19" {
		return
	}
	// PG19 lane: the real pg_controldata 19 on the 17 file hides the CRC warning
	// (the layouts differ), so the refusal must come from the version, never from
	// a CRC reading.
	dd := controlScratch(t, "19", "17")
	cmd := exec.Command("pg_controldata", "--", dd)
	cmd.Env = append(os.Environ(), "LC_ALL=C")
	out, _ := cmd.CombinedOutput()
	if strings.Contains(strings.ToUpper(string(out)), "CRC") {
		t.Errorf("pg_controldata 19 on the 17 file prints a CRC warning (measurement changed):\n%s", out)
	}
	_, err = readWalGeometry(ctx, nil, dd)
	if !errors.Is(err, errControlVersion) || errors.Is(err, errControlData) {
		t.Errorf("17 file under 19: %v; want errControlVersion, not errControlData", err)
	}
}

func versionOfFixture(fx string) string {
	return map[string]string{"16": "1300", "17": "1700", "19": "1905"}[fx]
}

func firstLines(s string, n int) string {
	l := strings.SplitN(s, "\n", n+1)
	if len(l) > n {
		l = l[:n]
	}
	return strings.Join(l, "\n")
}
