package postgres

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// The version-mismatch refusal names both versions: the pg_control one and the
// PG_VERSION one with the number it wants.
func TestReadWalGeometry_VersionMismatchNamesBothVersions(t *testing.T) {
	dd := t.TempDir()
	if err := os.WriteFile(filepath.Join(dd, "PG_VERSION"), []byte("19\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	stubControlData(t, func(context.Context, string) ([]byte, []byte, error) {
		return controlOutV(1700, 16<<20, 8192), nil, nil
	})
	_, err := readWalGeometry(context.Background(), nil, dd)
	if !errors.Is(err, errControlVersion) {
		t.Fatalf("%v; want errControlVersion", err)
	}
	const want = "pg_control version 1700, PG_VERSION 19 wants 1905"
	if got := err.Error(); len(got) < len(want) || got[:len(want)] != want {
		t.Fatalf("message %q does not start with %q", got, want)
	}
}

func FuzzParseLSN(f *testing.F) {
	corpusDir(f)
	for _, s := range []string{"0/0", "0/16B3748", "FFFFFFFF/FFFFFFFF", "1/", "/1", "", "g/1", "1/2/3", "100000000/0"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		v, err := parseLSN(s)
		if err != nil {
			return
		}
		// Accepted: exactly two hex halves, each within 32 bits (judged here with a
		// 64-bit parse, so a widened bound in parseLSN is seen), and the value is
		// their concatenation.
		h, l, ok := strings.Cut(s, "/")
		hv, herr := strconv.ParseUint(h, 16, 64)
		lv, lerr := strconv.ParseUint(l, 16, 64)
		if !ok || herr != nil || lerr != nil || hv > math.MaxUint32 || lv > math.MaxUint32 || v != hv<<32|lv {
			t.Fatalf("parseLSN(%q) = %#x accepted, halves %q %q", s, v, h, l)
		}
		if back, err := parseLSN(fmt.Sprintf("%X/%X", v>>32, uint32(v))); err != nil || back != v {
			t.Fatalf("parseLSN(%q) = %#x does not round-trip: %#x, %v", s, v, back, err)
		}
	})
}

func FuzzParseHistory(f *testing.F) {
	corpusDir(f)
	for _, s := range []string{
		"", "1\t0/3000060\tno recovery target specified\n",
		"1\t0/3000060\tx\n2\t0/5000000\ty\n", "x\t0/0\t\n", "1\t0/zz\t\n", "\n\n", "1\t0/1",
	} {
		f.Add([]byte(s), uint32(3))
	}
	f.Fuzz(func(t *testing.T, b []byte, child uint32) {
		es, err := parseHistory(b, child)
		if err != nil {
			return
		}
		// Accepted: parents strictly increase and all lie below the child, as
		// readTimeLineHistory requires; re-encoded, the entries parse to themselves.
		var enc strings.Builder
		for i, e := range es {
			if i > 0 && e.TLI <= es[i-1].TLI {
				t.Fatalf("accepted %q: timeline %d after %d", b, e.TLI, es[i-1].TLI)
			}
			if e.TLI >= child {
				t.Fatalf("accepted %q: parent %d is not below child %d", b, e.TLI, child)
			}
			fmt.Fprintf(&enc, "%d\t%X/%X\tx\n", e.TLI, e.Switch>>32, uint32(e.Switch))
		}
		back, err := parseHistory([]byte(enc.String()), child)
		if err != nil || len(back) != len(es) {
			t.Fatalf("accepted %q does not round-trip: %v, %v", b, back, err)
		}
		for i := range es {
			if back[i] != es[i] {
				t.Fatalf("accepted %q: entry %d is %v after a round trip, was %v", b, i, back[i], es[i])
			}
		}
	})
}

// labelled counts the lines of pg_controldata output whose label is name and
// returns the value of the last one, judged independently of the parsers.
func labelled(out []byte, name string) (n int, val string) {
	for _, line := range strings.Split(string(out), "\n") {
		if label, v, ok := strings.Cut(line, ":"); ok && strings.TrimSpace(label) == name {
			n++
			val = strings.TrimSpace(v)
		}
	}
	return n, val
}

func FuzzParseControlData(f *testing.F) {
	corpusDir(f)
	for _, s := range []string{
		"", "Bytes per WAL segment: 16777216\nWAL block size: 8192\n",
		"Bytes per WAL segment: x\nWAL block size: 8192\n",
		"Bytes per WAL segment: 1\nBytes per WAL segment: 2\nWAL block size: 8192\n",
		"::\n:\n", string(controlOutV(1905, 16<<20, 8192)),
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		seg, blk, err := parseControlData(b)
		if err != nil {
			return
		}
		// Accepted: each label appears on exactly one line and the numbers are the
		// ones printed there; the same facts re-printed parse to themselves.
		ns, sv := labelled(b, "Bytes per WAL segment")
		nb, bv := labelled(b, "WAL block size")
		if ns != 1 || nb != 1 || !numEq(sv, seg) || !numEq(bv, blk) {
			t.Fatalf("accepted %q: seg %d (%d lines, %q), blk %d (%d lines, %q)", b, seg, ns, sv, blk, nb, bv)
		}
		s2, b2, err := parseControlData([]byte(fmt.Sprintf("Bytes per WAL segment: %d\nWAL block size: %d\n", seg, blk)))
		if err != nil || s2 != seg || b2 != blk {
			t.Fatalf("accepted %q does not round-trip: %d %d %v", b, s2, b2, err)
		}
	})
}

func FuzzParseControlVersion(f *testing.F) {
	corpusDir(f)
	for _, s := range []string{
		"", "pg_control version number: 1700\n", "pg_control version number: x\n",
		"pg_control version number: 1\npg_control version number: 2\n",
		string(controlOutV(1300, 16<<20, 8192)), ":\n",
	} {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, b []byte) {
		v, err := parseControlVersion(b)
		if err != nil {
			return
		}
		// Accepted: exactly one version line, and its number is v.
		n, s := labelled(b, "pg_control version number")
		if n != 1 || !numEq(s, v) {
			t.Fatalf("accepted %q: %d, %d version lines, text %q", b, v, n, s)
		}
		if back, err := parseControlVersion([]byte(fmt.Sprintf("pg_control version number: %d\n", v))); err != nil || back != v {
			t.Fatalf("accepted %q does not round-trip: %d, %v", b, back, err)
		}
	})
}

// numEq reports whether s is the decimal text of v (leading zeros allowed; a
// plus sign is not, ParseUint refuses it), judged with a fresh parse.
func numEq(s string, v uint64) bool {
	u, err := strconv.ParseUint(s, 10, 64)
	return err == nil && u == v
}
