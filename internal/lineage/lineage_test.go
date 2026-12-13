package lineage

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/fuzzcorpus"
)

func TestEveryFuzzTargetChecksItsCorpus(t *testing.T) {
	bad, err := fuzzcorpus.Unguarded(".", "Require")
	if err != nil || len(bad) != 0 {
		t.Fatalf("fuzz targets that skip fuzzcorpus.Require: %v, %v", bad, err)
	}
}

func tok(t *testing.T, m string, e uint64) Token {
	t.Helper()
	k, err := NewToken(m, e)
	if err != nil {
		t.Fatalf("NewToken: %v", err)
	}
	return k
}

func TestTokenRoundTripAndUniqueNonce(t *testing.T) {
	a, b := tok(t, "node-a", 7), tok(t, "node-a", 7)
	if a == b {
		t.Fatalf("two tokens for the same (member, epoch) are equal: the nonce is not drawn")
	}
	got, err := ParseToken(a.String())
	if err != nil || got != a {
		t.Fatalf("round trip: %v %v", got, err)
	}
}

func TestParseTokenRefusals(t *testing.T) {
	for _, s := range []string{"", "a", "a/1", "/1/" + strings.Repeat("0", 32), "a/01/" + strings.Repeat("0", 32),
		"a/1/" + strings.Repeat("0", 31), "a/1/" + strings.Repeat("A", 32), "a/1/" + strings.Repeat("g", 32), "a b/1/" + strings.Repeat("0", 32)} {
		if _, err := ParseToken(s); !errors.Is(err, ErrDamaged) {
			t.Errorf("ParseToken(%q) = %v, want ErrDamaged", s, err)
		}
	}
}

func TestPhaseOneBindCancel(t *testing.T) {
	k := tok(t, "n", 3)
	l, err := List(nil).WithPending(k, 2, 0x1234)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.WithPending(k, 2, 1); err == nil {
		t.Errorf("a second pending entry was accepted")
	}
	if l.Covers(3) {
		t.Errorf("a pending entry covers a timeline")
	}
	b, err := l.Bind(3)
	if err != nil || !b.Covers(3) {
		t.Fatalf("Bind: %v %v", b, err)
	}
	if _, ok := b.Pending(); ok {
		t.Errorf("pending entry survives the binding")
	}
	if _, err := l.Bind(2); err == nil {
		t.Errorf("binding at the parent id was accepted")
	}
	if c := l.Cancel(); len(c) != 0 {
		t.Errorf("Cancel left %v", c)
	}
	if !(List(nil)).Covers(1) || (List(nil)).Covers(2) {
		t.Errorf("Covers: timeline 1 needs no token, timeline 2 does")
	}
}

func TestMarshalRoundTrip(t *testing.T) {
	l, _ := List(nil).WithBound(2, tok(t, "a", 1))
	l, _ = l.WithBound(4, tok(t, "b", 9))
	l, _ = l.WithPending(tok(t, "c", 10), 4, 0xdeadbeef)
	data, err := l.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Unmarshal(data)
	if err != nil || len(got) != 3 || got[2] != l[2] || got[0] != l[0] {
		t.Fatalf("round trip: %v %v", got, err)
	}
}

func TestUnmarshalDamageIsNeverAnEmptyList(t *testing.T) {
	l, _ := List(nil).WithBound(2, tok(t, "a", 1))
	data, _ := l.Marshal()
	cases := map[string][]byte{
		"empty":        nil,
		"truncated":    data[:len(data)-5],
		"flipped":      append([]byte(strings.Replace(string(data), "bound 2", "bound 3", 1)), 0)[:len(data)],
		"no newline":   data[:len(data)-1],
		"trailing":     append(append([]byte(nil), data...), 'x'),
		"header only":  []byte(header + "\n"),
		"wrong header": []byte(strings.Replace(string(data), "weft-lineage 1", "weft-lineage 2", 1)),
	}
	for name, d := range cases {
		got, err := Unmarshal(d)
		if !errors.Is(err, ErrDamaged) || got != nil {
			t.Errorf("%s: got %v, %v; want nil and ErrDamaged", name, got, err)
		}
	}
}

func TestAdoptAndCompareRefuseSiblingForks(t *testing.T) {
	a, _ := List(nil).WithBound(2, tok(t, "a", 1))
	b, _ := List(nil).WithBound(2, tok(t, "b", 1))
	if _, err := a.Adopt(b); !errors.Is(err, ErrFork) {
		t.Errorf("Adopt of a sibling fork = %v, want ErrFork", err)
	}
	if err := Compare(a, b); !errors.Is(err, ErrFork) {
		t.Errorf("Compare of sibling forks = %v, want ErrFork", err)
	}
	if err := Compare(a, a); err != nil {
		t.Errorf("Compare of equal lists: %v", err)
	}
	c, _ := List(nil).WithBound(3, tok(t, "c", 2))
	if err := Compare(a, c); err != nil {
		t.Errorf("lists with no shared id must compare equal: %v", err)
	}
	m, err := a.Adopt(c)
	if err != nil || !m.Covers(2) || !m.Covers(3) {
		t.Errorf("Adopt: %v %v", m, err)
	}
}

func TestSaveLoad(t *testing.T) {
	dir := t.TempDir()
	p := Path(dir)
	if _, ok, err := Load(p); ok || err != nil {
		t.Fatalf("absent file: ok=%v err=%v", ok, err)
	}
	l, _ := List(nil).WithBound(2, tok(t, "a", 1))
	if err := Save(p, l); err != nil {
		t.Fatal(err)
	}
	got, ok, err := Load(p)
	if err != nil || !ok || len(got) != 1 || got[0] != l[0] {
		t.Fatalf("Load: %v %v %v", got, ok, err)
	}
	ents, _ := os.ReadDir(dir)
	if len(ents) != 1 {
		t.Errorf("temporary file left behind: %v", ents)
	}
	if err := os.WriteFile(p, []byte("garbage\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, ok, err := Load(p); !ok || got != nil || !errors.Is(err, ErrDamaged) {
		t.Errorf("damaged file: %v %v %v", got, ok, err)
	}
	if err := Save(filepath.Join(dir, "no", "such", FileName), l); err == nil {
		t.Errorf("Save into a missing directory succeeded")
	}
}

func FuzzUnmarshal(f *testing.F) {
	fuzzcorpus.Require(f, "")
	l, _ := List(nil).WithBound(2, Token{Member: "a", Epoch: 1})
	l, _ = l.WithPending(Token{Member: "b", Epoch: 2}, 2, 255)
	data, _ := l.Marshal()
	f.Add(data)
	f.Add([]byte(""))
	f.Add([]byte(header + "\nsum 00\n"))
	f.Fuzz(func(t *testing.T, in []byte) {
		got, err := Unmarshal(in)
		if err != nil {
			if got != nil || !errors.Is(err, ErrDamaged) {
				t.Fatalf("refusal with a list or a foreign error: %v %v", got, err)
			}
			return
		}
		out, err := got.Marshal()
		if err != nil {
			t.Fatalf("accepted list does not marshal: %v", err)
		}
		again, err := Unmarshal(out)
		if err != nil || len(again) != len(got) {
			t.Fatalf("round trip lost entries: %v", err)
		}
	})
}

func FuzzParseToken(f *testing.F) {
	fuzzcorpus.Require(f, "")
	f.Add("a/1/" + strings.Repeat("0", 32))
	f.Fuzz(func(t *testing.T, s string) {
		tk, err := ParseToken(s)
		if err == nil && tk.String() != s {
			t.Fatalf("accepted %q renders as %q", s, tk.String())
		}
	})
}
