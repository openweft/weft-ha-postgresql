package lineage

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// These tests hold each refusal of the package by an assertion on its own
// outcome: removing the guard must change a result they compare.

var errBoom = errors.New("boom")

type failReader struct{}

func (failReader) Read([]byte) (int, error) { return 0, errBoom }

func seal(body string) []byte {
	sum := sha256.Sum256([]byte(body))
	return []byte(body + "sum " + hex.EncodeToString(sum[:]) + "\n")
}

func bound(t *testing.T, tli uint32) Entry {
	t.Helper()
	return Entry{TLI: tli, Token: tok(t, "n", 1)}
}

func pend(t *testing.T, parent uint32) Entry {
	t.Helper()
	return Entry{Pending: true, Parent: parent, P: 16, Token: tok(t, "n", 1)}
}

func TestNewTokenRefusals(t *testing.T) {
	for _, m := range []string{"", "a/b", "a b", strings.Repeat("m", maxMember+1)} {
		if _, err := NewToken(m, 1); !errors.Is(err, ErrDamaged) {
			t.Errorf("NewToken(%q) = %v, want ErrDamaged", m, err)
		}
	}
	if _, err := NewToken(strings.Repeat("m", maxMember), 1); err != nil {
		t.Errorf("a member of the maximal length is refused: %v", err)
	}
	old := randSource
	randSource = failReader{}
	defer func() { randSource = old }()
	if _, err := NewToken("a", 1); !errors.Is(err, errBoom) {
		t.Errorf("NewToken with a failing generator = %v, want the generator's error", err)
	}
}

func TestParseTokenRefusesMissingSeparators(t *testing.T) {
	n := strings.Repeat("0", 32)
	for _, s := range []string{"a", "a/1", "a/1/", "a//" + n, "a/1/" + n + "/x", "a/x/" + n, "a/-1/" + n} {
		if _, err := ParseToken(s); !errors.Is(err, ErrDamaged) {
			t.Errorf("ParseToken(%q) = %v, want ErrDamaged", s, err)
		}
	}
	got, err := ParseToken("a/0/" + n)
	if err != nil || got.Member != "a" || got.Epoch != 0 {
		t.Errorf("epoch 0 is a valid epoch: %v %v", got, err)
	}
}

func TestValidateRefusals(t *testing.T) {
	long := make(List, 0, MaxEntries+1)
	for i := 0; i <= MaxEntries; i++ {
		long = append(long, Entry{TLI: uint32(i + 2), Token: tok(t, "n", 1)})
	}
	bad := Token{Member: "a/b"}
	cases := map[string]List{
		"too many entries":          long,
		"bad member in a bound":     {{TLI: 2, Token: bad}},
		"bad member in a pending":   {{Pending: true, Parent: 1, Token: bad}},
		"pending not last":          {pend(t, 1), bound(t, 2)},
		"two pending":               {pend(t, 1), pend(t, 1)},
		"pending without parent":    {pend(t, 0)},
		"pending parent below last": {bound(t, 5), pend(t, 3)},
		"timeline below two":        {bound(t, 1)},
		"timeline zero":             {bound(t, 0)},
		"timeline repeated":         {bound(t, 3), bound(t, 3)},
		"timeline descending":       {bound(t, 4), bound(t, 3)},
	}
	for name, l := range cases {
		if _, err := l.Marshal(); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: Marshal = %v, want ErrDamaged", name, err)
		}
	}
	ok := map[string]List{
		"the entry limit":                 long[:MaxEntries],
		"pending parent equal to last":    {bound(t, 3), pend(t, 3)},
		"timeline two":                    {bound(t, 2)},
		"a member of the maximal length":  {{TLI: 2, Token: Token{Member: strings.Repeat("m", maxMember)}}},
		"a pending alone with parent one": {pend(t, 1)},
	}
	for name, l := range ok {
		if _, err := l.Marshal(); err != nil {
			t.Errorf("%s: Marshal = %v, want nil", name, err)
		}
	}
}

func TestTransitionsRefuseWhatValidateRefuses(t *testing.T) {
	if _, err := (List{pend(t, 1)}).WithPending(tok(t, "n", 2), 1, 1); err == nil || !strings.Contains(err.Error(), "already") {
		t.Errorf("WithPending with a pending entry already present = %v, want the refusal naming it", err)
	}
	if _, err := (List{bound(t, 2)}).WithPending(tok(t, "n", 2), 0, 1); !errors.Is(err, ErrDamaged) {
		t.Errorf("WithPending with parent 0 = %v, want ErrDamaged", err)
	}
	if _, err := (List{bound(t, 2)}).Bind(3); err == nil || !strings.Contains(err.Error(), "no pending") {
		t.Errorf("Bind without a pending entry = %v", err)
	}
	// A list built by hand with a bound above the pending parent: the bind
	// result is out of order and validate refuses it.
	if _, err := (List{bound(t, 5), pend(t, 3)}).Bind(4); !errors.Is(err, ErrDamaged) {
		t.Errorf("Bind into an out-of-order list = %v, want ErrDamaged", err)
	}
	if _, err := (List{pend(t, 3)}).WithBound(5, tok(t, "n", 1)); !errors.Is(err, ErrDamaged) {
		t.Errorf("WithBound above the pending parent = %v, want ErrDamaged", err)
	}
	if _, err := (List{}).WithBound(1, tok(t, "n", 1)); !errors.Is(err, ErrDamaged) {
		t.Errorf("WithBound(1) = %v, want ErrDamaged", err)
	}
}

func TestMarshalRefusesAListOverTheByteLimit(t *testing.T) {
	l := make(List, 0, MaxEntries)
	for i := 0; i < MaxEntries; i++ {
		l = append(l, Entry{TLI: uint32(i + 2), Token: Token{Member: strings.Repeat("m", maxMember)}})
	}
	if _, err := l.Marshal(); !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "bytes") {
		t.Errorf("Marshal of an oversized list = %v, want ErrDamaged for its size", err)
	}
}

func TestUnmarshalRefusals(t *testing.T) {
	good, err := (List{bound(t, 2)}).Marshal()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Unmarshal(good); err != nil {
		t.Fatalf("a good list is refused: %v", err)
	}
	tk := tok(t, "n", 1).String()
	h := header + "\n"
	flipped := append([]byte(nil), good...)
	flipped[len(flipped)-2] ^= 1
	cases := map[string][]byte{
		"over the byte limit":          []byte(strings.Repeat("a", MaxBytes+1)),
		"no final newline":             good[:len(good)-1],
		"empty":                        nil,
		"header only":                  []byte(h),
		"wrong header":                 seal("weft-lineage 2\n"),
		"no checksum line":             []byte(h + "bound 2 " + tk + "\n"),
		"wrong checksum":               flipped,
		"bound number not a number":    seal(h + "bound x " + tk + "\n"),
		"bound number with zero":       seal(h + "bound 02 " + tk + "\n"),
		"bound number over 32 bits":    seal(h + "bound 4294967296 " + tk + "\n"),
		"bound token damaged":          seal(h + "bound 2 nope\n"),
		"pending parent not a number":  seal(h + "pending x 10 " + tk + "\n"),
		"pending position not hex":     seal(h + "pending 1 zz " + tk + "\n"),
		"pending position with zero":   seal(h + "pending 1 010 " + tk + "\n"),
		"pending token damaged":        seal(h + "pending 1 10 nope\n"),
		"unknown line":                 seal(h + "other 1 2\n"),
		"bound with a pending shape":   seal(h + "bound 2 10 " + tk + "\n"),
		"invariant broken":             seal(h + "bound 3 " + tk + "\nbound 2 " + tk + "\n"),
		"pending then bound":           seal(h + "pending 1 10 " + tk + "\nbound 2 " + tk + "\n"),
		"extra byte after the sum":     append(append([]byte(nil), good...), '\n'),
		"checksum not over the header": []byte(h + "sum " + hex.EncodeToString(make([]byte, 32)) + "\n"),
	}
	// Several refusals are doubled one layer down (a zero value fails the
	// invariants anyway), so the cause each one names is asserted too.
	cause := map[string]string{
		"no final newline":            "newline",
		"no checksum line":            "no checksum",
		"wrong checksum":              "checksum",
		"bound number not a number":   `number "x"`,
		"bound token damaged":         "epoch",
		"pending parent not a number": `number "x"`,
		"pending position not hex":    "position",
		"pending token damaged":       "epoch",
	}
	for name, data := range cases {
		l, err := Unmarshal(data)
		if !errors.Is(err, ErrDamaged) || l != nil {
			t.Errorf("%s: Unmarshal = %v, %v, want nil and ErrDamaged", name, l, err)
			continue
		}
		if want, ok := cause[name]; ok && !strings.Contains(err.Error(), want) {
			t.Errorf("%s: Unmarshal = %v, want the cause %q", name, err, want)
		}
	}
	// A list that is valid in every respect but its size: only the byte limit
	// refuses it, before the input is copied.
	var big strings.Builder
	big.WriteString(h)
	long := Token{Member: strings.Repeat("m", maxMember)}.String()
	for i := 0; i < MaxEntries; i++ {
		fmt.Fprintf(&big, "bound %d %s\n", i+2, long)
	}
	oversized := seal(big.String())
	if len(oversized) <= MaxBytes {
		t.Fatalf("the oversized list is %d bytes, not over the limit", len(oversized))
	}
	if _, err := Unmarshal(oversized); !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "bytes") {
		t.Errorf("an oversized valid list: Unmarshal = %v, want ErrDamaged for its size", err)
	}
	var body strings.Builder
	body.WriteString(h)
	for i := 0; i <= MaxEntries; i++ {
		fmt.Fprintf(&body, "bound %d %s\n", i+2, tk)
	}
	if _, err := Unmarshal(seal(body.String())); !errors.Is(err, ErrDamaged) {
		t.Errorf("too many entries: Unmarshal = %v, want ErrDamaged", err)
	}
}

func TestLoadDistinguishesAbsentFromUnreadable(t *testing.T) {
	dir := t.TempDir()
	if l, ok, err := Load(filepath.Join(dir, "absent")); l != nil || ok || err != nil {
		t.Errorf("an absent file = %v %v %v, want nil false nil", l, ok, err)
	}
	if runtime.GOOS == "windows" {
		t.Skip("the next cases name POSIX errors")
	}
	file := filepath.Join(dir, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := Load(filepath.Join(file, "inside")); ok || err == nil || errors.Is(err, ErrDamaged) || strings.HasPrefix(err.Error(), "lineage: read ") {
		t.Errorf("a path under a file = ok %v err %v, want an open error", ok, err)
	}
	_, ok, err := Load(dir)
	if ok || err == nil || errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "read") {
		t.Errorf("a directory = ok %v err %v, want a read error", ok, err)
	}
	if err := os.WriteFile(file, []byte("junk\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if l, ok, err := Load(file); l != nil || !ok || !errors.Is(err, ErrDamaged) {
		t.Errorf("a damaged file = %v %v %v, want nil true ErrDamaged", l, ok, err)
	}
}

func leftovers(t *testing.T, dir string) []string {
	t.Helper()
	es, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range es {
		out = append(out, e.Name())
	}
	return out
}

func TestSaveFailuresAreReturnedAndLeaveNothing(t *testing.T) {
	good := List{bound(t, 2)}
	restore := func() func() {
		o, f, s, c, r := randSource, fsOpenFile, fsSync, fsClose, fsRename
		return func() { randSource, fsOpenFile, fsSync, fsClose, fsRename = o, f, s, c, r }
	}
	t.Run("invalid list", func(t *testing.T) {
		dir := t.TempDir()
		if err := Save(filepath.Join(dir, FileName), List{bound(t, 1)}); !errors.Is(err, ErrDamaged) {
			t.Errorf("Save of an invalid list = %v, want ErrDamaged", err)
		}
		if got := leftovers(t, dir); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
	t.Run("missing directory", func(t *testing.T) {
		if err := Save(filepath.Join(t.TempDir(), "no", FileName), good); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Save into a missing directory = %v, want not-exist", err)
		}
	})
	t.Run("name generator", func(t *testing.T) {
		defer restore()()
		randSource = failReader{}
		dir := t.TempDir()
		if err := Save(filepath.Join(dir, FileName), good); !errors.Is(err, errBoom) {
			t.Errorf("Save = %v, want the generator's error", err)
		}
	})
	t.Run("write", func(t *testing.T) {
		defer restore()()
		real := os.OpenFile
		fsOpenFile = func(name string, flag int, perm fs.FileMode) (*os.File, error) {
			return real(name, os.O_RDONLY|os.O_CREATE|os.O_EXCL, perm) // a write to it fails
		}
		dir := t.TempDir()
		if err := Save(filepath.Join(dir, FileName), good); err == nil {
			t.Error("Save with a file that cannot be written returned nil")
		}
		if got := leftovers(t, dir); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
	t.Run("sync", func(t *testing.T) {
		defer restore()()
		fsSync = func(*os.File) error { return errBoom }
		dir := t.TempDir()
		if err := Save(filepath.Join(dir, FileName), good); !errors.Is(err, errBoom) {
			t.Errorf("Save = %v, want the sync error", err)
		}
		if got := leftovers(t, dir); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
	t.Run("close", func(t *testing.T) {
		defer restore()()
		fsClose = func(f *os.File) error { _ = f.Close(); return errBoom }
		dir := t.TempDir()
		if err := Save(filepath.Join(dir, FileName), good); !errors.Is(err, errBoom) {
			t.Errorf("Save = %v, want the close error", err)
		}
		if got := leftovers(t, dir); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
	t.Run("rename", func(t *testing.T) {
		defer restore()()
		fsRename = func(string, string) error { return errBoom }
		dir := t.TempDir()
		if err := Save(filepath.Join(dir, FileName), good); !errors.Is(err, errBoom) {
			t.Errorf("Save = %v, want the rename error", err)
		}
		if got := leftovers(t, dir); len(got) != 0 {
			t.Errorf("left %v", got)
		}
	})
	t.Run("open directory", func(t *testing.T) {
		defer restore()()
		dir := t.TempDir()
		real := os.OpenFile
		fsOpenFile = func(name string, flag int, perm fs.FileMode) (*os.File, error) {
			if name == dir {
				return nil, errBoom
			}
			return real(name, flag, perm)
		}
		if err := Save(filepath.Join(dir, FileName), good); !errors.Is(err, errBoom) {
			t.Errorf("Save = %v, want the directory open error", err)
		}
	})
	t.Run("sync directory", func(t *testing.T) {
		defer restore()()
		calls := 0
		fsSync = func(f *os.File) error {
			calls++
			if calls == 2 {
				return errBoom
			}
			return f.Sync()
		}
		dir := t.TempDir()
		err := Save(filepath.Join(dir, FileName), good)
		if !errors.Is(err, errBoom) || !strings.Contains(err.Error(), "sync directory") {
			t.Errorf("Save = %v, want the directory sync error", err)
		}
	})
}
