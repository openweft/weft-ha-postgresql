package fuzzcorpus

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestCheckRefusesWhatIsNotACorpus(t *testing.T) {
	root := t.TempDir()
	empty := filepath.Join(root, "empty")
	onlyDir := filepath.Join(root, "onlydir")
	file := filepath.Join(root, "file")
	good := filepath.Join(root, "good")
	for _, d := range []string{empty, filepath.Join(onlyDir, "sub"), good} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(good, "e"), []byte("go test fuzz v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, c := range map[string]struct{ dir, reason string }{
		"missing":             {filepath.Join(root, "nope"), "no such file"},
		"empty":               {empty, "holds no entry"},
		"only a subdirectory": {onlyDir, "holds no entry"},
		"a file":              {file, "not a directory"},
	} {
		if err := Check(c.dir); err == nil || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%s: %v; want a refusal saying %q", name, err, c.reason)
		}
	}
	if err := Check(good); err != nil {
		t.Errorf("a corpus with one entry: %v", err)
	}
}

func TestCheckNamesTheUnreadableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any directory")
	}
	locked := filepath.Join(t.TempDir(), "locked")
	if err := os.Mkdir(locked, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(locked, "e"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
	if err := Check(locked); err == nil || strings.Contains(err.Error(), "holds no entry") {
		t.Errorf("an unreadable directory: %v; want the read error itself", err)
	}
}

// fixture writes one test file into a fresh directory and returns it. The file
// imports this package under its real path.
func fixture(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	src := "package p\n\nimport (\n\t\"testing\"\n\n\t\"" + importPath + "\"\n)\n\n" + body
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestUnguardedAcceptsTheTwoRealShapes(t *testing.T) {
	dir := fixture(t, `
func corpusDir(f *testing.F) {
	f.Helper()
	fuzzcorpus.Require(f, ".")
}

func FuzzDirect(f *testing.F) {
	fuzzcorpus.Require(f, "")
	f.Add(1)
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzHelper(f *testing.F) {
	corpusDir(f)
	f.Fuzz(func(t *testing.T, n int) {})
}
`)
	got, err := Unguarded(dir)
	if err != nil || len(got) != 0 {
		t.Fatalf("Unguarded = %v, %v; want none", got, err)
	}
}

// Each decoy mentions the guard by name and guards nothing.
func TestUnguardedRefusesEveryDecoy(t *testing.T) {
	dir := fixture(t, `
type decoy struct{}

func (decoy) Require() {}

func corpusDir(f *testing.F) { f.Helper() }

func realHelper(f *testing.F) { fuzzcorpus.Require(f, "") }

func FuzzNone(f *testing.F) { f.Add(1) }

func FuzzUnderIf(f *testing.F) {
	if false {
		fuzzcorpus.Require(f, "")
	}
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzMethodOfThatName(f *testing.F) {
	decoy{}.Require()
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzInsideClosure(f *testing.F) {
	f.Fuzz(func(t *testing.T, n int) { fuzzcorpus.Require(f, "") })
}

func FuzzAfterFuzz(f *testing.F) {
	f.Fuzz(func(t *testing.T, n int) {})
	fuzzcorpus.Require(f, "")
}

func FuzzHollowHelper(f *testing.F) {
	corpusDir(f)
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzOtherArgument(f *testing.F) {
	var g *testing.F
	fuzzcorpus.Require(g, "")
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzShadowedPackage(f *testing.F) {
	fuzzcorpus := decoy{}
	fuzzcorpus.Require()
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzShadowedHelper(f *testing.F) {
	realHelper := func(*testing.F) {}
	realHelper(f)
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzDeferred(f *testing.F) {
	defer fuzzcorpus.Require(f, "")
	f.Fuzz(func(t *testing.T, n int) {})
}

func FuzzGuardedForReal(f *testing.F) {
	realHelper(f)
	f.Fuzz(func(t *testing.T, n int) {})
}
`)
	got, err := Unguarded(dir)
	want := []string{"FuzzAfterFuzz", "FuzzDeferred", "FuzzHollowHelper", "FuzzInsideClosure",
		"FuzzMethodOfThatName", "FuzzNone", "FuzzOtherArgument", "FuzzShadowedHelper",
		"FuzzShadowedPackage", "FuzzUnderIf"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("Unguarded = %v, %v\nwant            %v", got, err, want)
	}
}

func TestUnguardedRefusesAnImportOfAnotherPackage(t *testing.T) {
	dir := t.TempDir()
	src := "package p\n\nimport (\n\t\"testing\"\n\n\t\"example.com/other/fuzzcorpus\"\n)\n\n" +
		"func FuzzA(f *testing.F) { fuzzcorpus.Require(f, \"\") }\n"
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := Unguarded(dir)
	if err != nil || len(got) != 1 || got[0] != "FuzzA" {
		t.Fatalf("Unguarded = %v, %v; want FuzzA", got, err)
	}
}

func TestUnguardedRefusesASourceItCannotParse(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte("package p\nfunc FuzzA( {"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := Unguarded(dir); err == nil {
		t.Fatalf("Unguarded = %v, nil; want the parse error", got)
	}
}

func TestOrphansNamesACorpusWithNoTarget(t *testing.T) {
	dir := fixture(t, "func FuzzKept(f *testing.F) { fuzzcorpus.Require(f, \"\") }\n")
	for _, n := range []string{"FuzzKept", "FuzzRenamedAway"} {
		if err := os.MkdirAll(filepath.Join(dir, "testdata", "fuzz", n), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	got, err := Orphans(dir)
	if err != nil || len(got) != 1 || got[0] != "FuzzRenamedAway" {
		t.Fatalf("Orphans = %v, %v; want FuzzRenamedAway", got, err)
	}
	if got, err := Orphans(t.TempDir()); err != nil || len(got) != 0 {
		t.Fatalf("a directory with no corpus: %v, %v", got, err)
	}
	if _, err := Orphans(filepath.Join(dir, "nope")); err == nil {
		t.Fatal("a missing directory was read as clean")
	}
}

func TestAuditWalksTheTreeAndSkipsVendor(t *testing.T) {
	root := t.TempDir()
	put := func(rel, body string) {
		t.Helper()
		p := filepath.Join(root, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	head := "package p\n\nimport (\n\t\"testing\"\n\n\t\"" + importPath + "\"\n)\n\n"
	put("a/b/x_test.go", head+"func FuzzDeep(f *testing.F) { f.Add(1) }\n")
	put("a/ok_test.go", head+"func FuzzOK(f *testing.F) { fuzzcorpus.Require(f, \"\") }\n")
	put("a/testdata/fuzz/FuzzGone/e", "x")
	put("vendor/v/x_test.go", head+"func FuzzVendored(f *testing.F) {}\n")
	problems, targets, err := Audit(root)
	if err != nil || targets != 2 || len(problems) != 2 {
		t.Fatalf("Audit = %v, %d, %v; want 2 targets and 2 problems", problems, targets, err)
	}
	if !strings.Contains(problems[0], "FuzzDeep") && !strings.Contains(problems[1], "FuzzDeep") {
		t.Errorf("the nested target is not named: %v", problems)
	}
	if !strings.Contains(problems[0]+problems[1], "FuzzGone") {
		t.Errorf("the orphan corpus is not named: %v", problems)
	}
}

func TestOrphansRefusesACorpusRootThatIsNotADirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "testdata"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "testdata", "fuzz"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := Orphans(dir); err == nil {
		t.Fatalf("Orphans = %v, nil; want the read error, not a clean answer", got)
	}
}

func TestAuditRefusesWhatItCannotRead(t *testing.T) {
	if _, _, err := Audit(filepath.Join(t.TempDir(), "nope")); err == nil {
		t.Error("a root that does not exist was read as clean")
	}
	unparsable := t.TempDir()
	if err := os.WriteFile(filepath.Join(unparsable, "x_test.go"), []byte("package p\nfunc FuzzA( {"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Audit(unparsable); err == nil {
		t.Error("a test file that does not parse was read as clean")
	}
	badCorpus := t.TempDir()
	if err := os.MkdirAll(filepath.Join(badCorpus, "testdata"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(badCorpus, "testdata", "fuzz"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := Audit(badCorpus); err == nil {
		t.Error("a corpus root that is a file was read as clean")
	}
}

// An import that cannot be called by name, and a target whose parameter is not a
// *testing.F, guard nothing.
func TestUnguardedRefusesABlankOrDotImportAndAForeignParameter(t *testing.T) {
	for name, src := range map[string]string{
		"blank import": "package p\n\nimport (\n\t\"testing\"\n\n\t_ \"" + importPath + "\"\n)\n\n" +
			"func FuzzA(f *testing.F) {\n\t_.Require(f, \"\")\n}\n",
		"dot import": "package p\n\nimport (\n\t\"testing\"\n\n\t. \"" + importPath + "\"\n)\n\n" +
			"func FuzzA(f *testing.F) {\n\tRequire(f, \"\")\n}\n",
		"parameter is a *testing.T": "package p\n\nimport (\n\t\"testing\"\n\n\t\"" + importPath + "\"\n)\n\n" +
			"func FuzzA(f *testing.T) {\n\tfuzzcorpus.Require(f, \"\")\n}\n",
	} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
		got, err := Unguarded(dir)
		if err != nil || len(got) != 1 || got[0] != "FuzzA" {
			t.Errorf("%s: Unguarded = %v, %v; want FuzzA", name, got, err)
		}
	}
}

// TestEveryFuzzTargetOfTheModuleChecksItsCorpus is the enumeration: it walks the
// whole module, so a new package with a fuzz target, or a corpus left behind by a
// renamed target, fails here without anyone remembering to list it.
func TestEveryFuzzTargetOfTheModuleChecksItsCorpus(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("the module root is not two levels up: %v", err)
	}
	problems, targets, err := Audit(root)
	if err != nil {
		t.Fatal(err)
	}
	if targets < 10 {
		t.Fatalf("the walk saw %d fuzz targets; the module has more, so it did not read them all", targets)
	}
	for _, p := range problems {
		t.Error(p)
	}
}
