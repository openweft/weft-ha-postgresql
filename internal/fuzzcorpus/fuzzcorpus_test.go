package fuzzcorpus

import (
	"fmt"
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
	<-ready
	other.Fuzz(nil) // another receiver's Fuzz is not this target's Fuzz
	fuzzcorpus.Require(f, "")
	<-ready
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

func run(f *testing.F) { f.Fuzz(func(t *testing.T, n int) {}); fuzzcorpus.Require(f, "") }

func gated(f *testing.F) {
	if testing.Short() {
		return
	}
	fuzzcorpus.Require(f, "")
}

// f.Fuzz in a branch that returns, before the check.
func FuzzFuzzInIf(f *testing.F) {
	if testing.Short() {
		f.Fuzz(func(t *testing.T, n int) {})
		return
	}
	fuzzcorpus.Require(f, "")
	f.Fuzz(func(t *testing.T, n int) {})
}

// A helper that fuzzes, placed before the check.
func FuzzRunHelper(f *testing.F) {
	run(f)
	fuzzcorpus.Require(f, "")
}

// A helper that returns before its check.
func FuzzEarlyReturnHelper(f *testing.F) {
	gated(f)
	f.Fuzz(func(t *testing.T, n int) {})
}

// The target itself returns before its check.
func FuzzEarlyReturnTarget(f *testing.F) {
	if testing.Short() {
		return
	}
	fuzzcorpus.Require(f, "")
	f.Fuzz(func(t *testing.T, n int) {})
}

// A goto is a way out of the straight line that reaches the check.
func FuzzGotoBeforeTheCheck(f *testing.F) {
	goto done
done:
	f.Add(1)
	fuzzcorpus.Require(f, "")
	f.Fuzz(func(t *testing.T, n int) {})
}

// A goto that names no f: it jumps over the check to the target, so only the
// goto rule (not the rule on naming f) refuses it.
func FuzzGotoOverTheCheck(f *testing.F) {
	goto done
	fuzzcorpus.Require(f, "")
done:
	f.Fuzz(func(t *testing.T, n int) {})
}

// The six ways to run the target before the check that review K found: each
// names f before the guard, and the rule is that no statement before it may.
type holder struct{ f *testing.F }

func run2(fn func(func(*testing.T, int))) {}
func runF(f **testing.F)                 {}
func runH(h holder)                      {}

func FuzzParenFuzz(f *testing.F) {
	(f).Fuzz(func(t *testing.T, n int) {})
	fuzzcorpus.Require(f, "")
}

func FuzzCopyThenFuzz(f *testing.F) {
	g := f
	g.Fuzz(func(t *testing.T, n int) {})
	fuzzcorpus.Require(f, "")
}

func FuzzMethodValue(f *testing.F) {
	fz := f.Fuzz
	fz(func(t *testing.T, n int) {})
	fuzzcorpus.Require(f, "")
}

func FuzzMethodValueArgument(f *testing.F) {
	run2(f.Fuzz)
	fuzzcorpus.Require(f, "")
}

func FuzzAddressArgument(f *testing.F) {
	runF(&f)
	fuzzcorpus.Require(f, "")
}

func FuzzLiteralField(f *testing.F) {
	runH(holder{f})
	fuzzcorpus.Require(f, "")
}

// Only the bare f.Helper() may name f before the guard: another no-argument
// method (Skip) is a use of the target, and the rule refuses it.
func FuzzOtherNoArgumentMethod(f *testing.F) {
	f.Skip()
	fuzzcorpus.Require(f, "")
}
`)
	got, err := Unguarded(dir)
	want := []string{"FuzzAddressArgument", "FuzzAfterFuzz", "FuzzCopyThenFuzz", "FuzzDeferred",
		"FuzzEarlyReturnHelper", "FuzzEarlyReturnTarget",
		"FuzzFuzzInIf", "FuzzGotoBeforeTheCheck", "FuzzGotoOverTheCheck", "FuzzHollowHelper", "FuzzInsideClosure",
		"FuzzLiteralField", "FuzzMethodOfThatName", "FuzzMethodValue", "FuzzMethodValueArgument",
		"FuzzNone", "FuzzOtherArgument", "FuzzOtherNoArgumentMethod", "FuzzParenFuzz", "FuzzRunHelper", "FuzzShadowedHelper",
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
	problems, per, err := audit(root)
	if err != nil {
		t.Fatal(err)
	}
	// Each package that carries fuzz targets must have been walked: a floor on
	// the total would stay green when the walk skipped one of them.
	for pkg, min := range map[string]int{"internal/postgres": 8, "internal/lineage": 2, "internal/dcs": 1} {
		if got := per[filepath.Join(root, pkg)]; got < min {
			t.Errorf("the walk saw %d fuzz targets in %s, want at least %d: it did not read the package", got, pkg, min)
		}
	}
	if _, total, err := Audit(root); err != nil || total < 11 {
		t.Fatalf("Audit saw %d fuzz targets (%v), want at least 11", total, err)
	}
	for _, p := range problems {
		t.Error(p)
	}
}

// fakeF is a *testing.F stand-in that records the failure Require raises.
type fakeF struct {
	name   string
	failed string
}

func (f *fakeF) Helper()      {}
func (f *fakeF) Name() string { return f.name }
func (f *fakeF) Fatalf(format string, args ...any) {
	f.failed = fmt.Sprintf(format, args...)
}

func TestRequireFailsWithoutACorpusAndNamesIt(t *testing.T) {
	root := t.TempDir()
	f := &fakeF{name: "FuzzX"}
	require(f, root)
	if !strings.Contains(f.failed, filepath.Join(root, "testdata", "fuzz", "FuzzX")) || !strings.Contains(f.failed, "f.Add seeds alone") {
		t.Fatalf("require on a missing corpus raised %q", f.failed)
	}
	dir := filepath.Join(root, "testdata", "fuzz", "FuzzX")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "seed"), []byte("go test fuzz v1\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	g := &fakeF{name: "FuzzX"}
	require(g, root)
	if g.failed != "" {
		t.Fatalf("require on a corpus raised %q", g.failed)
	}
	// An empty root is the working directory.
	t.Chdir(root)
	h := &fakeF{name: "FuzzX"}
	require(h, "")
	if h.failed != "" {
		t.Fatalf("require with an empty root raised %q", h.failed)
	}
	k := &fakeF{name: "FuzzOther"}
	require(k, "")
	if k.failed == "" {
		t.Fatal("require with an empty root found a corpus that is not there")
	}
}

// writeTests writes name->source files into a fresh directory.
func writeTests(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range files {
		src := "package p\n\n" + body
		if strings.HasPrefix(body, "//go:build") {
			src = body
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

const hdr = "import (\n\t\"testing\"\n\n\t\"" + "%s" + "\"\n)\n\n"

// A helper defined twice, or only under a build tag, can be hollow on another
// platform: the parser sees every file, the compiler one of them.
func TestUnguardedRefusesAHelperThatABuildConstraintCanLeaveOut(t *testing.T) {
	imp := strings.Replace(hdr, "%s", importPath, 1)
	target := imp + "func FuzzA(f *testing.F) {\n\tcorpusDir(f)\n\tf.Fuzz(func(t *testing.T, n int) {})\n}\n"
	real := imp + "func corpusDir(f *testing.F) { fuzzcorpus.Require(f, \"\") }\n"
	hollow := "import \"testing\"\n\nfunc corpusDir(f *testing.F) { f.Helper() }\n"
	for name, files := range map[string]map[string]string{
		"real under linux, hollow elsewhere": {
			"a_test.go": target, "real_test.go": "//go:build linux\n\npackage p\n\n" + real, "hollow_test.go": "//go:build !linux\n\npackage p\n\n" + hollow},
		"real under a tag only": {
			"a_test.go": target, "real_test.go": "//go:build linux\n\npackage p\n\n" + real},
		"real under a file-name suffix": {
			"a_test.go": target, "real_linux_test.go": real},
		"defined twice in one package": {
			"a_test.go": target, "real_test.go": real, "hollow_test.go": hollow},
	} {
		got, err := Unguarded(writeTests(t, files))
		if err != nil && !strings.Contains(err.Error(), "redeclared") {
			// a duplicate is a parse-level concern of the compiler, not of ParseDir
			t.Fatalf("%s: %v", name, err)
		}
		if len(got) != 1 || got[0] != "FuzzA" {
			t.Errorf("%s: Unguarded = %v, want FuzzA refused", name, got)
		}
	}
	// The same helper, defined once and unconstrained, in another file, is accepted.
	got, err := Unguarded(writeTests(t, map[string]string{"a_test.go": target, "real_test.go": real}))
	if err != nil || len(got) != 0 {
		t.Fatalf("a helper in its own unconstrained file = %v, %v; want accepted", got, err)
	}
}

func TestConstrainedReadsTagsSuffixesAndMissingFiles(t *testing.T) {
	dir := writeTests(t, map[string]string{
		"plain_test.go":     "func A() {}\n",
		"tagged_test.go":    "//go:build linux\n\npackage p\n",
		"x_windows_test.go": "func B() {}\n",
	})
	for name, want := range map[string]bool{"plain_test.go": false, "tagged_test.go": true, "x_windows_test.go": true, "absent_test.go": true} {
		if got := constrained(filepath.Join(dir, name)); got != want {
			t.Errorf("constrained(%s) = %v, want %v", name, got, want)
		}
	}
}
