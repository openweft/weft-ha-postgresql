package fuzzcorpus

import (
	"os"
	"path/filepath"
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
	for name, dir := range map[string]string{
		"missing": filepath.Join(root, "nope"), "empty": empty, "only a subdirectory": onlyDir, "a file": file,
	} {
		if err := Check(dir); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	if err := Check(good); err != nil {
		t.Errorf("a corpus with one entry: %v", err)
	}
}

func TestCheckNamesTheReasonItRefuses(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Check(file); err == nil || !strings.Contains(err.Error(), "is not a directory") {
		t.Errorf("a file: %v; want an \"is not a directory\" refusal", err)
	}
	if err := Check(filepath.Join(root, "nope")); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Errorf("a missing directory: %v; want the stat error", err)
	}
	empty := filepath.Join(root, "empty")
	if err := os.Mkdir(empty, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := Check(empty); err == nil || !strings.Contains(err.Error(), "holds no entry") {
		t.Errorf("an empty directory: %v; want a \"holds no entry\" refusal", err)
	}
	if os.Geteuid() == 0 {
		t.Skip("root reads any directory")
	}
	locked := filepath.Join(root, "locked")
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

func TestUnguardedRefusesASourceItCannotParse(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte("package p\nfunc FuzzA( {"), 0o600); err != nil {
		t.Fatal(err)
	}
	if got, err := Unguarded(dir, "corpusDir"); err == nil {
		t.Fatalf("Unguarded = %v, nil; want the parse error", got)
	}
}

func TestUnguardedNamesTheTargetsThatSkipTheGuard(t *testing.T) {
	dir := t.TempDir()
	src := "package p\nimport \"testing\"\n" +
		"func FuzzA(f *testing.F) { corpusDir(f) }\n" +
		"func FuzzB(f *testing.F) { f.Add(1) }\n" +
		"func FuzzC(f *testing.F) { fuzzcorpus.Require(f, \"\") }\n" +
		"func helper(f *testing.F) {}\n"
	if err := os.WriteFile(filepath.Join(dir, "x_test.go"), []byte(src), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := Unguarded(dir, "corpusDir")
	if err != nil || len(got) != 2 || got[0] != "FuzzB" || got[1] != "FuzzC" {
		t.Fatalf("Unguarded = %v, %v; want FuzzB and FuzzC", got, err)
	}
	got, err = Unguarded(dir, "Require")
	if err != nil || len(got) != 2 || got[0] != "FuzzA" || got[1] != "FuzzB" {
		t.Fatalf("Unguarded(Require) = %v, %v; want FuzzA and FuzzB", got, err)
	}
}
