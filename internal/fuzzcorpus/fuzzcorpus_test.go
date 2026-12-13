package fuzzcorpus

import (
	"os"
	"path/filepath"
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
