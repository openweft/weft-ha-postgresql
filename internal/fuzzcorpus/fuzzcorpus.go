// Package fuzzcorpus makes a missing seed corpus loud. The testing package reads
// testdata/fuzz/<Target> relative to the working directory and treats a missing
// directory as an empty one, so a renamed directory, or a test that moved the
// process elsewhere, leaves a fuzz target running only its f.Add seeds, green
// and silent. It is used from tests only.
package fuzzcorpus

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Check returns an error unless dir exists, is a directory and holds at least
// one regular file.
func Check(dir string) error {
	fi, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("seed corpus %s: %w", dir, err)
	}
	if !fi.IsDir() {
		return fmt.Errorf("seed corpus %s is not a directory", dir)
	}
	es, err := os.ReadDir(dir)
	if err != nil {
		return fmt.Errorf("seed corpus %s: %w", dir, err)
	}
	for _, e := range es {
		if e.Type().IsRegular() {
			return nil
		}
	}
	return fmt.Errorf("seed corpus %s holds no entry", dir)
}

// Require fails the fuzz target f unless root/testdata/fuzz/<f.Name()> is a
// directory with at least one entry. An empty root means the working directory.
func Require(f *testing.F, root string) {
	f.Helper()
	if root == "" {
		root = "."
	}
	if err := Check(filepath.Join(root, "testdata", "fuzz", f.Name())); err != nil {
		f.Fatalf("%v: the target would run on its f.Add seeds alone", err)
	}
}

// Unguarded lists the Fuzz* functions of the *_test.go files in dir whose body
// does not call a function named guard.
func Unguarded(dir, guard string) ([]string, error) {
	fset := token.NewFileSet()
	pkgs, err := parser.ParseDir(fset, dir, func(fi os.FileInfo) bool {
		return strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		return nil, err
	}
	var out []string
	for _, p := range pkgs {
		for _, file := range p.Files {
			for _, d := range file.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil || fd.Body == nil || !strings.HasPrefix(fd.Name.Name, "Fuzz") {
					continue
				}
				called := false
				ast.Inspect(fd.Body, func(n ast.Node) bool {
					if c, ok := n.(*ast.CallExpr); ok {
						switch fn := c.Fun.(type) {
						case *ast.Ident:
							called = called || fn.Name == guard
						case *ast.SelectorExpr:
							called = called || fn.Sel.Name == guard
						}
					}
					return !called
				})
				if !called {
					out = append(out, fd.Name.Name)
				}
			}
		}
	}
	return out, nil
}
