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
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
)

// importPath is the import path of this package, read from the compiler rather
// than typed, so a rename cannot leave the audit looking for the old name.
var importPath = reflect.TypeOf(marker{}).PkgPath()

type marker struct{}

// Check returns an error unless dir exists, is a directory and holds at least
// one regular file.
func Check(dir string) error {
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

// Unguarded lists the Fuzz* functions of the *_test.go files in dir that do not
// check their corpus. A target is guarded when, as a top-level statement of its
// body and before its f.Fuzz call, it calls with its own *testing.F either
// Require of this package (reached through this package's import in that file,
// not through a local variable of the same name), or a function of the package
// whose own body does exactly that. A call under an if, in a closure, on a value
// that merely has a method of that name, or after f.Fuzz, guards nothing.
func Unguarded(dir string) ([]string, error) {
	pkgs, err := parseTests(dir)
	if err != nil {
		return nil, err
	}
	return unguarded(pkgs), nil
}

func unguarded(pkgs map[string]*ast.Package) []string {
	var out []string
	for _, p := range pkgs {
		helpers := map[string]bool{}
		for _, file := range p.Files {
			qual := qualifier(file)
			for _, d := range file.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil || fd.Body == nil || strings.HasPrefix(fd.Name.Name, "Fuzz") {
					continue
				}
				if param := fuzzParam(fd); param != "" && guardIndex(fd.Body.List, param, qual, nil) >= 0 {
					helpers[fd.Name.Name] = true
				}
			}
		}
		for _, file := range p.Files {
			qual := qualifier(file)
			for _, d := range file.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil || fd.Body == nil || !strings.HasPrefix(fd.Name.Name, "Fuzz") {
					continue
				}
				param := fuzzParam(fd)
				gi := guardIndex(fd.Body.List, param, qual, helpers)
				if param == "" || gi < 0 || gi > fuzzIndex(fd.Body.List, param) {
					out = append(out, fd.Name.Name)
				}
			}
		}
	}
	sort.Strings(out)
	return out
}

// Orphans lists the testdata/fuzz/<name> directories of dir that no Fuzz*
// function of its test files carries the name of: a renamed target leaves its
// corpus behind, running nothing.
func Orphans(dir string) ([]string, error) {
	pkgs, err := parseTests(dir)
	if err != nil {
		return nil, err
	}
	return orphans(dir, pkgs)
}

func orphans(dir string, pkgs map[string]*ast.Package) ([]string, error) {
	targets := map[string]bool{}
	for _, p := range pkgs {
		for _, file := range p.Files {
			for _, d := range file.Decls {
				if fd, ok := d.(*ast.FuncDecl); ok && fd.Recv == nil && strings.HasPrefix(fd.Name.Name, "Fuzz") {
					targets[fd.Name.Name] = true
				}
			}
		}
	}
	es, err := os.ReadDir(filepath.Join(dir, "testdata", "fuzz"))
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var out []string
	for _, e := range es {
		if !targets[e.Name()] {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// Audit walks the Go module rooted at root (not a list of packages written by
// hand, so a new fuzz target in a new package is found) and returns one line per
// problem: a Fuzz target that does not check its corpus, or a corpus directory
// no target carries the name of. It also returns how many fuzz targets it saw,
// so a walk that found nothing can be told from a clean one.
func Audit(root string) (problems []string, targets int, err error) {
	err = filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
		if werr != nil {
			return werr
		}
		if !d.IsDir() {
			return nil
		}
		switch n := d.Name(); {
		case p != root && (n == "vendor" || n == "testdata" || strings.HasPrefix(n, ".")):
			return filepath.SkipDir
		}
		pkgs, perr := parseTests(p)
		if perr != nil {
			return perr
		}
		for _, pk := range pkgs {
			for _, file := range pk.Files {
				for _, dd := range file.Decls {
					if fd, ok := dd.(*ast.FuncDecl); ok && fd.Recv == nil && strings.HasPrefix(fd.Name.Name, "Fuzz") {
						targets++
					}
				}
			}
		}
		for _, b := range unguarded(pkgs) {
			problems = append(problems, fmt.Sprintf("%s: %s does not check its corpus", p, b))
		}
		orph, oerr := orphans(p, pkgs)
		if oerr != nil {
			return oerr
		}
		for _, o := range orph {
			problems = append(problems, fmt.Sprintf("%s: testdata/fuzz/%s belongs to no Fuzz target", p, o))
		}
		return nil
	})
	return problems, targets, err
}

func parseTests(dir string) (map[string]*ast.Package, error) {
	fset := token.NewFileSet()
	return parser.ParseDir(fset, dir, func(fi os.FileInfo) bool {
		return strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
}

// qualifier returns the name this file imports the package under, or "" if it
// does not (or imports it for side effects or as ".").
func qualifier(file *ast.File) string {
	for _, imp := range file.Imports {
		if strings.Trim(imp.Path.Value, "\"`") != importPath {
			continue
		}
		if imp.Name == nil {
			return path.Base(importPath)
		}
		if imp.Name.Name == "_" || imp.Name.Name == "." {
			return ""
		}
		return imp.Name.Name
	}
	return ""
}

// fuzzParam returns the name of fd's *testing.F parameter, or "".
func fuzzParam(fd *ast.FuncDecl) string {
	ps := fd.Type.Params.List
	if len(ps) == 0 || len(ps[0].Names) != 1 {
		return ""
	}
	star, ok := ps[0].Type.(*ast.StarExpr)
	if !ok {
		return ""
	}
	sel, ok := star.X.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "F" {
		return ""
	}
	return ps[0].Names[0].Name
}

// fuzzIndex is the index of the top-level `param.Fuzz(...)` statement, or the
// length of the list when there is none.
func fuzzIndex(stmts []ast.Stmt, param string) int {
	for i, s := range stmts {
		es, ok := s.(*ast.ExprStmt)
		if !ok {
			continue
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok {
			continue
		}
		if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "Fuzz" {
			if id, ok := sel.X.(*ast.Ident); ok && id.Name == param {
				return i
			}
		}
	}
	return len(stmts)
}

// guardIndex is the index of the first top-level statement that is a call of
// Require (through qual) or of one of helpers, with param as its first argument;
// -1 if there is none.
func guardIndex(stmts []ast.Stmt, param, qual string, helpers map[string]bool) int {
	for i, s := range stmts {
		es, ok := s.(*ast.ExprStmt)
		if !ok {
			continue
		}
		call, ok := es.X.(*ast.CallExpr)
		if !ok || len(call.Args) == 0 {
			continue
		}
		if a, ok := call.Args[0].(*ast.Ident); !ok || a.Name != param {
			continue
		}
		switch fn := call.Fun.(type) {
		case *ast.SelectorExpr:
			// Obj is nil for a name that resolves to no declaration of the file, which
			// is what an import is; a local variable or parameter has one.
			if x, ok := fn.X.(*ast.Ident); ok && qual != "" && x.Name == qual && x.Obj == nil && fn.Sel.Name == "Require" {
				return i
			}
		case *ast.Ident:
			if helpers[fn.Name] && (fn.Obj == nil || fn.Obj.Kind == ast.Fun) {
				return i
			}
		}
	}
	return -1
}
