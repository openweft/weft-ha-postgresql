// Package fuzzcorpus makes a missing seed corpus loud. The testing package reads
// testdata/fuzz/<Target> relative to the working directory and treats a missing
// directory as an empty one, so a renamed directory, or a test that moved the
// process elsewhere, leaves a fuzz target running only its f.Add seeds, green
// and silent. It is used from tests only.
package fuzzcorpus

import (
	"fmt"
	"go/ast"
	"go/build"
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
func Require(f *testing.F, root string) { require(f, root) }

// failer is what require needs of a *testing.F, so a test can hand it a fake.
type failer interface {
	Helper()
	Name() string
	Fatalf(format string, args ...any)
}

// require joins root and the corpus path: an empty root yields the relative
// path, the working directory, with no special case.
func require(f failer, root string) {
	f.Helper()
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
// The rule is one: the guard is a top-level expression statement that is exactly
// such a call, and no statement before it may return, goto, or contain the
// identifier of the *testing.F at all, except the bare statement f.Helper() (the
// name, however it is used: a call, a
// copy, a method value, an address, a literal field, a closure). That holds in
// the target and in a helper alike. A helper counts only when it is defined once in the package and
// in a file no build constraint (tag or GOOS/GOARCH suffix) can leave out, so a
// real helper beside a hollow one of the same name under another tag is refused.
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
		defs := map[string]int{}
		guards := map[string]bool{}
		for name, file := range p.Files {
			qual := qualifier(file)
			fixed := !constrained(name)
			for _, d := range file.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil || fd.Body == nil || strings.HasPrefix(fd.Name.Name, "Fuzz") {
					continue
				}
				defs[fd.Name.Name]++
				if param := fuzzParam(fd); param != "" && fixed && guardIndex(fd.Body.List, param, qual, nil) >= 0 {
					guards[fd.Name.Name] = true
				}
			}
		}
		helpers := map[string]bool{}
		for n := range guards {
			helpers[n] = defs[n] == 1
		}
		for _, file := range p.Files {
			qual := qualifier(file)
			for _, d := range file.Decls {
				fd, ok := d.(*ast.FuncDecl)
				if !ok || fd.Recv != nil || fd.Body == nil || !strings.HasPrefix(fd.Name.Name, "Fuzz") {
					continue
				}
				param := fuzzParam(fd)
				// guardIndex refuses a guard that follows any use of the target's
				// own f (an f.Fuzz included), so no ordering test is left to make.
				if param == "" || guardIndex(fd.Body.List, param, qual, helpers) < 0 {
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
	problems, per, err := audit(root)
	for _, n := range per {
		targets += n
	}
	return problems, targets, err
}

// audit is Audit with the fuzz target count of each directory that holds some.
func audit(root string) (problems []string, targets map[string]int, err error) {
	targets = map[string]int{}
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
						targets[p]++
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

// guardIndex is the index of the first top-level statement that is a call of
// Require (through qual) or of one of helpers, with param as its first argument;
// -1 if there is none, or if a statement before it is not clean (see cleanBefore).
func guardIndex(stmts []ast.Stmt, param, qual string, helpers map[string]bool) int {
	for i, s := range stmts {
		if isGuard(s, param, qual, helpers) {
			return i
		}
		if !cleanBefore(s, param) {
			return -1
		}
	}
	return -1
}

// cleanBefore reports whether s, placed before the guard, leaves the guard
// certain to run first: it contains no return or goto (the guard could be
// skipped) and no identifier spelled like param at all, in any form (a call, a
// copy, a method value, an address, a field of a literal): one rule, no list of
// the shapes a use of the target can take.
func cleanBefore(s ast.Stmt, param string) bool {
	if isHelperMark(s, param) {
		return true
	}
	clean := true
	ast.Inspect(s, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.ReturnStmt:
			clean = false
		case *ast.BranchStmt:
			if x.Tok == token.GOTO {
				clean = false
			}
		case *ast.Ident:
			if x.Name == param {
				clean = false
			}
		}
		return clean
	})
	return clean
}

// isHelperMark reports whether s is exactly param.Helper(), the one statement
// that names the *testing.F before a guard and cannot run the target.
func isHelperMark(s ast.Stmt, param string) bool {
	es, ok := s.(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := es.X.(*ast.CallExpr)
	if !ok || len(call.Args) != 0 {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "Helper" {
		return false
	}
	x, ok := sel.X.(*ast.Ident)
	return ok && x.Name == param
}

// isGuard reports whether s is a call of Require, or of a helper, with param as
// its first argument.
func isGuard(s ast.Stmt, param, qual string, helpers map[string]bool) bool {
	es, ok := s.(*ast.ExprStmt)
	if !ok {
		return false
	}
	call, ok := es.X.(*ast.CallExpr)
	if !ok || len(call.Args) == 0 {
		return false
	}
	if a, ok := call.Args[0].(*ast.Ident); !ok || a.Name != param {
		return false
	}
	switch fn := call.Fun.(type) {
	case *ast.SelectorExpr:
		// Obj is nil for a name that resolves to no declaration of the file, which
		// is what an import is; a local variable or parameter has one.
		x, ok := fn.X.(*ast.Ident)
		return ok && qual != "" && x.Name == qual && x.Obj == nil && fn.Sel.Name == "Require"
	case *ast.Ident:
		return helpers[fn.Name] && (fn.Obj == nil || fn.Obj.Kind == ast.Fun)
	}
	return false
}

// constrained reports whether a build constraint (a //go:build line, or a
// GOOS/GOARCH file-name suffix) can leave the file out of a build on some of the
// platforms the module targets. A file that cannot be read counts as constrained.
func constrained(file string) bool {
	for _, p := range [][2]string{{"linux", "amd64"}, {"windows", "arm64"}, {"darwin", "arm64"}, {"js", "wasm"}, {"aix", "ppc64"}} {
		ctx := build.Default
		ctx.GOOS, ctx.GOARCH = p[0], p[1]
		ctx.CgoEnabled = false
		ok, err := ctx.MatchFile(filepath.Dir(file), filepath.Base(file))
		if err != nil || !ok {
			return true
		}
	}
	return false
}
