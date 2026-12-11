package tenure

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

const tenureModule = "github.com/hmdsefi/tenure"

var (
	// allowedTenureImports are the tenure packages the fork may import: membership,
	// placement and the two membership backends.
	allowedTenureImports = []string{
		tenureModule,
		tenureModule + "/core",
		tenureModule + "/core/ringcompat",
		tenureModule + "/gossip",
		tenureModule + "/k8s",
	}
	// forbiddenRootNames are the tenure root's shard ownership API: nodes, spaces, shards,
	// stores and its resolver. The fork keeps Temporal's own rangeID fencing.
	forbiddenRootNames = []string{"Start", "Config", "Space", "Node", "Shard", "Store", "SlotStore", "Resolver", "NewResolver"}
)

// TestNoTenureSpaces checks AT-TMP-03: the fork uses tenure for membership and placement only.
// It parses every Go file of the fork outside vendor, and type-checks the packages that import
// tenure.
func TestNoTenureSpaces(t *testing.T) {
	root, err := filepath.Abs("../../..")
	require.NoError(t, err)
	_, err = os.Stat(filepath.Join(root, "go.mod"))
	require.NoError(t, err)

	dirs := map[string]bool{}
	fset := token.NewFileSet()
	files := 0
	err = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case "vendor", ".git", "node_modules":
				return filepath.SkipDir
			default:
				return nil
			}
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
		if err != nil {
			return nil //nolint:nilerr // files that do not parse (such as templates) import nothing
		}
		files++
		for _, imp := range f.Imports {
			p, _ := strconv.Unquote(imp.Path.Value)
			if p != tenureModule && !strings.HasPrefix(p, tenureModule+"/") {
				continue
			}
			rel, _ := filepath.Rel(root, path)
			require.Contains(t, allowedTenureImports, p, "%s imports %s", rel, p)
			dirs[filepath.Dir(path)] = true
		}
		return nil
	})
	require.NoError(t, err)
	t.Logf("parsed %d files; %d directories import tenure", files, len(dirs))
	require.NotEmpty(t, dirs)

	var patterns []string
	for d := range dirs {
		patterns = append(patterns, d)
	}
	slices.Sort(patterns)
	checked := 0
	for _, pkg := range loadPackages(t, root, patterns) {
		for _, f := range pkg.files {
			checkTenureUses(t, pkg.fset, pkg.info, f)
			checked++
		}
	}
	t.Logf("type-checked %d files", checked)
}

// typedPackage is one type-checked package: a directory's package with its in-package tests,
// or its external test package.
type typedPackage struct {
	fset  *token.FileSet
	files []*ast.File
	info  *types.Info
}

// listedPackage is what go list -json reports of a package.
type listedPackage struct {
	ImportPath   string
	Dir          string
	Name         string
	Export       string
	GoFiles      []string
	TestGoFiles  []string
	XTestGoFiles []string
	ForTest      string
}

// loadPackages type-checks the packages of dirs with their tests, importing every dependency
// from the export data go list -export builds with the current toolchain.
func loadPackages(t *testing.T, root string, dirs []string) []typedPackage {
	t.Helper()
	cmd := exec.Command("go", append([]string{"list", "-e", "-export", "-deps", "-test", "-json=ImportPath,Dir,Name,Export,GoFiles,TestGoFiles,XTestGoFiles,ForTest"}, dirs...)...)
	cmd.Dir = root
	out, err := cmd.Output()
	require.NoError(t, err)
	exports := map[string]string{}
	var targets []listedPackage
	dec := json.NewDecoder(bytes.NewReader(out))
	for dec.More() {
		var p listedPackage
		require.NoError(t, dec.Decode(&p))
		if p.Export != "" {
			exports[p.ImportPath] = p.Export
		}
		if p.ForTest == "" && p.Name != "main" && !strings.Contains(p.ImportPath, " ") && slices.Contains(dirs, p.Dir) {
			targets = append(targets, p)
		}
	}
	require.Len(t, targets, len(dirs))

	var pkgs []typedPackage
	for _, target := range targets {
		testVariant := target.ImportPath + " [" + target.ImportPath + ".test]"
		lookup := func(path string) (io.ReadCloser, error) {
			if path == target.ImportPath {
				if e, ok := exports[testVariant]; ok {
					return os.Open(e)
				}
			}
			e, ok := exports[path]
			if !ok {
				return nil, fmt.Errorf("no export data for %s", path)
			}
			return os.Open(e)
		}
		for _, names := range [][]string{append(slices.Clone(target.GoFiles), target.TestGoFiles...), target.XTestGoFiles} {
			if len(names) == 0 {
				continue
			}
			fset := token.NewFileSet()
			var files []*ast.File
			for _, name := range names {
				f, err := parser.ParseFile(fset, filepath.Join(target.Dir, name), nil, parser.SkipObjectResolution)
				require.NoError(t, err)
				files = append(files, f)
			}
			info := &types.Info{
				Types: map[ast.Expr]types.TypeAndValue{},
				Defs:  map[*ast.Ident]types.Object{},
				Uses:  map[*ast.Ident]types.Object{},
			}
			conf := types.Config{Importer: importer.ForCompiler(fset, "gc", lookup)}
			_, err := conf.Check(target.ImportPath, fset, files, info)
			require.NoError(t, err, "type-checking %s", target.ImportPath)
			pkgs = append(pkgs, typedPackage{fset: fset, files: files, info: info})
		}
	}
	return pkgs
}

// checkTenureUses fails on a forbidden selector of the tenure root, and on a use of k8s.New's
// result other than as a tenure.Membership.
func checkTenureUses(t *testing.T, fset *token.FileSet, info *types.Info, f *ast.File) {
	t.Helper()
	var stack []ast.Node
	ast.Inspect(f, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		defer func() { stack = append(stack, n) }()
		switch n := n.(type) {
		case *ast.SelectorExpr:
			obj := info.Uses[n.Sel]
			if obj != nil && obj.Pkg() != nil && obj.Pkg().Path() == tenureModule && obj.Parent() == obj.Pkg().Scope() &&
				slices.Contains(forbiddenRootNames, obj.Name()) {
				require.Failf(t, "tenure ownership API used", "%s: %s.%s", fset.Position(n.Pos()), tenureModule, obj.Name())
			}
		case *ast.CallExpr:
			if isK8sNew(info, n) {
				require.Truef(t, usedAsMembership(info, stack, n), "%s: k8s.New's result is used other than as tenure.Membership", fset.Position(n.Pos()))
			}
		default:
		}
		return true
	})
}

func isK8sNew(info *types.Info, call *ast.CallExpr) bool {
	sel, ok := ast.Unparen(call.Fun).(*ast.SelectorExpr)
	if !ok {
		return false
	}
	fn, ok := info.Uses[sel.Sel].(*types.Func)
	return ok && fn.Pkg() != nil && fn.Pkg().Path() == tenureModule+"/k8s" && fn.Name() == "New"
}

func isMembershipType(t types.Type) bool {
	named, ok := t.(*types.Named)
	if !ok {
		return false
	}
	obj := named.Obj()
	return obj.Pkg() != nil && obj.Pkg().Path() == tenureModule && obj.Name() == "Membership"
}

// usedAsMembership reports whether the call's value goes, unchanged, into a place of type
// tenure.Membership: a variable, a result or an argument.
func usedAsMembership(info *types.Info, stack []ast.Node, call *ast.CallExpr) bool {
	if len(stack) == 0 {
		return false
	}
	switch parent := stack[len(stack)-1].(type) {
	case *ast.ValueSpec:
		return parent.Type != nil && isMembershipType(info.TypeOf(parent.Type))
	case *ast.AssignStmt:
		for i, rhs := range parent.Rhs {
			if rhs == call && i < len(parent.Lhs) {
				return isMembershipType(info.TypeOf(parent.Lhs[i]))
			}
		}
	case *ast.ReturnStmt:
		for i := len(stack) - 2; i >= 0; i-- {
			var ft *ast.FuncType
			switch fn := stack[i].(type) {
			case *ast.FuncDecl:
				ft = fn.Type
			case *ast.FuncLit:
				ft = fn.Type
			default:
				continue
			}
			for j, r := range parent.Results {
				if r == call {
					return isMembershipType(resultType(info, ft, j))
				}
			}
			return false
		}
	case *ast.CallExpr:
		sig, ok := info.TypeOf(parent.Fun).Underlying().(*types.Signature)
		if !ok {
			return false
		}
		for j, a := range parent.Args {
			if a == call && j < sig.Params().Len() {
				return isMembershipType(sig.Params().At(j).Type())
			}
		}
	default:
	}
	return false
}

func resultType(info *types.Info, ft *ast.FuncType, i int) types.Type {
	if ft.Results == nil {
		return nil
	}
	n := 0
	for _, field := range ft.Results.List {
		k := max(1, len(field.Names))
		if i < n+k {
			return info.TypeOf(field.Type)
		}
		n += k
	}
	return nil
}
