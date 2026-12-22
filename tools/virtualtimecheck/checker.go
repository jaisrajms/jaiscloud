package main

import (
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// Manifest is the machine-readable list of M1 no-bypass designations. Paths are
// slash-separated and relative to the repository root, except GuardedPackage
// Files, which are basenames relative to the guarded package directory.
type Manifest struct {
	Version              int                   `json:"version"`
	Description          string                `json:"description,omitempty"`
	GuardedPackages      []GuardedPackage      `json:"guardedPackages"`
	VirtualizedFiles     []VirtualizedFile     `json:"virtualizedFiles"`
	Exceptions           []Exception           `json:"exceptions"`
	AllowedRealTimeFiles []AllowedRealTimeFile `json:"allowedRealTimeFiles"`
}

// GuardedPackage designates a Go package whose receiver methods must route
// state mutation through the configured EffectBoundary field.
type GuardedPackage struct {
	Path              string   `json:"path"`
	Package           string   `json:"package"`
	Files             []string `json:"files"`
	GuardField        string   `json:"guardField"`
	GuardMethods      []string `json:"guardMethods"`
	MutationCallNames []string `json:"mutationCallNames,omitempty"`
	CoverageIDs       []string `json:"coverageIds"`
}

// VirtualizedFile designates a source file that must not call raw time.* or
// clock.SetGlobalClock without an audited allowance.
type VirtualizedFile struct {
	Path        string   `json:"path"`
	CoverageIDs []string `json:"coverageIds"`
}

// Exception is a reviewed, explicit allowance for a single guarded method (or
// file/symbol pair) and must carry a reason and coverage IDs.
type Exception struct {
	Path        string   `json:"path"`
	Symbol      string   `json:"symbol,omitempty"`
	Rule        string   `json:"rule,omitempty"`
	Reason      string   `json:"reason"`
	CoverageIDs []string `json:"coverageIds"`
}

// AllowedRealTimeFile documents a file whose wall-clock use is intentionally
// excluded from virtual-time conversion (OOS/RT rows in the coverage audit).
type AllowedRealTimeFile struct {
	Path        string   `json:"path"`
	Reason      string   `json:"reason"`
	CoverageIDs []string `json:"coverageIds"`
}

// Diagnostic is one architecture-check finding.
type Diagnostic struct {
	Path    string
	Line    int
	Symbol  string
	Rule    string
	Message string
}

func (d Diagnostic) String() string {
	loc := d.Path
	if d.Line > 0 {
		loc = fmt.Sprintf("%s:%d", loc, d.Line)
	}
	if d.Symbol != "" {
		return fmt.Sprintf("%s: [%s] %s: %s", loc, d.Rule, d.Symbol, d.Message)
	}
	return fmt.Sprintf("%s: [%s] %s", loc, d.Rule, d.Message)
}

// LoadManifest reads and parses a guard manifest JSON file.
func LoadManifest(manifestPath string) (*Manifest, error) {
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		return nil, fmt.Errorf("read manifest %s: %w", manifestPath, err)
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("parse manifest %s: %w", manifestPath, err)
	}
	return &m, nil
}

var rawTimeFuncs = map[string]bool{
	"Now": true, "Since": true, "Until": true,
	"After": true, "AfterFunc": true,
	"NewTimer": true, "NewTicker": true, "Tick": true, "Sleep": true,
}

// Check validates the manifest and runs the static guard/raw-time checks
// against rootDir. File read/parse failures are returned as errors; manifest
// and source violations are returned as diagnostics.
func Check(rootDir string, m *Manifest) ([]Diagnostic, error) {
	if m == nil {
		return nil, fmt.Errorf("nil manifest")
	}
	var diags []Diagnostic
	diags = append(diags, validateManifest(rootDir, m)...)

	allowedRealTime := map[string]bool{}
	for _, f := range m.AllowedRealTimeFiles {
		allowedRealTime[normalizeRelPath(f.Path)] = true
	}

	for _, pkg := range m.GuardedPackages {
		pkgDiags, err := checkGuardedPackage(rootDir, m, pkg)
		if err != nil {
			return diags, err
		}
		diags = append(diags, pkgDiags...)
	}

	for _, vf := range m.VirtualizedFiles {
		rel := normalizeRelPath(vf.Path)
		if allowedRealTime[rel] {
			continue
		}
		fileDiags, err := checkVirtualizedFile(rootDir, rel, m)
		if err != nil {
			return diags, err
		}
		diags = append(diags, fileDiags...)
	}

	sort.SliceStable(diags, func(i, j int) bool {
		if diags[i].Path != diags[j].Path {
			return diags[i].Path < diags[j].Path
		}
		if diags[i].Line != diags[j].Line {
			return diags[i].Line < diags[j].Line
		}
		if diags[i].Rule != diags[j].Rule {
			return diags[i].Rule < diags[j].Rule
		}
		return diags[i].Symbol < diags[j].Symbol
	})
	return diags, nil
}

func validateManifest(rootDir string, m *Manifest) []Diagnostic {
	var diags []Diagnostic
	add := func(p, symbol, msg string) {
		diags = append(diags, Diagnostic{Path: p, Symbol: symbol, Rule: "manifest", Message: msg})
	}
	if m.Version != 1 {
		add("docs/virtual-time-guard-manifest.json", "", fmt.Sprintf("unsupported manifest version %d (want 1)", m.Version))
	}
	if len(m.GuardedPackages) == 0 {
		add("docs/virtual-time-guard-manifest.json", "", "guardedPackages must not be empty")
	}
	for _, pkg := range m.GuardedPackages {
		rel := normalizeRelPath(pkg.Path)
		if rel == "" {
			add("docs/virtual-time-guard-manifest.json", "", "guarded package has empty path")
			continue
		}
		dir := filepath.Join(rootDir, filepath.FromSlash(rel))
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			add(rel, "", "guarded package directory does not exist")
		}
		if pkg.GuardField == "" {
			add(rel, "", "guarded package must name guardField")
		}
		if len(pkg.GuardMethods) == 0 {
			add(rel, "", "guarded package must name at least one guard method (Mutation/Effect boundary)")
		}
		if len(pkg.Files) == 0 {
			add(rel, "", "guarded package must list its guarded files")
		}
		if len(nonEmpty(pkg.CoverageIDs)) == 0 {
			add(rel, "", "guarded package must carry coverageIds")
		}
		for _, f := range pkg.Files {
			full := filepath.Join(dir, filepath.FromSlash(f))
			if _, err := os.Stat(full); err != nil {
				add(path.Join(rel, f), "", "listed guarded file does not exist")
			}
		}
	}
	virtualized := map[string]bool{}
	for _, vf := range m.VirtualizedFiles {
		rel := normalizeRelPath(vf.Path)
		if rel == "" {
			add("docs/virtual-time-guard-manifest.json", "", "virtualized file has empty path")
			continue
		}
		if virtualized[rel] {
			add(rel, "", "virtualized file listed more than once")
		}
		virtualized[rel] = true
		if _, err := os.Stat(filepath.Join(rootDir, filepath.FromSlash(rel))); err != nil {
			add(rel, "", "virtualized file does not exist")
		}
		if len(nonEmpty(vf.CoverageIDs)) == 0 {
			add(rel, "", "virtualized file must carry coverageIds")
		}
	}
	for _, ex := range m.Exceptions {
		rel := normalizeRelPath(ex.Path)
		if rel == "" {
			add("docs/virtual-time-guard-manifest.json", ex.Symbol, "exception has empty path")
			continue
		}
		if _, err := os.Stat(filepath.Join(rootDir, filepath.FromSlash(rel))); err != nil {
			add(rel, ex.Symbol, "exception path does not exist")
		}
		if strings.TrimSpace(ex.Reason) == "" {
			add(rel, ex.Symbol, "exception must carry a non-empty reason")
		}
		if len(nonEmpty(ex.CoverageIDs)) == 0 {
			add(rel, ex.Symbol, "exception must carry coverageIds")
		}
		switch ex.Rule {
		case "", "guard-mutation", "raw-time":
		default:
			add(rel, ex.Symbol, fmt.Sprintf("unknown exception rule %q", ex.Rule))
		}
	}
	for _, ar := range m.AllowedRealTimeFiles {
		rel := normalizeRelPath(ar.Path)
		if rel == "" {
			add("docs/virtual-time-guard-manifest.json", "", "allowedRealTimeFiles entry has empty path")
			continue
		}
		if _, err := os.Stat(filepath.Join(rootDir, filepath.FromSlash(rel))); err != nil {
			add(rel, "", "allowed real-time file does not exist")
		}
		if strings.TrimSpace(ar.Reason) == "" {
			add(rel, "", "allowed real-time file must carry a non-empty reason")
		}
		if len(nonEmpty(ar.CoverageIDs)) == 0 {
			add(rel, "", "allowed real-time file must carry coverageIds")
		}
	}
	return diags
}

type fileCtx struct {
	rel  string
	fs   *token.FileSet
	file *ast.File
}

type methodInfo struct {
	fc       *fileCtx
	fd       *ast.FuncDecl
	recvName string
	recvType string
}

func checkGuardedPackage(rootDir string, m *Manifest, pkg GuardedPackage) ([]Diagnostic, error) {
	relDir := normalizeRelPath(pkg.Path)
	dir := filepath.Join(rootDir, filepath.FromSlash(relDir))
	entries, err := os.ReadDir(dir)
	if err != nil {
		// validateManifest already reports a missing directory.
		return nil, nil
	}
	var actual []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		actual = append(actual, e.Name())
	}
	sort.Strings(actual)

	var diags []Diagnostic
	listed := map[string]bool{}
	for _, f := range pkg.Files {
		listed[filepath.Base(f)] = true
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(f))); err != nil {
			// Already reported in validateManifest.
			continue
		}
	}
	for _, name := range actual {
		if !listed[name] {
			diags = append(diags, Diagnostic{
				Path: path.Join(relDir, name), Rule: "guard-mutation",
				Message: "non-test file in guarded package is not listed in the manifest",
			})
		}
	}

	fset := token.NewFileSet()
	var files []*fileCtx
	for _, name := range actual {
		full := filepath.Join(dir, name)
		src, err := os.ReadFile(full)
		if err != nil {
			return diags, fmt.Errorf("read %s: %w", full, err)
		}
		f, err := parser.ParseFile(fset, full, src, 0)
		if err != nil {
			return diags, fmt.Errorf("parse %s: %w", full, err)
		}
		files = append(files, &fileCtx{rel: path.Join(relDir, name), fs: fset, file: f})
	}

	guardMethods := map[string]bool{}
	for _, gm := range pkg.GuardMethods {
		guardMethods[gm] = true
	}
	mutationCalls := map[string]bool{}
	for _, mc := range pkg.MutationCallNames {
		mutationCalls[mc] = true
	}
	guardField := pkg.GuardField

	var allMethods []*methodInfo
	for _, fc := range files {
		for _, decl := range fc.file.Decls {
			fd, ok := decl.(*ast.FuncDecl)
			if !ok || fd.Recv == nil || fd.Body == nil {
				continue
			}
			recvName, recvType := receiverInfo(fd)
			if recvName == "" || recvType == "" {
				continue
			}
			mi := &methodInfo{fc: fc, fd: fd, recvName: recvName, recvType: recvType}
			allMethods = append(allMethods, mi)
		}
	}

	// A guard wrapper is a receiver method that directly invokes the guard
	// boundary (<recv>.<guardField>.Mutate/Effect). Public mutating methods may
	// delegate mutation closures to such wrappers; the wrapper itself is
	// validated because its direct guard call is what marks the closure guarded.
	wrappersByType := map[string]map[string]bool{}
	for _, mi := range allMethods {
		if callsGuardBoundary(mi.fd.Body, mi.recvName, guardField, guardMethods) {
			if wrappersByType[mi.recvType] == nil {
				wrappersByType[mi.recvType] = map[string]bool{}
			}
			wrappersByType[mi.recvType][mi.fd.Name.Name] = true
		}
	}

	for _, mi := range allMethods {
		sites := collectMutationSites(mi, guardField, guardMethods, wrappersByType[mi.recvType], mutationCalls)
		var unguarded []mutationSite
		for _, s := range sites {
			if !s.guarded {
				unguarded = append(unguarded, s)
			}
		}
		if len(unguarded) == 0 {
			continue
		}
		symbol := mi.fd.Name.Name
		if hasException(m, mi.fc.rel, symbol, "guard-mutation") {
			continue
		}
		first := unguarded[0]
		diags = append(diags, Diagnostic{
			Path:   mi.fc.rel,
			Line:   first.line,
			Symbol: symbol,
			Rule:   "guard-mutation",
			Message: fmt.Sprintf("mutates receiver state (%s) without routing through guard.%s; %d unguarded mutation site(s)",
				first.kind, guardField+".Mutate/Effect", len(unguarded)),
		})
	}
	return diags, nil
}

func receiverInfo(fd *ast.FuncDecl) (name, typeName string) {
	if fd.Recv == nil || len(fd.Recv.List) == 0 {
		return "", ""
	}
	if len(fd.Recv.List[0].Names) > 0 {
		name = fd.Recv.List[0].Names[0].Name
	}
	typeName = extractTypeName(fd.Recv.List[0].Type)
	return name, typeName
}

func extractTypeName(expr ast.Expr) string {
	switch t := expr.(type) {
	case *ast.StarExpr:
		return extractTypeName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return extractTypeName(t.X)
	case *ast.IndexListExpr:
		return extractTypeName(t.X)
	case *ast.ParenExpr:
		return extractTypeName(t.X)
	default:
		return ""
	}
}

func rootIdent(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.Ident:
		return e.Name
	case *ast.SelectorExpr:
		return rootIdent(e.X)
	case *ast.IndexExpr:
		return rootIdent(e.X)
	case *ast.IndexListExpr:
		return rootIdent(e.X)
	case *ast.StarExpr:
		return rootIdent(e.X)
	case *ast.ParenExpr:
		return rootIdent(e.X)
	case *ast.SliceExpr:
		return rootIdent(e.X)
	default:
		return ""
	}
}

func callsGuardBoundary(body *ast.BlockStmt, recv, guardField string, guardMethods map[string]bool) bool {
	found := false
	ast.Inspect(body, func(n ast.Node) bool {
		if found {
			return false
		}
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if isDirectGuardCall(call, recv, guardField, guardMethods) {
			found = true
			return false
		}
		return true
	})
	return found
}

func isDirectGuardCall(call *ast.CallExpr, recv, guardField string, guardMethods map[string]bool) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !guardMethods[sel.Sel.Name] {
		return false
	}
	inner, ok := sel.X.(*ast.SelectorExpr)
	if !ok || inner.Sel.Name != guardField {
		return false
	}
	return rootIdent(inner.X) == recv
}

func isWrapperCall(call *ast.CallExpr, recv string, wrappers map[string]bool) bool {
	if len(wrappers) == 0 {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || !wrappers[sel.Sel.Name] {
		return false
	}
	return rootIdent(sel.X) == recv
}

type mutationSite struct {
	line    int
	kind    string
	guarded bool
}

func collectMutationSites(mi *methodInfo, guardField string, guardMethods, wrappers, callNames map[string]bool) []mutationSite {
	body := mi.fd.Body
	if body == nil {
		return nil
	}
	guardedLits := map[*ast.FuncLit]bool{}
	ast.Inspect(body, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		if isDirectGuardCall(call, mi.recvName, guardField, guardMethods) || isWrapperCall(call, mi.recvName, wrappers) {
			for _, arg := range call.Args {
				if fl, ok := arg.(*ast.FuncLit); ok {
					guardedLits[fl] = true
				}
			}
		}
		return true
	})

	var sites []mutationSite
	var stack []ast.Node
	posLine := func(p token.Pos) int { return mi.fc.fs.Position(p).Line }
	inGuardedLit := func() bool {
		for _, n := range stack {
			if fl, ok := n.(*ast.FuncLit); ok && guardedLits[fl] {
				return true
			}
		}
		return false
	}
	addSite := func(p token.Pos, kind string) {
		sites = append(sites, mutationSite{line: posLine(p), kind: kind, guarded: inGuardedLit()})
	}

	ast.Inspect(body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		stack = append(stack, n)
		switch x := n.(type) {
		case *ast.AssignStmt:
			for _, lhs := range x.Lhs {
				if rootIdent(lhs) == mi.recvName {
					addSite(lhs.Pos(), "assignment")
					break
				}
			}
		case *ast.IncDecStmt:
			if rootIdent(x.X) == mi.recvName {
				addSite(x.Pos(), "increment")
			}
		case *ast.CallExpr:
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok && callNames[sel.Sel.Name] {
				addSite(x.Pos(), "call "+sel.Sel.Name)
			} else if id, ok := x.Fun.(*ast.Ident); ok && id.Name == "delete" && len(x.Args) > 0 {
				if rootIdent(x.Args[0]) == mi.recvName {
					addSite(x.Pos(), "delete")
				}
			}
		}
		return true
	})
	return sites
}

func checkVirtualizedFile(rootDir, rel string, m *Manifest) ([]Diagnostic, error) {
	full := filepath.Join(rootDir, filepath.FromSlash(rel))
	src, err := os.ReadFile(full)
	if err != nil {
		return nil, nil // validateManifest reports missing files
	}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, full, src, 0)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", full, err)
	}
	aliases := importAliases(f)
	var diags []Diagnostic
	checkBody := func(symbol string, node ast.Node) {
		if node == nil {
			return
		}
		ast.Inspect(node, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			sel, ok := call.Fun.(*ast.SelectorExpr)
			if !ok {
				return true
			}
			ident, ok := sel.X.(*ast.Ident)
			if !ok {
				return true
			}
			pkgPath := aliases[ident.Name]
			var callName string
			switch {
			case pkgPath == "time" && rawTimeFuncs[sel.Sel.Name]:
				callName = "time." + sel.Sel.Name
			case pkgPath == "jaiscloud/internal/clock" && sel.Sel.Name == "SetGlobalClock":
				callName = "clock.SetGlobalClock"
			default:
				return true
			}
			if hasException(m, rel, symbol, "raw-time") {
				return true
			}
			diags = append(diags, Diagnostic{
				Path:    rel,
				Line:    fset.Position(call.Pos()).Line,
				Symbol:  symbol,
				Rule:    "raw-time",
				Message: fmt.Sprintf("unallowlisted raw time call %s in virtualized file", callName),
			})
			return true
		})
	}
	for _, decl := range f.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			checkBody(d.Name.Name, d.Body)
		case *ast.GenDecl:
			for _, spec := range d.Specs {
				if vs, ok := spec.(*ast.ValueSpec); ok {
					for _, v := range vs.Values {
						checkBody("", v)
					}
				}
			}
		}
	}
	return diags, nil
}

func importAliases(f *ast.File) map[string]string {
	out := map[string]string{}
	for _, imp := range f.Imports {
		pkgPath, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		name := path.Base(pkgPath)
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "_" || name == "." {
			continue
		}
		out[name] = pkgPath
	}
	return out
}

func hasException(m *Manifest, relPath, symbol, rule string) bool {
	relPath = normalizeRelPath(relPath)
	for _, ex := range m.Exceptions {
		if normalizeRelPath(ex.Path) != relPath {
			continue
		}
		if ex.Rule != "" && ex.Rule != rule {
			continue
		}
		if ex.Symbol != "" && ex.Symbol != "*" && ex.Symbol != symbol {
			continue
		}
		if strings.TrimSpace(ex.Reason) == "" || len(nonEmpty(ex.CoverageIDs)) == 0 {
			continue
		}
		return true
	}
	return false
}

func normalizeRelPath(p string) string {
	p = strings.TrimSpace(p)
	if p == "" {
		return ""
	}
	return strings.TrimPrefix(filepath.ToSlash(filepath.Clean(filepath.FromSlash(p))), "./")
}

func nonEmpty(ss []string) []string {
	out := make([]string, 0, len(ss))
	for _, s := range ss {
		if strings.TrimSpace(s) != "" {
			out = append(out, s)
		}
	}
	return out
}
