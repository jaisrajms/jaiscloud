package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// loadRepo parses services.go, every AWS provider route map and every Go file
// under internal/aws that can hold a handler implementation.
func loadRepo(root string) (*Repo, error) {
	r := &Repo{
		Root:      root,
		Fset:      token.NewFileSet(),
		byService: map[string]*Service{},
		byPrefix:  map[string][]*Service{},
		byKey:     map[string]*Operation{},
		pkgs:      map[string]*Package{},
	}

	servicesPath := filepath.Join(root, "internal", "aws", "adapter", "services.go")
	services, err := parseServices(r.Fset, root, servicesPath)
	if err != nil {
		return nil, err
	}
	r.Services = services
	for _, s := range services {
		r.byService[s.SigV4Name] = s
		r.byPrefix[s.ProviderPrefix] = append(r.byPrefix[s.ProviderPrefix], s)
	}

	awsDir := filepath.Join(root, "internal", "aws")
	if err := r.parseGoTree(awsDir); err != nil {
		return nil, err
	}
	if err := r.extractRoutes(); err != nil {
		return nil, err
	}
	r.linkHandlers()
	r.applyTiers()
	return r, nil
}

// ── Services ──────────────────────────────────────────────────────────────────

func parseServices(fset *token.FileSet, root, path string) ([]*Service, error) {
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	rel := relPath(root, path)
	var out []*Service
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range vs.Names {
			if name.Name != "awsServices" || i >= len(vs.Values) {
				continue
			}
			cl, ok := vs.Values[i].(*ast.CompositeLit)
			if !ok {
				continue
			}
			for _, elt := range cl.Elts {
				svc := &Service{File: rel, Line: fset.Position(elt.Pos()).Line}
				parseServiceLiteral(fset, elt, svc)
				if svc.SigV4Name != "" {
					out = append(out, svc)
				}
			}
		}
		return true
	})
	sort.Slice(out, func(i, j int) bool { return out[i].SigV4Name < out[j].SigV4Name })
	return out, nil
}

func parseServiceLiteral(fset *token.FileSet, elt ast.Expr, svc *Service) {
	cl, ok := elt.(*ast.CompositeLit)
	if !ok {
		return
	}
	for _, e := range cl.Elts {
		kv, ok := e.(*ast.KeyValueExpr)
		if !ok {
			continue
		}
		key, ok := kv.Key.(*ast.Ident)
		if !ok {
			continue
		}
		switch key.Name {
		case "SigV4Name":
			svc.SigV4Name = basicString(kv.Value)
		case "TargetPrefix":
			svc.TargetPrefix = basicString(kv.Value)
		case "ProviderPrefix":
			svc.ProviderPrefix = basicString(kv.Value)
		case "QueryActions":
			svc.QueryActions = stringList(kv.Value)
		}
	}
	_ = fset
}

// ── Go tree ───────────────────────────────────────────────────────────────────

func (r *Repo) parseGoTree(dir string) error {
	return filepath.WalkDir(dir, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			// Nested modules and testdata are never part of the AWS program.
			switch d.Name() {
			case "testdata", "vendor", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		return r.parseGoFile(path)
	})
}

func (r *Repo) parseGoFile(path string) error {
	src, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	f, err := parser.ParseFile(r.Fset, path, src, parser.ParseComments)
	if err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	rel := relPath(r.Root, path)
	dir := filepath.Dir(rel)
	pkg := r.pkgs[dir]
	if pkg == nil {
		pkg = &Package{
			Dir:    filepath.Dir(path),
			Rel:    dir,
			Fset:   r.Fset,
			Funcs:  map[string][]*FuncInfo{},
			Types:  map[string]*TypeInfo{},
			tokens: map[string]bool{},
		}
		r.pkgs[dir] = pkg
	}
	fi := &FileInfo{
		Path:    path,
		Rel:     rel,
		Src:     src,
		AST:     f,
		Imports: importMap(f),
		Pkg:     pkg,
	}
	pkg.Files = append(pkg.Files, fi)
	r.files = append(r.files, fi)
	r.indexFile(pkg, fi)
	return nil
}

func importMap(f *ast.File) map[string]string {
	out := map[string]string{}
	for _, imp := range f.Imports {
		path, err := strconv.Unquote(imp.Path.Value)
		if err != nil {
			continue
		}
		name := ""
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "" {
			name = path[strings.LastIndex(path, "/")+1:]
		}
		out[name] = path
	}
	return out
}

func (r *Repo) indexFile(pkg *Package, fi *FileInfo) {
	for _, decl := range fi.AST.Decls {
		switch d := decl.(type) {
		case *ast.FuncDecl:
			name := d.Name.Name
			if name == "" || d.Body == nil {
				continue
			}
			recv := recvType(d.Recv)
			fn := &FuncInfo{
				Name:    name,
				Recv:    recv,
				File:    fi,
				Decl:    d,
				Pkg:     pkg,
				Line:    r.Fset.Position(d.Pos()).Line,
				Comment: commentText(d.Doc),
			}
			pkg.Funcs[name] = append(pkg.Funcs[name], fn)
			ast.Inspect(d.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.Ident:
					pkg.tokens[normalize(x.Name)] = true
				case *ast.BasicLit:
					if x.Kind == token.STRING {
						for _, w := range words(basicString(x)) {
							pkg.tokens[w] = true
						}
					}
				}
				return true
			})
		case *ast.GenDecl:
			if d.Tok != token.TYPE {
				continue
			}
			for _, spec := range d.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				st, ok := ts.Type.(*ast.StructType)
				if !ok {
					continue
				}
				pkg.Types[ts.Name.Name] = &TypeInfo{
					Name:   ts.Name.Name,
					File:   fi,
					Struct: st,
					Line:   r.Fset.Position(ts.Pos()).Line,
				}
			}
		}
	}
}

func recvType(fl *ast.FieldList) string {
	if fl == nil || len(fl.List) == 0 {
		return ""
	}
	return typeName(fl.List[0].Type)
}

func typeName(e ast.Expr) string {
	switch t := e.(type) {
	case *ast.StarExpr:
		return typeName(t.X)
	case *ast.Ident:
		return t.Name
	case *ast.IndexExpr:
		return typeName(t.X)
	case *ast.IndexListExpr:
		return typeName(t.X)
	}
	return ""
}

func commentText(cg *ast.CommentGroup) string {
	if cg == nil {
		return ""
	}
	return strings.TrimSpace(cg.Text())
}

// ── Routes ────────────────────────────────────────────────────────────────────

type rawRoute struct {
	prefix    string
	action    string
	handler   string
	stub      bool
	recv      string
	ownerFunc string
	pkg       *Package
	file      *FileInfo
	line      int
}

func (r *Repo) extractRoutes() error {
	var raw []rawRoute
	for _, pkg := range r.pkgs {
		for _, fi := range pkg.Files {
			parents := parentMap(fi.AST)
			ast.Inspect(fi.AST, func(n ast.Node) bool {
				cl, ok := n.(*ast.CompositeLit)
				if !ok || !isHandlerMapType(cl.Type, fi) {
					return true
				}
				fd := enclosingFunc(parents, cl)
				if fd == nil || !strings.HasSuffix(fd.Name.Name, "Routes") {
					return true
				}
				owner := fd.Name.Name
				recv := recvType(fd.Recv)
				for _, elt := range cl.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key := basicString(kv.Key)
					prefix, action, ok := splitRouteKey(key)
					if !ok {
						continue
					}
					handler := ""
					stub := false
					switch v := kv.Value.(type) {
					case *ast.SelectorExpr:
						handler = v.Sel.Name
					case *ast.CallExpr:
						if sel, ok := v.Fun.(*ast.SelectorExpr); ok {
							handler = sel.Sel.Name
							stub = handler == "notImplemented" || handler == "stub"
						}
					case *ast.FuncLit:
						handler = "<func literal>"
					}
					raw = append(raw, rawRoute{
						prefix: prefix, action: action, handler: handler, stub: stub,
						recv: recv, ownerFunc: owner, pkg: pkg, file: fi,
						line: r.Fset.Position(kv.Pos()).Line,
					})
				}
				return true
			})
		}
	}
	sort.Slice(raw, func(i, j int) bool {
		if raw[i].prefix != raw[j].prefix {
			return raw[i].prefix < raw[j].prefix
		}
		if raw[i].action != raw[j].action {
			return raw[i].action < raw[j].action
		}
		if raw[i].file.Rel != raw[j].file.Rel {
			return raw[i].file.Rel < raw[j].file.Rel
		}
		return raw[i].line < raw[j].line
	})
	for _, rr := range raw {
		key := rr.prefix + "." + rr.action
		if prev := r.byKey[key]; prev != nil {
			// A route key can be contributed by a helper map and re-used by a
			// Routes() wrapper. Only a genuinely different definition is noisy.
			if prev.RouteFile != rr.file.Rel || prev.RouteLine != rr.line {
				r.Anomalies = append(r.Anomalies, &Anomaly{
					Kind: "duplicate-route", Service: r.serviceForPrefix(rr.prefix),
					Detail: fmt.Sprintf("%s also defined at %s:%d", key, prev.RouteFile, prev.RouteLine),
					File:   rr.file.Rel, Line: rr.line,
				})
			}
			continue
		}
		svc := r.serviceForRoute(rr.prefix, rr.action)
		op := &Operation{
			ProviderPrefix: rr.prefix,
			Action:         rr.action,
			Handler:        rr.handler,
			Receiver:       rr.recv,
			PkgDir:         rr.pkg.Rel,
			RouteFile:      rr.file.Rel,
			RouteLine:      rr.line,
			Stub:           rr.stub,
		}
		if svc != nil {
			op.Service = svc.SigV4Name
		} else {
			r.Anomalies = append(r.Anomalies, &Anomaly{
				Kind: "unclassified-route", Detail: key,
				File: rr.file.Rel, Line: rr.line,
			})
		}
		if rr.stub {
			op.File = rr.file.Rel
			op.Line = rr.line
			op.Notes = append(op.Notes, "stub=notImplemented")
		}
		r.byKey[key] = op
		r.Operations = append(r.Operations, op)
	}
	sort.Slice(r.Operations, func(i, j int) bool {
		a, b := r.Operations[i], r.Operations[j]
		if a.Service != b.Service {
			return a.Service < b.Service
		}
		if a.ForAction() != b.ForAction() {
			return a.ForAction() < b.ForAction()
		}
		return a.ProviderPrefix < b.ProviderPrefix
	})
	return nil
}

func (o *Operation) ForAction() string { return o.Action }

func (r *Repo) serviceForPrefix(prefix string) string {
	if s := r.serviceForRoute(prefix, ""); s != nil {
		return s.SigV4Name
	}
	return ""
}

// serviceForRoute resolves a route whose provider prefix may be shared by more
// than one SigV4 service (Gateway is both apigateway and execute-api). The
// route action decides: only Gateway.Invoke belongs to the execute-api plane.
func (r *Repo) serviceForRoute(prefix, action string) *Service {
	list := r.byPrefix[prefix]
	if len(list) == 0 {
		return nil
	}
	if len(list) == 1 {
		return list[0]
	}
	if prefix == "Gateway" && action == "Invoke" {
		return r.byService["execute-api"]
	}
	// Prefer a service that declares the action as a Query action; otherwise
	// the first descriptor is the control-plane owner.
	for _, s := range list {
		for _, qa := range s.QueryActions {
			if qa == action {
				return s
			}
		}
	}
	return list[0]
}

func splitRouteKey(key string) (prefix, action string, ok bool) {
	i := strings.IndexByte(key, '.')
	if i <= 0 || i == len(key)-1 {
		return "", "", false
	}
	prefix, action = key[:i], key[i+1:]
	if strings.ContainsAny(prefix, " \t/") || strings.ContainsAny(action, " \t/") {
		return "", "", false
	}
	return prefix, action, true
}

func isHandlerMapType(e ast.Expr, fi *FileInfo) bool {
	mt, ok := e.(*ast.MapType)
	if !ok {
		return false
	}
	if id, ok := mt.Key.(*ast.Ident); !ok || id.Name != "string" {
		return false
	}
	switch v := mt.Value.(type) {
	case *ast.SelectorExpr:
		id, ok := v.X.(*ast.Ident)
		if !ok || v.Sel.Name != "HandlerFunc" {
			return false
		}
		path, ok := fi.Imports[id.Name]
		return ok && path == "jaiscloud/internal/provider"
	case *ast.Ident:
		// A dot import or same-package alias is not used in this tree, but
		// accept the bare name only for the provider package itself.
		return v.Name == "HandlerFunc" && strings.HasSuffix(filepath.ToSlash(filepath.Dir(fi.Rel)), "internal/provider")
	}
	return false
}

func parentMap(root ast.Node) map[ast.Node]ast.Node {
	parents := map[ast.Node]ast.Node{}
	var stack []ast.Node
	ast.Inspect(root, func(n ast.Node) bool {
		if n == nil {
			if len(stack) > 0 {
				stack = stack[:len(stack)-1]
			}
			return false
		}
		if len(stack) > 0 {
			parents[n] = stack[len(stack)-1]
		}
		stack = append(stack, n)
		return true
	})
	return parents
}

func enclosingFunc(parents map[ast.Node]ast.Node, n ast.Node) *ast.FuncDecl {
	for p := parents[n]; p != nil; p = parents[p] {
		if fd, ok := p.(*ast.FuncDecl); ok {
			return fd
		}
	}
	return nil
}

// linkHandlers attaches the implementation location to each operation.
func (r *Repo) linkHandlers() {
	for _, op := range r.Operations {
		if op.Stub {
			continue
		}
		pkg := r.pkgs[op.PkgDir]
		if pkg == nil {
			op.Notes = append(op.Notes, "provider package not parsed")
			continue
		}
		fn := findFunc(pkg, op.Receiver, op.Handler)
		if fn == nil {
			op.Notes = append(op.Notes, "handler method not found: "+op.Handler)
			r.Anomalies = append(r.Anomalies, &Anomaly{
				Kind: "orphan-handler", Service: op.Service,
				Detail: op.ProviderPrefix + "." + op.Action + " → " + op.Handler,
				File:   op.RouteFile, Line: op.RouteLine,
			})
			continue
		}
		op.File = fn.File.Rel
		op.Line = fn.Line
	}
}

func findFunc(pkg *Package, recv, name string) *FuncInfo {
	if name == "" || name == "<func literal>" {
		return nil
	}
	cands := pkg.Funcs[name]
	if len(cands) == 0 {
		return nil
	}
	if recv != "" {
		for _, f := range cands {
			if f.Recv == recv {
				return f
			}
		}
	}
	return cands[0]
}

// handlerFunc returns the implementation of an operation.
func (r *Repo) handlerFunc(op *Operation) *FuncInfo {
	pkg := r.pkgs[op.PkgDir]
	if pkg == nil {
		return nil
	}
	return findFunc(pkg, op.Receiver, op.Handler)
}

// ── Reachability and request analysis ─────────────────────────────────────────

// reachable returns fn plus every same-package function/method it can call,
// transitively (bounded). It is how handler checks see helpers such as
// parseTags or snsTopicAttributes instead of only the top-level method.
func reachable(fn *FuncInfo, maxDepth int) []*FuncInfo {
	if fn == nil {
		return nil
	}
	pkg := fn.Pkg
	seen := map[string]bool{}
	var out []*FuncInfo
	var walk func(*FuncInfo, int)
	walk = func(f *FuncInfo, depth int) {
		if f == nil || seen[f.File.Rel+":"+strconv.Itoa(f.Line)+":"+f.Name] || depth > maxDepth {
			return
		}
		seen[f.File.Rel+":"+strconv.Itoa(f.Line)+":"+f.Name] = true
		out = append(out, f)
		ast.Inspect(f.Decl.Body, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if !ok {
				return true
			}
			name := ""
			switch fun := call.Fun.(type) {
			case *ast.Ident:
				name = fun.Name
			case *ast.SelectorExpr:
				name = fun.Sel.Name
			}
			if name == "" {
				return true
			}
			for _, cand := range pkg.Funcs[name] {
				walk(cand, depth+1)
			}
			return true
		})
	}
	walk(fn, 0)
	return out
}

// collectParamReads finds request keys read through nr.Params / params.
func collectParamReads(fns []*FuncInfo) []ParamRead {
	var out []ParamRead
	seen := map[string]bool{}
	add := func(key string, fi *FileInfo, line int) {
		if key == "" || seen[key+"|"+fi.Rel+":"+strconv.Itoa(line)] {
			return
		}
		seen[key+"|"+fi.Rel+":"+strconv.Itoa(line)] = true
		out = append(out, ParamRead{Key: key, File: fi, Line: line})
	}
	for _, fn := range fns {
		ast.Inspect(fn.Decl.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.IndexExpr:
				if !isParamsExpr(x.X) {
					return true
				}
				if key := basicString(x.Index); key != "" {
					add(key, fn.File, lineOf(fn.Pkg, fn.File, x.Pos()))
				}
			case *ast.CallExpr:
				hasParams := false
				for _, a := range x.Args {
					if isParamsExpr(a) || containsParamsExpr(a) {
						hasParams = true
						break
					}
				}
				if !hasParams {
					return true
				}
				name := callName(x)
				if strings.Contains(strings.ToLower(name), "tag") {
					add("Tags", fn.File, lineOf(fn.Pkg, fn.File, x.Pos()))
				}
				for _, a := range x.Args {
					if isParamsExpr(a) || containsParamsExpr(a) {
						continue
					}
					if key := basicString(a); key != "" && looksLikeParamKey(key) {
						add(key, fn.File, lineOf(fn.Pkg, fn.File, x.Pos()))
					}
				}
			}
			return true
		})
	}
	return out
}

func containsParamsExpr(e ast.Expr) bool {
	found := false
	ast.Inspect(e, func(n ast.Node) bool {
		if x, ok := n.(*ast.IndexExpr); ok && isParamsExpr(x.X) {
			found = true
		}
		if id, ok := n.(*ast.Ident); ok && id.Name == "params" {
			found = true
		}
		return !found
	})
	return found
}

func isParamsExpr(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.Ident:
		return x.Name == "params"
	case *ast.SelectorExpr:
		return x.Sel.Name == "Params"
	}
	return false
}

func callName(c *ast.CallExpr) string {
	switch f := c.Fun.(type) {
	case *ast.Ident:
		return f.Name
	case *ast.SelectorExpr:
		return f.Sel.Name
	}
	return ""
}

// looksLikeParamKey reports whether a map key looks like a request parameter
// name. UpperCamelCase keys (the Query and most JSON APIs) qualify, as do
// lowerCamelCase keys (JSON APIs such as redshift-serverless whose wire members
// start lowercase): a lowercase-first key counts only when it has an internal
// uppercase letter, so all-lowercase helper keys ("key", "value", "status") are
// still treated as internal normalization.
func looksLikeParamKey(s string) bool {
	if s == "" || len(s) > 80 || strings.ContainsAny(s, " \t\n{}[]()/%") {
		return false
	}
	for i, r := range s {
		if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-') {
			return false
		}
		if i > 0 && r >= 'A' && r <= 'Z' {
			return true
		}
	}
	c := s[0]
	return c >= 'A' && c <= 'Z'
}

// collectWriteTokens returns every name that can persist or return a value:
// struct/map literal keys and selector targets on the left of an assignment.
func collectWriteTokens(fns []*FuncInfo) map[string]bool {
	out := map[string]bool{}
	for _, fn := range fns {
		ast.Inspect(fn.Decl.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CompositeLit:
				for _, e := range x.Elts {
					kv, ok := e.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					switch k := kv.Key.(type) {
					case *ast.Ident:
						out[normalize(k.Name)] = true
					case *ast.BasicLit:
						if k.Kind == token.STRING {
							out[normalize(basicString(k))] = true
						}
					}
				}
			case *ast.AssignStmt:
				for _, lhs := range x.Lhs {
					switch l := lhs.(type) {
					case *ast.SelectorExpr:
						out[normalize(l.Sel.Name)] = true
					case *ast.IndexExpr:
						if key := basicString(l.Index); key != "" {
							out[normalize(key)] = true
						}
					}
				}
			case *ast.CallExpr:
				// json.Marshal(nr.Params) or saveEntry(..., nr.Params) stores
				// the whole request map without named fields.
				if callName(x) == "Marshal" || callName(x) == "saveEntry" || callName(x) == "Upsert" {
					for _, a := range x.Args {
						if isParamsExpr(a) {
							out["*raw-params*"] = true
						}
					}
				}
			}
			return true
		})
	}
	return out
}

// collectTagUsage reports whether the handler reads tags from the request and
// whether any reachable code path persists or returns them.
func collectTagUsage(fns []*FuncInfo, reads []ParamRead) (read, persisted bool) {
	for _, pr := range reads {
		if pr.Key == "Tags" || pr.Key == "TagSpecifications" {
			read = true
		}
	}
	for _, fn := range fns {
		ast.Inspect(fn.Decl.Body, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				name := strings.ToLower(callName(x))
				if strings.Contains(name, "tag") && (strings.HasPrefix(name, "apply") ||
					strings.HasPrefix(name, "save") || strings.HasPrefix(name, "put") ||
					strings.HasPrefix(name, "addtag") || strings.HasPrefix(name, "settag") ||
					strings.HasPrefix(name, "updatetag") || strings.HasPrefix(name, "storetag") ||
					strings.HasPrefix(name, "persisttag") ||
					name == "tagresource" || name == "createtags" || name == "addtags") {
					persisted = true
				}
			case *ast.CompositeLit:
				for _, e := range x.Elts {
					kv, ok := e.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key := basicString(kv.Key)
					if key == "" {
						key = identName(kv.Key)
					}
					if strings.Contains(strings.ToLower(key), "tag") {
						persisted = true
					}
				}
			case *ast.AssignStmt:
				for _, lhs := range x.Lhs {
					if sel, ok := lhs.(*ast.SelectorExpr); ok &&
						strings.Contains(strings.ToLower(sel.Sel.Name), "tag") {
						persisted = true
					}
				}
			}
			return true
		})
	}
	return read, persisted
}

func lineOf(pkg *Package, fi *FileInfo, pos token.Pos) int {
	if pkg.Fset == nil {
		return 0
	}
	return pkg.Fset.Position(pos).Line
}

// ── Small AST helpers ─────────────────────────────────────────────────────────

func basicString(e ast.Expr) string {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return ""
	}
	s, err := strconv.Unquote(lit.Value)
	if err != nil {
		return ""
	}
	return s
}

func stringList(e ast.Expr) []string {
	cl, ok := e.(*ast.CompositeLit)
	if !ok {
		return nil
	}
	var out []string
	for _, el := range cl.Elts {
		if s := basicString(el); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func relPath(root, path string) string {
	rel, err := filepath.Rel(root, path)
	if err != nil {
		return filepath.ToSlash(path)
	}
	return filepath.ToSlash(rel)
}

func normalize(s string) string {
	var b strings.Builder
	for _, c := range s {
		if c >= 'A' && c <= 'Z' {
			b.WriteRune(c + ('a' - 'A'))
		} else if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') {
			b.WriteRune(c)
		}
	}
	return b.String()
}

var splitCamel = func(s string) []string {
	var out []string
	var cur strings.Builder
	for _, c := range s {
		if c >= 'A' && c <= 'Z' && cur.Len() > 0 {
			out = append(out, cur.String())
			cur.Reset()
		}
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			cur.WriteRune(c)
		}
	}
	if cur.Len() > 0 {
		out = append(out, cur.String())
	}
	return out
}

func words(s string) []string {
	var out []string
	for _, w := range splitCamel(s) {
		out = append(out, strings.ToLower(w))
	}
	return out
}
