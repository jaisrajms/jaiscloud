// Command awsiamcoverage validates static IAM authorization coverage for every
// registered AWS service and every operation in the AWS conformance inventory,
// and generates docs/aws/iam-enforcement-coverage.md from the embedded
// authorization tables and the gateway/provider wiring.
//
// The Go sources are parsed with go/ast (not regular expressions) so malformed
// or partially parsed registration/hook/provider data fails the gate instead of
// silently dropping entries. Full provider-route extraction and behavioral
// coverage remain the responsibility of tools/awsconformance; this gate checks
// registered services, QueryActions and inventory-level authorization coverage.
//
// Usage:
//
//	go run ./tools/awsiamcoverage                 # regenerate the coverage matrix
//	go run ./tools/awsiamcoverage -check          # fail on coverage gaps or stale matrix
package main

import (
	"bytes"
	"encoding/csv"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/data"
)

type serviceRow struct {
	Wire           string
	Namespace      string
	Registered     bool
	InventoryOps   int
	Mapped         int
	KnownUnmapped  int
	NoAuth         int
	Permissionless int
	Uncovered      int
	ResourceHook   string
	ServiceConds   int
	RequestConds   int
	ResourceTypes  int
	ReturnedOnly   int
	ProviderWired  bool
	Note           string
}

type serviceInfo struct {
	Wire         string
	QueryActions []string
}

type inventoryRow struct {
	Service   string
	Operation string
}

// registeredWithoutInventory records the explicit justification for a
// registered wire service that intentionally has no rows in inventory.csv.
var registeredWithoutInventory = map[string]string{
	"lakeformation": "explicit built-in `lakeformation:PutDataLakeSettings` / `GetDataLakeSettings` catalog mapping; no inventory rows",
	"guardduty":     "explicit built-in GuardDuty malware protection plan and resource tagging mappings; no inventory rows",
}

func main() {
	root := flag.String("root", ".", "repository root")
	out := flag.String("out", "docs/aws/iam-enforcement-coverage.md", "coverage matrix output path")
	check := flag.Bool("check", false, "fail if coverage has gaps or the committed matrix is stale")
	flag.Parse()

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		fatal(err)
	}
	rows, gaps, totals, known, err := build(absRoot)
	if err != nil {
		fatal(err)
	}
	if len(gaps) > 0 {
		fmt.Fprintf(os.Stderr, "awsiamcoverage: %d coverage gap(s):\n", len(gaps))
		for _, gap := range gaps {
			fmt.Fprintln(os.Stderr, "  -", gap)
		}
		os.Exit(1)
	}
	content := render(rows, totals, known)
	outPath := *out
	if !filepath.IsAbs(outPath) {
		outPath = filepath.Join(absRoot, filepath.FromSlash(outPath))
	}
	if *check {
		existing, err := os.ReadFile(outPath)
		if err != nil {
			fatal(fmt.Errorf("read %s: %w", outPath, err))
		}
		if !bytes.Equal(existing, content) {
			fatal(fmt.Errorf("%s is stale; run `make aws-iam-coverage`", outPath))
		}
		fmt.Printf("awsiamcoverage: coverage complete (%d services, %d inventory operations, %d covered; %d registry-wide known-unmapped operations); matrix up to date\n",
			totals["services"], totals["inventory"], totals["covered"], totals["known_unmapped_registry"])
		return
	}
	if err := os.WriteFile(outPath, content, 0o644); err != nil {
		fatal(err)
	}
	fmt.Printf("awsiamcoverage: wrote %s (%d services, %d inventory operations, %d covered; %d registry-wide known-unmapped operations)\n",
		outPath, totals["services"], totals["inventory"], totals["covered"], totals["known_unmapped_registry"])
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "awsiamcoverage:", err)
	os.Exit(2)
}

func build(root string) ([]serviceRow, []string, map[string]int, map[string]string, error) {
	tables, err := data.Load()
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("load authz data: %w", err)
	}
	resolver, err := authz.NewResolver(tables)
	if err != nil {
		return nil, nil, nil, nil, fmt.Errorf("authz resolver: %w", err)
	}
	registeredInfos, err := parseRegisteredServices(filepath.Join(root, "internal", "aws", "adapter", "services.go"))
	if err != nil {
		return nil, nil, nil, nil, err
	}
	hooks, err := parseHooks(filepath.Join(root, "internal", "aws", "authz", "hooks.go"))
	if err != nil {
		return nil, nil, nil, nil, err
	}
	providers, err := parseProviderWiring(filepath.Join(root, "cmd", "jaiscloud-aws", "main.go"))
	if err != nil {
		return nil, nil, nil, nil, err
	}
	inventory, err := readInventory(filepath.Join(root, "docs", "aws", "conformance", "inventory.csv"))
	if err != nil {
		return nil, nil, nil, nil, err
	}

	registered := make([]string, 0, len(registeredInfos))
	registeredByName := make(map[string]serviceInfo, len(registeredInfos))
	inventoryByService := make(map[string]map[string]bool)
	for _, info := range registeredInfos {
		registered = append(registered, info.Wire)
		registeredByName[info.Wire] = info
	}
	for _, r := range inventory {
		if inventoryByService[r.Service] == nil {
			inventoryByService[r.Service] = make(map[string]bool)
		}
		inventoryByService[r.Service][r.Operation] = true
	}

	var gaps []string
	// Inventory freshness: every inventory service is registered, every
	// registered service has inventory rows or an explicit justification, and
	// every registered QueryAction appears in inventory.csv.
	inventoryServices := make([]string, 0, len(inventoryByService))
	for svc := range inventoryByService {
		inventoryServices = append(inventoryServices, svc)
	}
	sort.Strings(inventoryServices)
	for _, svc := range inventoryServices {
		if _, ok := registeredByName[svc]; !ok {
			gaps = append(gaps, fmt.Sprintf("inventory service %q is not registered in services.go (stale inventory)", svc))
		}
	}
	for _, info := range registeredInfos {
		if len(inventoryByService[info.Wire]) == 0 {
			if _, justified := registeredWithoutInventory[info.Wire]; !justified {
				gaps = append(gaps, fmt.Sprintf("registered service %q has no inventory rows (stale or incomplete inventory)", info.Wire))
			}
		}
		for _, action := range info.QueryActions {
			if !inventoryByService[info.Wire][action] {
				gaps = append(gaps, fmt.Sprintf("registered service %q QueryAction %q is absent from inventory.csv (stale inventory)", info.Wire, action))
			}
		}
	}

	byService := map[string]*serviceRow{}
	getRow := func(service string) *serviceRow {
		if row, ok := byService[service]; ok {
			return row
		}
		row := &serviceRow{Wire: service, ResourceHook: "—"}
		byService[service] = row
		return row
	}
	for _, svc := range registered {
		getRow(svc).Registered = true
	}
	for _, r := range inventory {
		getRow(r.Service)
	}

	// Validate and count every registered service against the namespace tables.
	for _, svc := range registered {
		row := getRow(svc)
		if note, ok := registeredWithoutInventory[svc]; ok && len(inventoryByService[svc]) == 0 {
			row.Note = note
		}
		ns, ok := tables.NamespaceForService(svc)
		if !ok && svc == "lakeformation" {
			ns, ok = "lakeformation", true
			for _, op := range []string{"PutDataLakeSettings", "GetDataLakeSettings"} {
				res := resolver.ResolveAction(svc, op)
				if res.Unmapped {
					gaps = append(gaps, fmt.Sprintf("registered service %s operation %s is unmapped: %s", svc, op, res.UnmappedReason))
					continue
				}
				if len(res.Actions) != 1 ||
					res.Actions[0].Action != "lakeformation:"+op ||
					!strings.HasPrefix(res.Actions[0].Resource, "arn:aws:lakeformation:") ||
					!strings.HasSuffix(res.Actions[0].Resource, ":catalog") {
					gaps = append(gaps, fmt.Sprintf("registered service %s operation %s actions = %+v; want lakeformation:%s on arn:aws:lakeformation:*:catalog", svc, op, res.Actions, op))
				}
			}
		}
		if !ok && svc == "guardduty" {
			ns, ok = "guardduty", true
			for _, op := range []string{
				"CreateMalwareProtectionPlan", "GetMalwareProtectionPlan",
				"UpdateMalwareProtectionPlan", "DeleteMalwareProtectionPlan",
				"ListMalwareProtectionPlans", "TagResource", "UntagResource",
				"ListTagsForResource",
			} {
				res := resolver.ResolveAction(svc, op)
				if res.Unmapped {
					gaps = append(gaps, fmt.Sprintf("registered service %s operation %s is unmapped: %s", svc, op, res.UnmappedReason))
					continue
				}
				if len(res.Actions) != 1 || res.Actions[0].Action != "guardduty:"+op {
					gaps = append(gaps, fmt.Sprintf("registered service %s operation %s actions = %+v; want guardduty:%s", svc, op, res.Actions, op))
				}
			}
		}
		if !ok {
			gaps = append(gaps, fmt.Sprintf("registered service %s has no authz namespace or explicit mapping", svc))
			continue
		}
		row.Namespace = ns
		if ns != "lakeformation" && ns != "guardduty" {
			hasOps := false
			for key := range tables.RequestResources.Operations {
				if strings.HasPrefix(key, ns+":") {
					hasOps = true
					break
				}
			}
			if !hasOps {
				for key := range tables.KnownUnmappedOperations() {
					if strings.HasPrefix(key, ns+":") {
						hasOps = true
						break
					}
				}
			}
			if !hasOps {
				gaps = append(gaps, fmt.Sprintf("registered service %s (namespace %s) has no mapped or known-unmapped operations", svc, ns))
			}
		}
		row.ServiceConds = len(tables.ConditionKeys.NamespaceKeys[ns])
		row.RequestConds = requestConditionKeyCount(tables, ns)
		row.ResourceTypes = len(tables.RequestResources.Resources[ns])
		for key, op := range tables.ReturnedOnlyIf.Operations {
			if strings.HasPrefix(key, ns+":") {
				row.ReturnedOnly += len(op.Fields)
			}
		}
		if hook, ok := hooks[strings.ToLower(svc)]; ok {
			row.ResourceHook = hook
		} else if hook, ok := hooks[strings.ToLower(ns)]; ok {
			row.ResourceHook = hook
		}
		row.ProviderWired = providers[strings.ToLower(ns)] || providers[strings.ToLower(svc)]
	}

	// Validate every inventory operation through the same resolver used at runtime.
	for _, r := range inventory {
		row := getRow(r.Service)
		if row.Namespace == "" {
			if ns, ok := tables.NamespaceForService(r.Service); ok {
				row.Namespace = ns
			}
		}
		row.InventoryOps++
		res := resolver.ResolveAction(r.Service, r.Operation)
		switch {
		case res.NoAuth:
			row.NoAuth++
		case res.Permissionless:
			row.Permissionless++
		case res.Unmapped && res.KnownUnmapped:
			row.KnownUnmapped++
		case res.Unmapped:
			row.Uncovered++
			gaps = append(gaps, fmt.Sprintf("%s:%s unmapped without an explicit known-unmapped reason: %s", r.Service, r.Operation, res.UnmappedReason))
		default:
			row.Mapped++
			if len(res.Actions) == 0 {
				gaps = append(gaps, fmt.Sprintf("%s:%s resolved no action/resource pairs", r.Service, r.Operation))
			}
			if res.Mapping != nil {
				found := false
				for _, pair := range res.Actions {
					if pair.Action == res.Mapping.Action && pair.Resource != "" {
						found = true
						break
					}
				}
				if !found {
					gaps = append(gaps, fmt.Sprintf("%s:%s missing primary action %s", r.Service, r.Operation, res.Mapping.Action))
				}
			}
		}
	}

	rows := make([]serviceRow, 0, len(byService))
	for _, row := range byService {
		rows = append(rows, *row)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].Wire < rows[j].Wire })

	known := tables.KnownUnmappedOperations()
	totals := map[string]int{
		"services":                 len(rows),
		"registered":               0,
		"inventory":                0,
		"mapped":                   0,
		"known_unmapped_inventory": 0,
		"known_unmapped_registry":  len(known),
		"no_auth":                  0,
		"permissionless":           0,
		"uncovered":                0,
		"covered":                  0,
		"returned_only_operations": 0,
		"returned_only_fields":     0,
	}
	for _, op := range tables.ReturnedOnlyIf.Operations {
		totals["returned_only_operations"]++
		totals["returned_only_fields"] += len(op.Fields)
	}
	for _, row := range rows {
		if row.Registered {
			totals["registered"]++
		}
		totals["inventory"] += row.InventoryOps
		totals["mapped"] += row.Mapped
		totals["known_unmapped_inventory"] += row.KnownUnmapped
		totals["no_auth"] += row.NoAuth
		totals["permissionless"] += row.Permissionless
		totals["uncovered"] += row.Uncovered
	}
	totals["covered"] = totals["mapped"] + totals["known_unmapped_inventory"] + totals["no_auth"] + totals["permissionless"]
	return rows, gaps, totals, known, nil
}

func stringLiteral(expr ast.Expr) (string, bool) {
	lit, ok := expr.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return "", false
	}
	s, err := strconv.Unquote(lit.Value)
	if err != nil {
		return "", false
	}
	return s, true
}

func stringSliceLiteral(expr ast.Expr) ([]string, bool) {
	cl, ok := expr.(*ast.CompositeLit)
	if !ok {
		return nil, false
	}
	out := make([]string, 0, len(cl.Elts))
	for _, elt := range cl.Elts {
		s, ok := stringLiteral(elt)
		if !ok {
			return nil, false
		}
		out = append(out, s)
	}
	return out, true
}

func parseRegisteredServices(path string) ([]serviceInfo, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	var out []serviceInfo
	seen := map[string]bool{}
	var errs []string
	found := false
	ast.Inspect(f, func(n ast.Node) bool {
		vs, ok := n.(*ast.ValueSpec)
		if !ok {
			return true
		}
		for i, name := range vs.Names {
			if name.Name != "awsServices" {
				continue
			}
			found = true
			if i >= len(vs.Values) {
				errs = append(errs, "awsServices has no value")
				continue
			}
			cl, ok := vs.Values[i].(*ast.CompositeLit)
			if !ok {
				errs = append(errs, "awsServices value is not a composite literal")
				continue
			}
			for idx, elt := range cl.Elts {
				comp, ok := elt.(*ast.CompositeLit)
				if !ok {
					errs = append(errs, fmt.Sprintf("awsServices[%d] is not a ServiceDescriptor literal", idx))
					continue
				}
				var svc serviceInfo
				for _, fieldExpr := range comp.Elts {
					kv, ok := fieldExpr.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					key, ok := kv.Key.(*ast.Ident)
					if !ok {
						continue
					}
					switch key.Name {
					case "SigV4Name":
						v, ok := stringLiteral(kv.Value)
						if !ok || v == "" {
							errs = append(errs, fmt.Sprintf("awsServices[%d].SigV4Name is not a non-empty string literal", idx))
							continue
						}
						svc.Wire = v
					case "QueryActions":
						vals, ok := stringSliceLiteral(kv.Value)
						if !ok {
							errs = append(errs, fmt.Sprintf("awsServices[%d].QueryActions is not a string slice literal", idx))
							continue
						}
						svc.QueryActions = vals
					}
				}
				if svc.Wire == "" {
					errs = append(errs, fmt.Sprintf("awsServices[%d] is missing SigV4Name", idx))
					continue
				}
				if seen[svc.Wire] {
					errs = append(errs, fmt.Sprintf("duplicate registered service %q", svc.Wire))
					continue
				}
				seen[svc.Wire] = true
				out = append(out, svc)
			}
		}
		return true
	})
	if len(errs) > 0 {
		return nil, fmt.Errorf("parse %s: %s", path, strings.Join(errs, "; "))
	}
	if !found {
		return nil, fmt.Errorf("parse %s: awsServices declaration not found", path)
	}
	if len(out) < 40 {
		return nil, fmt.Errorf("parse %s: parsed only %d registered services (expected at least 40)", path, len(out))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Wire < out[j].Wire })
	return out, nil
}

func parseHooks(path string) (map[string]string, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", path, err)
	}
	out := map[string]string{}
	calls := 0
	var errs []string
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok || sel.Sel.Name != "RegisterHook" {
			return true
		}
		calls++
		if len(call.Args) != 2 {
			errs = append(errs, fmt.Sprintf("RegisterHook call #%d has %d args", calls, len(call.Args)))
			return true
		}
		svc, ok := stringLiteral(call.Args[0])
		if !ok || svc == "" {
			errs = append(errs, fmt.Sprintf("RegisterHook call #%d service is not a string literal", calls))
			return true
		}
		hookCall, ok := call.Args[1].(*ast.CallExpr)
		if !ok {
			errs = append(errs, fmt.Sprintf("RegisterHook(%q) second argument is not a call", svc))
			return true
		}
		fun, ok := hookCall.Fun.(*ast.Ident)
		if !ok || fun.Name != "ResourceHookFunc" || len(hookCall.Args) != 1 {
			errs = append(errs, fmt.Sprintf("RegisterHook(%q) second argument is not ResourceHookFunc(<name>)", svc))
			return true
		}
		hookIdent, ok := hookCall.Args[0].(*ast.Ident)
		if !ok || hookIdent.Name == "" {
			errs = append(errs, fmt.Sprintf("RegisterHook(%q) hook name is not an identifier", svc))
			return true
		}
		key := strings.ToLower(svc)
		if _, dup := out[key]; dup {
			errs = append(errs, fmt.Sprintf("duplicate RegisterHook for %q", svc))
			return true
		}
		out[key] = hookIdent.Name
		return true
	})
	if len(errs) > 0 {
		return nil, fmt.Errorf("parse %s: %s", path, strings.Join(errs, "; "))
	}
	if calls == 0 || len(out) == 0 {
		return nil, fmt.Errorf("parse %s: no RegisterHook calls found", path)
	}
	return out, nil
}

func parseProviderWiring(mainPath string) (map[string]bool, error) {
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, mainPath, nil, parser.ParseComments)
	if err != nil {
		return nil, fmt.Errorf("parse %s: %w", mainPath, err)
	}
	out := map[string]bool{}
	namespaceCalls := 0
	foundLookupMap := false
	var errs []string
	ast.Inspect(f, func(n ast.Node) bool {
		if call, ok := n.(*ast.CallExpr); ok {
			if sel, ok := call.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "RegisterNamespace" {
				if len(call.Args) < 1 {
					errs = append(errs, "RegisterNamespace call has no args")
					return true
				}
				ns, ok := stringLiteral(call.Args[0])
				if ok {
					if ns == "" {
						errs = append(errs, "RegisterNamespace namespace is empty")
						return true
					}
					namespaceCalls++
					out[strings.ToLower(ns)] = true
				} else if _, identOK := call.Args[0].(*ast.Ident); !identOK {
					errs = append(errs, "RegisterNamespace namespace is neither a string literal nor a map-range identifier")
				}
				// A map-range identifier registers the keys of authzLookups,
				// which are parsed from the authzLookups assignment above.
			}
		}
		if as, ok := n.(*ast.AssignStmt); ok {
			for i, lhs := range as.Lhs {
				id, ok := lhs.(*ast.Ident)
				if !ok || id.Name != "authzLookups" || i >= len(as.Rhs) {
					continue
				}
				foundLookupMap = true
				cl, ok := as.Rhs[i].(*ast.CompositeLit)
				if !ok {
					errs = append(errs, "authzLookups assignment is not a composite literal")
					continue
				}
				for _, elt := range cl.Elts {
					kv, ok := elt.(*ast.KeyValueExpr)
					if !ok {
						errs = append(errs, "authzLookups entry is not a key/value expression")
						continue
					}
					ns, ok := stringLiteral(kv.Key)
					if !ok || ns == "" {
						errs = append(errs, "authzLookups key is not a non-empty string literal")
						continue
					}
					out[strings.ToLower(ns)] = true
				}
			}
		}
		return true
	})
	if len(errs) > 0 {
		return nil, fmt.Errorf("parse %s: %s", mainPath, strings.Join(errs, "; "))
	}
	if namespaceCalls == 0 {
		return nil, fmt.Errorf("parse %s: no resourcePolicies.RegisterNamespace calls found", mainPath)
	}
	if !foundLookupMap {
		return nil, fmt.Errorf("parse %s: authzLookups provider map not found", mainPath)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("parse %s: no provider wiring entries found", mainPath)
	}
	return out, nil
}

func readInventory(path string) ([]inventoryRow, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open inventory: %w", err)
	}
	defer f.Close()
	records, err := csv.NewReader(f).ReadAll()
	if err != nil {
		return nil, fmt.Errorf("read inventory: %w", err)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("inventory is empty")
	}
	svcIdx, opIdx := -1, -1
	for i, h := range records[0] {
		switch strings.TrimSpace(h) {
		case "service":
			svcIdx = i
		case "operation":
			opIdx = i
		}
	}
	if svcIdx < 0 || opIdx < 0 {
		return nil, fmt.Errorf("inventory header missing service/operation columns")
	}
	maxIdx := svcIdx
	if opIdx > maxIdx {
		maxIdx = opIdx
	}
	seen := map[string]bool{}
	var out []inventoryRow
	for lineNo, rec := range records[1:] {
		if len(rec) <= maxIdx {
			return nil, fmt.Errorf("inventory row %d is malformed (%d columns)", lineNo+2, len(rec))
		}
		svc := strings.TrimSpace(rec[svcIdx])
		op := strings.TrimSpace(rec[opIdx])
		if svc == "" || op == "" {
			return nil, fmt.Errorf("inventory row %d has an empty service or operation", lineNo+2)
		}
		key := svc + ":" + op
		if seen[key] {
			return nil, fmt.Errorf("inventory has duplicate operation %s", key)
		}
		seen[key] = true
		out = append(out, inventoryRow{Service: svc, Operation: op})
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("inventory has no operations")
	}
	return out, nil
}

func requestConditionKeyCount(tables *data.Data, namespace string) int {
	seen := map[string]bool{}
	prefix := namespace + ":"
	for action, keys := range tables.RequestConditionKeys.Actions {
		if !strings.HasPrefix(action, prefix) {
			continue
		}
		for _, key := range keys {
			seen[key] = true
		}
	}
	return len(seen)
}

func render(rows []serviceRow, totals map[string]int, known map[string]string) []byte {
	var b bytes.Buffer
	fmt.Fprintln(&b, "# AWS IAM authorization coverage matrix")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "Generated by `go run ./tools/awsiamcoverage`; do not edit by hand.")
	fmt.Fprintln(&b, "Run `make aws-iam-coverage` to regenerate and `make aws-iam-coverage-check` to verify.")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "Sources:")
	fmt.Fprintln(&b, "- registered AWS wire services: `internal/aws/adapter/services.go` (parsed with go/ast)")
	fmt.Fprintln(&b, "- served operations: `docs/aws/conformance/inventory.csv`")
	fmt.Fprintln(&b, "- operation/resource/condition/pass-role/route tables: `internal/aws/authz/data/`")
	fmt.Fprintln(&b, "- resource hooks: `internal/aws/authz/hooks.go` (parsed with go/ast)")
	fmt.Fprintln(&b, "- startup resource-policy/tag provider wiring: `cmd/jaiscloud-aws/main.go` (parsed with go/ast)")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "## Summary")
	fmt.Fprintln(&b)
	fmt.Fprintf(&b, "- Services in matrix: %d (%d registered in `services.go`, plus any inventory service)\n", totals["services"], totals["registered"])
	fmt.Fprintf(&b, "- Inventory operations: %d\n", totals["inventory"])
	fmt.Fprintf(&b, "  - mapped to an IAM action: %d\n", totals["mapped"])
	fmt.Fprintf(&b, "  - inventory operations explicitly known-unmapped (permissive + logged): %d\n", totals["known_unmapped_inventory"])
	fmt.Fprintf(&b, "  - unsigned/no-auth: %d\n", totals["no_auth"])
	fmt.Fprintf(&b, "  - permissionless (credentials required, no IAM grant): %d\n", totals["permissionless"])
	fmt.Fprintf(&b, "  - uncovered: %d\n", totals["uncovered"])
	fmt.Fprintf(&b, "- Covered inventory operations: %d/%d\n", totals["covered"], totals["inventory"])
	fmt.Fprintf(&b, "- Known-unmapped operations recorded in `known-unmapped.json` (registry-wide, including operations outside the inventory): %d\n", totals["known_unmapped_registry"])
	fmt.Fprintf(&b, "- Returned-only response field metadata in `iam-returned-only-if.json`: %d fields across %d operations (enforced through `authz.ResponseFieldGate` in provider/adapter response paths; see `docs/aws/iam-enforcement.md`)\n", totals["returned_only_fields"], totals["returned_only_operations"])
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "Coverage validation in this tool fails if a registered service lacks a namespace or mapped/known-unmapped operations, if its Lake Formation or GuardDuty built-in mappings do not resolve to the expected actions/resources, if any inventory operation is neither mapped nor explicitly known-unmapped, or if the service/QueryAction inventory appears stale.")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "Inventory freshness checks here are service-level: every registered service has inventory rows or an explicit justification (Lake Formation, GuardDuty), every registered QueryAction appears in `inventory.csv`, inventory services are registered, and inventory rows are unique and well-formed. Full provider-route extraction and behavioral test/Terraform coverage remain the responsibility of `tools/awsconformance` (`make test-aws-conformance`); this gate does not replace that scanner.")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "## Per-service coverage")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "| Wire service | IAM namespace | Registered | Inventory ops | Mapped | Known unmapped (inventory) | No-auth | Permissionless | Uncovered | Resource hook |")
	fmt.Fprintln(&b, "|---|---|---|---:|---:|---:|---:|---:|---:|---|")
	for _, row := range rows {
		reg := "no"
		if row.Registered {
			reg = "yes"
		}
		ns := row.Namespace
		if ns == "" {
			ns = "—"
		}
		hook := row.ResourceHook
		if hook == "" {
			hook = "—"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %s | %d | %d | %d | %d | %d | %d | %s |\n",
			row.Wire, ns, reg, row.InventoryOps, row.Mapped, row.KnownUnmapped, row.NoAuth, row.Permissionless, row.Uncovered, hook)
	}
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "## Service table and provider details")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "`Service condition keys` counts keys published for the service namespace; `Request condition keys` counts keys whose values can be read from request members; `Resource types` counts resource definitions in the operation table; `Returned-only fields` counts generated returnedOnlyIf response fields for the namespace; `Provider wired` reports a namespace provider registered at startup for resource-policy or tag lookups (see `docs/aws/iam-enforcement.md` for per-service limits).")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "| Wire service | Service condition keys | Request condition keys | Resource types | Returned-only fields | Provider wired | Notes |")
	fmt.Fprintln(&b, "|---|---:|---:|---:|---:|---|---|")
	for _, row := range rows {
		notes := "—"
		if row.Note != "" {
			notes = row.Note
		} else if row.Namespace == "" {
			notes = "no IAM namespace"
		}
		wired := "no"
		if row.ProviderWired {
			wired = "yes"
		}
		fmt.Fprintf(&b, "| `%s` | %d | %d | %d | %d | %s | %s |\n",
			row.Wire, row.ServiceConds, row.RequestConds, row.ResourceTypes, row.ReturnedOnly, wired, notes)
	}
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "## Known-unmapped operations")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "These operations are absent from the generated operation mapping and carry an explicit reason in `internal/aws/authz/data/known-unmapped.json`. At runtime they are allowed with a warning log while coverage is incomplete. This registry-wide list includes operations that are not present in the served inventory as well as the inventory operations counted above.")
	fmt.Fprintln(&b)
	fmt.Fprintln(&b, "| IAM namespace | Operation | Reason |")
	fmt.Fprintln(&b, "|---|---|---|")
	keys := make([]string, 0, len(known))
	for k := range known {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, key := range keys {
		ns, op, ok := strings.Cut(key, ":")
		if !ok {
			ns, op = key, ""
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | %s |\n", ns, op, escapeCell(known[key]))
	}
	return b.Bytes()
}

func escapeCell(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "|", "\\|"), "\n", " ")
}
