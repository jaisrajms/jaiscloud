package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
)

// Summary is the machine-readable roll-up used by the report and the CLI.
type Summary struct {
	Services            int            `json:"services"`
	Operations          int            `json:"operations"`
	Findings            int            `json:"findings"`
	FindingsByAC        map[string]int `json:"findingsByAC"`
	FindingsBySeverity  map[string]int `json:"findingsBySeverity"`
	UnclassifiedRoutes  int            `json:"unclassifiedRoutes"`
	DuplicateRoutes     int            `json:"duplicateRoutes"`
	OrphanHandlers      int            `json:"orphanHandlers"`
	TerraformBlocks     int            `json:"terraformBlocks"`
	TerraformServices   int            `json:"terraformServices"`
	CFNHandlers         int            `json:"cfnHandlers"`
	UnitCoverage        int            `json:"unitCoverage"`
	IntegrationCoverage int            `json:"integrationCoverage"`
}

func (r *Repo) summary() Summary {
	s := Summary{
		Services:           len(r.Services),
		Operations:         len(r.Operations),
		Findings:           len(r.Findings),
		FindingsByAC:       map[string]int{},
		FindingsBySeverity: map[string]int{},
	}
	for _, f := range r.Findings {
		s.FindingsByAC[f.AC]++
		s.FindingsBySeverity[f.Severity]++
	}
	for _, a := range r.Anomalies {
		switch a.Kind {
		case "unclassified-route":
			s.UnclassifiedRoutes++
		case "duplicate-route":
			s.DuplicateRoutes++
		case "orphan-handler":
			s.OrphanHandlers++
		}
	}
	tf, blocks := r.terraformCases()
	s.TerraformBlocks = blocks
	s.TerraformServices = len(tf)
	s.CFNHandlers = len(r.cfnRows())
	for _, op := range r.Operations {
		if op.UnitTest {
			s.UnitCoverage++
		}
		if op.IntegrationTest {
			s.IntegrationCoverage++
		}
	}
	return s
}

func (s Summary) percent(n int) string {
	if s.Operations == 0 {
		return "0%"
	}
	return strconv.Itoa(n*100/s.Operations) + "%"
}

// writeInventory emits docs/aws/conformance/inventory.csv.
func (r *Repo) writeInventory(path string) error {
	if err := os.MkdirAll(dirOf(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	w := csv.NewWriter(f)
	defer w.Flush()
	if err := w.Write([]string{
		"service", "provider_prefix", "operation", "implementation_tier",
		"has_unit_test", "has_integration_test", "has_terraform_case", "notes",
	}); err != nil {
		return err
	}
	ops := append([]*Operation(nil), r.Operations...)
	sort.Slice(ops, func(i, j int) bool {
		if ops[i].Service != ops[j].Service {
			return ops[i].Service < ops[j].Service
		}
		if ops[i].ProviderPrefix != ops[j].ProviderPrefix {
			return ops[i].ProviderPrefix < ops[j].ProviderPrefix
		}
		return ops[i].Action < ops[j].Action
	})
	covered := map[string]bool{}
	for _, op := range ops {
		covered[op.Service] = true
	}
	for _, op := range ops {
		svc := op.Service
		if svc == "" {
			svc = "(unclassified)"
		}
		tier := "metadata"
		if s := r.byService[op.Service]; s != nil && s.Tier != "" {
			tier = s.Tier
		}
		notes := []string{}
		if op.File != "" {
			notes = append(notes, fmt.Sprintf("handler=%s:%d", op.File, op.Line))
		}
		if op.RouteFile != "" {
			notes = append(notes, fmt.Sprintf("route=%s:%d", op.RouteFile, op.RouteLine))
		}
		if len(op.TerraformTypes) > 0 {
			notes = append(notes, "tf="+strings.Join(op.TerraformTypes, "|"))
		}
		notes = append(notes, op.Notes...)
		row := []string{
			svc, op.ProviderPrefix, op.Action, tier,
			yesNo(op.UnitTest), yesNo(op.IntegrationTest), yesNo(op.Terraform),
			strings.Join(notes, "; "),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	var empty []*Service
	for _, svc := range r.Services {
		if !covered[svc.SigV4Name] {
			empty = append(empty, svc)
		}
	}
	sort.Slice(empty, func(i, j int) bool { return empty[i].SigV4Name < empty[j].SigV4Name })
	for _, svc := range empty {
		row := []string{
			svc.SigV4Name, svc.ProviderPrefix, "(none)", svc.Tier,
			"no", "no", "no",
			fmt.Sprintf("declared in %s:%d but has no registered provider route", svc.File, svc.Line),
		}
		if err := w.Write(row); err != nil {
			return err
		}
	}
	return w.Error()
}

func yesNo(b bool) string {
	if b {
		return "yes"
	}
	return "no"
}

func dirOf(path string) string {
	i := strings.LastIndexAny(path, `/\`)
	if i < 0 {
		return "."
	}
	return path[:i]
}

// ── Findings ordering ─────────────────────────────────────────────────────────

func severityRank(s string) int {
	switch s {
	case SevCritical:
		return 4
	case SevHigh:
		return 3
	case SevMedium:
		return 2
	case SevLow:
		return 1
	}
	return 0
}

func confidenceRank(s string) int {
	switch s {
	case ConfHigh:
		return 3
	case ConfMedium:
		return 2
	case ConfLow:
		return 1
	}
	return 0
}

func (r *Repo) rankedFindings() []*Finding {
	out := append([]*Finding(nil), r.Findings...)
	sort.SliceStable(out, func(i, j int) bool {
		a, b := out[i], out[j]
		sa := severityRank(a.Severity)*10 + confidenceRank(a.Confidence)
		sb := severityRank(b.Severity)*10 + confidenceRank(b.Confidence)
		if sa != sb {
			return sa > sb
		}
		if a.AC != b.AC {
			return a.AC < b.AC
		}
		if a.Service != b.Service {
			return a.Service < b.Service
		}
		if a.Operation != b.Operation {
			return a.Operation < b.Operation
		}
		if a.File != b.File {
			return a.File < b.File
		}
		return a.Line < b.Line
	})
	return out
}

var acTitles = map[string]string{
	ACCreateSemantics: "create semantics",
	ACFieldRoundTrip:  "field round-trip",
	ACIdentity:        "identity and references",
	ACTags:            "tags",
	ACState:           "state and status",
	ACPersistence:     "persistence",
	ACUpdate:          "update semantics",
	ACCloudFormation:  "CloudFormation parity",
	ACErrors:          "errors and validation",
	ACDefaults:        "defaults and omission",
}

// ── Gap report ────────────────────────────────────────────────────────────────

func (r *Repo) writeGapReport(path string, d *Dispositions) error {
	if err := os.MkdirAll(dirOf(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	s := r.summary()
	var b strings.Builder

	b.WriteString("# AWS conformance gap report\n\n")
	b.WriteString("Generated by `tools/awsconformance` from the AWS tree. This file is committed and\n")
	b.WriteString("deterministic: run `make aws-conformance` and commit the regenerated copy when the\n")
	b.WriteString("surface changes. It contains static findings only; the dynamic proof lives in the\n")
	b.WriteString("Terraform and SDK round-trip suites.\n\n")

	b.WriteString("## Summary\n\n")
	b.WriteString("| Metric | Value |\n|---|---|\n")
	fmt.Fprintf(&b, "| Services inventoried | %d |\n", s.Services)
	fmt.Fprintf(&b, "| Registered operations | %d |\n", s.Operations)
	fmt.Fprintf(&b, "| Findings | %d |\n", s.Findings)
	fmt.Fprintf(&b, "| Terraform resource blocks / services | %d / %d |\n", s.TerraformBlocks, s.TerraformServices)
	fmt.Fprintf(&b, "| Registered CloudFormation handlers | %d |\n", s.CFNHandlers)
	fmt.Fprintf(&b, "| Operations with a unit test | %d (%s) |\n", s.UnitCoverage, s.percent(s.UnitCoverage))
	fmt.Fprintf(&b, "| Operations referenced by an integration test | %d (%s) |\n", s.IntegrationCoverage, s.percent(s.IntegrationCoverage))
	fmt.Fprintf(&b, "| Unclassified route prefixes | %d |\n", s.UnclassifiedRoutes)
	fmt.Fprintf(&b, "| Duplicate route definitions | %d |\n", s.DuplicateRoutes)
	fmt.Fprintf(&b, "| Orphan handler references | %d |\n", s.OrphanHandlers)

	b.WriteString("\n### Findings by AC ID\n\n")
	b.WriteString("| AC | Area | Findings | High+critical |\n|---|---|---:|---:|\n")
	for _, ac := range []string{ACCreateSemantics, ACFieldRoundTrip, ACIdentity, ACTags, ACState, ACPersistence, ACUpdate, ACCloudFormation, ACErrors, ACDefaults} {
		high := 0
		for _, f := range r.Findings {
			if f.AC == ac && (f.Severity == SevHigh || f.Severity == SevCritical) {
				high++
			}
		}
		fmt.Fprintf(&b, "| %s | %s | %d | %d |\n", ac, acTitles[ac], s.FindingsByAC[ac], high)
	}

	b.WriteString("\n### Findings by severity\n\n")
	b.WriteString("| Severity | Findings |\n|---|---:|\n")
	for _, sev := range []string{SevCritical, SevHigh, SevMedium, SevLow} {
		fmt.Fprintf(&b, "| %s | %d |\n", sev, s.FindingsBySeverity[sev])
	}
	zero := []string{}
	for _, ac := range []string{ACFieldRoundTrip, ACTags, ACState, ACPersistence, ACErrors} {
		if s.FindingsByAC[ac] == 0 {
			zero = append(zero, ac)
		}
	}
	if len(zero) > 0 {
		fmt.Fprintf(&b, "\nZero-finding checks: %s. They remain enabled as regression guards and are\n", strings.Join(zero, ", "))
		b.WriteString("exercised by the scanner's fixture tests; zero means the mechanical pattern was not\n")
		b.WriteString("found, not that the behavior class is fully proven.\n")
	}

	b.WriteString("\n## Top ranked findings\n\n")
	b.WriteString("Ranking: severity, then confidence, then AC ID. The full per-AC list follows.\n\n")
	b.WriteString("| # | AC | Severity | Service | Operation | Finding | Evidence | Wave |\n")
	b.WriteString("|---:|---|---|---|---|---|---|---|\n")
	ranked := r.rankedFindings()
	limit := 60
	if len(ranked) < limit {
		limit = len(ranked)
	}
	for i := 0; i < limit; i++ {
		f := ranked[i]
		fmt.Fprintf(&b, "| %d | %s | %s | %s | %s | %s | %s | %s |\n",
			i+1, f.AC, f.Severity, md(f.Service), md(f.Operation), md(f.Summary), md(shorten(f.Evidence, 90)), f.Wave)
	}
	if len(ranked) > limit {
		fmt.Fprintf(&b, "\n_%d further findings are listed by AC below._\n", len(ranked)-limit)
	}

	b.WriteString("\n## Service coverage\n\n")
	b.WriteString("| Service | Tier | Ops | Unit | Integration | Terraform |\n|---|---|---:|---:|---:|---:|\n")
	type svcRow struct {
		name        string
		tier        string
		ops         int
		unit, integ int
		tf          bool
	}
	rows := map[string]*svcRow{}
	for _, op := range r.Operations {
		name := op.Service
		if name == "" {
			name = "(unclassified)"
		}
		row := rows[name]
		if row == nil {
			row = &svcRow{name: name}
			if svc := r.byService[op.Service]; svc != nil {
				row.tier = svc.Tier
			}
			rows[name] = row
		}
		row.ops++
		if op.UnitTest {
			row.unit++
		}
		if op.IntegrationTest {
			row.integ++
		}
		if op.Terraform {
			row.tf = true
		}
	}
	var names []string
	for name := range rows {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		row := rows[name]
		fmt.Fprintf(&b, "| %s | %s | %d | %d | %d | %s |\n",
			row.name, row.tier, row.ops, row.unit, row.integ, yesNo(row.tf))
	}

	b.WriteString("\n### CloudFormation handler coverage\n\n")
	b.WriteString("| Resource type | Constructor | Properties read | Params sent | Provider actions |\n")
	b.WriteString("|---|---|---:|---:|---|\n")
	for _, row := range r.cfnRows() {
		fmt.Fprintf(&b, "| %s | %s | %d | %d | %s |\n",
			row.ResourceType, row.Constructor, row.Properties, row.SentParams, md(strings.Join(row.Actions, ", ")))
	}

	b.WriteString("\n### Coverage gaps\n\n")
	var noUnit, noInteg, noTF []string
	for _, name := range names {
		row := rows[name]
		if row.unit == 0 {
			noUnit = append(noUnit, row.name)
		}
		if row.integ == 0 {
			noInteg = append(noInteg, row.name)
		}
		if !row.tf {
			noTF = append(noTF, row.name)
		}
	}
	fmt.Fprintf(&b, "- Services with no unit test: %d%s\n", len(noUnit), listSuffix(noUnit, 20))
	fmt.Fprintf(&b, "- Services with no integration test: %d%s\n", len(noInteg), listSuffix(noInteg, 20))
	fmt.Fprintf(&b, "- Services with no Terraform case: %d%s\n", len(noTF), listSuffix(noTF, 20))
	var untested []string
	for _, op := range r.Operations {
		if !op.UnitTest && !op.IntegrationTest {
			untested = append(untested, op.ProviderPrefix+"."+op.Action)
		}
	}
	sort.Strings(untested)
	fmt.Fprintf(&b, "- Operations with neither unit nor integration coverage: %d%s\n", len(untested), listSuffix(untested, 25))
	b.WriteString("\n## Findings by AC ID\n\n")
	for _, ac := range []string{ACCreateSemantics, ACFieldRoundTrip, ACIdentity, ACTags, ACState, ACPersistence, ACUpdate, ACCloudFormation, ACErrors, ACDefaults} {
		list := filterFindings(r.Findings, ac)
		if len(list) == 0 {
			continue
		}
		fmt.Fprintf(&b, "### %s — %s (%d)\n\n", ac, acTitles[ac], len(list))
		sort.SliceStable(list, func(i, j int) bool {
			if list[i].Service != list[j].Service {
				return list[i].Service < list[j].Service
			}
			if list[i].Operation != list[j].Operation {
				return list[i].Operation < list[j].Operation
			}
			return list[i].File < list[j].File
		})
		for _, f := range list {
			loc := f.File
			if f.Line > 0 {
				loc = fmt.Sprintf("%s:%d", f.File, f.Line)
			}
			op := f.Operation
			if op == "" {
				op = f.Service
			}
			fmt.Fprintf(&b, "- **%s** `%s` (%s, %s confidence) — %s  \n  evidence: %s  \n  recommended wave: %s\n",
				md(op), loc, f.Severity, f.Confidence, md(f.Summary), md(f.Evidence), f.Wave)
		}
		b.WriteString("\n")
	}

	b.WriteString("## Inventory anomalies\n\n")
	if len(r.Anomalies) == 0 {
		b.WriteString("None.\n\n")
	} else {
		b.WriteString("| Kind | Service | Detail | Location |\n|---|---|---|---|\n")
		anoms := append([]*Anomaly(nil), r.Anomalies...)
		sort.SliceStable(anoms, func(i, j int) bool {
			if anoms[i].Kind != anoms[j].Kind {
				return anoms[i].Kind < anoms[j].Kind
			}
			if anoms[i].File != anoms[j].File {
				return anoms[i].File < anoms[j].File
			}
			return anoms[i].Line < anoms[j].Line
		})
		for _, a := range anoms {
			loc := a.File
			if a.Line > 0 {
				loc = fmt.Sprintf("%s:%d", a.File, a.Line)
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s |\n", a.Kind, md(a.Service), md(a.Detail), loc)
		}
		b.WriteString("\n")
	}

	b.WriteString("## How to run\n\n")
	b.WriteString("```bash\n")
	b.WriteString("make aws-conformance        # regenerate inventory.csv and gap-report.md\n")
	b.WriteString("make test-aws-conformance   # scanner unit tests\n")
	b.WriteString("go run ./tools/awsconformance -fail-on high\n")
	b.WriteString("```\n\n")

	b.WriteString("## Static-analysis limits\n\n")
	b.WriteString("- The scanner is AST-based. It sees same-package helper calls transitively (depth 3),\n")
	b.WriteString("  not cross-package dataflow or runtime values.\n")
	b.WriteString("- A parameter counted as \"stored\" means a matching field/key appears in reachable\n")
	b.WriteString("  code; it does not prove the value equals what the caller sent.\n")
	b.WriteString("- The update-clearing check only considers slice, map, pointer and interface\n")
	b.WriteString("  fields (the types an empty request value must be able to remove).\n")
	b.WriteString("- CFN parity compares the CFN handler's explicit property reads with the provider\n")
	b.WriteString("  handler's request reads. A handler that forwards `copyProps` is skipped because\n")
	b.WriteString("  every template property reaches the provider.\n")
	b.WriteString("- Terraform coverage is inferred from the resource-type noun and lifecycle verbs;\n")
	b.WriteString("  it proves a plausible mapping, not that a specific operation executed.\n")
	b.WriteString("- Findings are review prompts. The dynamic suites (B1–B3) decide correctness.\n")

	if d != nil && len(d.Gaps) > 0 {
		b.WriteString("\n## Known-gap dispositions\n\n")
		b.WriteString("Hand-maintained in `docs/aws/conformance/dispositions.json`. Every entry needs an\n")
		b.WriteString("owner and a review date; `make check-aws-conformance` fails when a finding has no\n")
		b.WriteString("disposition, a gap has no owner, or a review is expired.\n\n")
		b.WriteString("| ID | Service | Operation | AC | Disposition | Owner | Review by | Reason |\n")
		b.WriteString("|---|---|---|---|---|---|---|---|\n")
		for _, g := range d.Gaps {
			op := g.Operation
			if op == "" {
				op = "(service-wide)"
			}
			fmt.Fprintf(&b, "| %s | %s | %s | %s | %s | %s | %s | %s |\n",
				g.ID, g.Service, md(op), g.AC, g.Disposition, md(g.Owner), g.ReviewBy, md(g.Reason))
		}
	}

	_, err = f.WriteString(b.String())
	return err
}

func filterFindings(in []*Finding, ac string) []*Finding {
	var out []*Finding
	for _, f := range in {
		if f.AC == ac {
			out = append(out, f)
		}
	}
	return out
}

func md(s string) string {
	return strings.ReplaceAll(s, "|", `\|`)
}

func shorten(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n-1] + "…"
}

// listSuffix renders up to n items after a colon, or a count when longer.
func listSuffix(items []string, n int) string {
	if len(items) == 0 {
		return ""
	}
	if len(items) > n {
		return ": " + strings.Join(items[:n], ", ") + fmt.Sprintf(", … (+%d)", len(items)-n)
	}
	return ": " + strings.Join(items, ", ")
}

// writeJSON emits the machine-readable findings ledger.
type jsonReport struct {
	Summary   Summary    `json:"summary"`
	Services  []string   `json:"services"`
	Findings  []*Finding `json:"findings"`
	Anomalies []*Anomaly `json:"anomalies"`
}

func (r *Repo) writeJSON(path string) error {
	if path == "" {
		return nil
	}
	if err := os.MkdirAll(dirOf(path), 0o755); err != nil {
		return err
	}
	var names []string
	for _, s := range r.Services {
		names = append(names, s.SigV4Name)
	}
	sort.Strings(names)
	data, err := json.MarshalIndent(jsonReport{
		Summary: r.summary(), Services: names,
		Findings: r.rankedFindings(), Anomalies: r.Anomalies,
	}, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}
