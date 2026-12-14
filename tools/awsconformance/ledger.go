package main

import (
	"encoding/csv"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Disposition values allowed for a known gap and for a ledger row with a gap.
const (
	DispFix        = "fix"
	DispNoFix      = "no fix"
	DispOutOfScope = "out of scope"
	DispNone       = "none"
)

// GapEntry is one hand-maintained known-gap disposition.
type GapEntry struct {
	ID          string `json:"id"`
	Service     string `json:"service,omitempty"`
	Operation   string `json:"operation,omitempty"` // "Prefix.Action"; empty = service-wide
	AC          string `json:"ac,omitempty"`
	Disposition string `json:"disposition"`
	Owner       string `json:"owner"`
	ReviewBy    string `json:"review_by"` // YYYY-MM-DD
	Reason      string `json:"reason"`
}

// Dispositions is the committed dispositions.json.
type Dispositions struct {
	Gaps []GapEntry `json:"gaps"`
}

func loadDispositions(path string) (*Dispositions, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read dispositions: %w", err)
	}
	var d Dispositions
	if err := json.Unmarshal(raw, &d); err != nil {
		return nil, fmt.Errorf("parse dispositions: %w", err)
	}
	return &d, nil
}

// ledgerRow is one service × operation ledger entry.
type ledgerRow struct {
	Service     string
	Prefix      string
	Operation   string
	Tier        string
	Readback    string // terraform | sdk | none
	Restart     string // yes | no
	GapID       string
	Disposition string
	Owner       string
	ReviewBy    string
}

// restartTestedServices are the services whose state has a dedicated process
// restart test (memory + PostgreSQL) beyond the Terraform fixture's restart
// step.
var restartTestedServices = map[string]bool{
	"lambda":         true,
	"events":         true,
	"rds":            true,
	"route53":        true,
	"iam":            true,
	"secretsmanager": true,
	"ssm":            true,
}

// sdkCoveredOperations reads the committed round-trip checklist and returns the
// set of "Service.Action" operations it exercises (both create and read sides).
func sdkCoveredOperations(root string, services []*Service) map[string]bool {
	out := map[string]bool{}
	sigToPrefix := map[string]string{}
	for _, s := range services {
		sigToPrefix[s.SigV4Name] = s.ProviderPrefix
	}
	path := filepath.Join(root, "tests/integration/aws/roundtrip/checklist.json")
	raw, err := os.ReadFile(path)
	if err != nil {
		return out
	}
	var checklist struct {
		Operations map[string]struct {
			ID string `json:"-"`
		} `json:"operations"`
	}
	if err := json.Unmarshal(raw, &checklist); err != nil {
		return out
	}
	for key := range checklist.Operations {
		parts := strings.SplitN(key, ".", 2)
		if len(parts) != 2 {
			continue
		}
		prefix := sigToPrefix[parts[0]]
		if prefix == "" {
			continue
		}
		out[prefix+"."+parts[1]] = true
	}
	return out
}

// buildLedger produces the deterministic ledger rows from the parsed repo and
// the dispositions file.
func (r *Repo) buildLedger(d *Dispositions, root string) []ledgerRow {
	sdk := sdkCoveredOperations(root, r.Services)
	// Gap lookup by exact operation, service-wide gaps are not attached to rows
	// unless the entry names the operation.
	byOp := map[string]GapEntry{}
	for _, g := range d.Gaps {
		if g.Operation == "" {
			continue
		}
		key := g.Service + "|" + g.Operation
		byOp[key] = g
	}
	rows := make([]ledgerRow, 0, len(r.Operations))
	for _, op := range r.Operations {
		opID := op.ProviderPrefix + "." + op.Action
		readback := "none"
		if op.Terraform {
			readback = "terraform"
		} else if sdk[opID] {
			readback = "sdk"
		}
		restart := "no"
		if op.Terraform || restartTestedServices[op.Service] {
			restart = "yes"
		}
		row := ledgerRow{
			Service:     op.Service,
			Prefix:      op.ProviderPrefix,
			Operation:   opID,
			Tier:        r.serviceTier(op.Service),
			Readback:    readback,
			Restart:     restart,
			Disposition: DispNone,
		}
		if g, ok := byOp[op.Service+"|"+opID]; ok {
			row.GapID = g.ID
			row.Disposition = g.Disposition
			row.Owner = g.Owner
			row.ReviewBy = g.ReviewBy
		}
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Service != rows[j].Service {
			return rows[i].Service < rows[j].Service
		}
		return rows[i].Operation < rows[j].Operation
	})
	return rows
}

func (r *Repo) serviceTier(name string) string {
	if s, ok := r.byService[name]; ok && s.Tier != "" {
		return s.Tier
	}
	return "unknown"
}

// ledgerCSV renders the ledger as CSV bytes.
func ledgerCSV(rows []ledgerRow) ([]byte, error) {
	var b strings.Builder
	w := csv.NewWriter(&b)
	if err := w.Write([]string{
		"service", "provider_prefix", "operation", "implementation_tier",
		"readback_test", "restart_test", "known_gap_id", "disposition", "owner", "review_by",
	}); err != nil {
		return nil, err
	}
	for _, row := range rows {
		if err := w.Write([]string{
			row.Service, row.Prefix, row.Operation, row.Tier,
			row.Readback, row.Restart, row.GapID, row.Disposition, row.Owner, row.ReviewBy,
		}); err != nil {
			return nil, err
		}
	}
	w.Flush()
	return []byte(b.String()), w.Error()
}

// validateDispositions checks the disposition register against the scan and the
// review clock. It returns a list of human-readable problems.
func validateDispositions(d *Dispositions, findings []*Finding, today time.Time) []string {
	var problems []string
	seen := map[string]bool{}
	byFind := map[string]bool{}
	for _, g := range d.Gaps {
		if g.ID == "" {
			problems = append(problems, "gap entry has no id")
			continue
		}
		if seen[g.ID] {
			problems = append(problems, fmt.Sprintf("gap %s is duplicated", g.ID))
		}
		seen[g.ID] = true
		switch g.Disposition {
		case DispFix, DispNoFix, DispOutOfScope:
		default:
			problems = append(problems, fmt.Sprintf("gap %s has invalid disposition %q", g.ID, g.Disposition))
		}
		if strings.TrimSpace(g.Owner) == "" {
			problems = append(problems, fmt.Sprintf("gap %s has no owner", g.ID))
		}
		if g.ReviewBy == "" {
			problems = append(problems, fmt.Sprintf("gap %s has no review_by date", g.ID))
		} else if t, err := time.Parse("2006-01-02", g.ReviewBy); err != nil {
			problems = append(problems, fmt.Sprintf("gap %s has invalid review_by %q", g.ID, g.ReviewBy))
		} else if t.Before(today) {
			problems = append(problems, fmt.Sprintf("gap %s review expired on %s", g.ID, g.ReviewBy))
		}
		if strings.TrimSpace(g.Reason) == "" {
			problems = append(problems, fmt.Sprintf("gap %s has no reason", g.ID))
		}
		byFind[g.Service+"|"+g.Operation+"|"+g.AC] = true
		byFind[g.Service+"|"+g.Operation] = true
	}
	for _, f := range findings {
		service := f.Service
		if service == "" {
			service = "unknown"
		}
		if !byFind[service+"|"+f.Operation+"|"+f.AC] &&
			!byFind[service+"|"+f.Operation] &&
			!byFind["|*|"+f.AC] {
			problems = append(problems, fmt.Sprintf("finding %s (%s) has no disposition in dispositions.json", f.Operation, f.AC))
		}
	}
	return problems
}

// validateLedger checks the structural invariants of the generated ledger.
func validateLedger(rows []ledgerRow, d *Dispositions, repo *Repo) []string {
	var problems []string
	ids := map[string]bool{}
	for _, g := range d.Gaps {
		ids[g.ID] = true
	}
	for _, row := range rows {
		if row.Service == "" || strings.HasPrefix(row.Service, "(") {
			problems = append(problems, fmt.Sprintf("operation %s is unclassified", row.Operation))
		}
		switch row.Disposition {
		case DispNone, DispFix, DispNoFix, DispOutOfScope:
		default:
			problems = append(problems, fmt.Sprintf("%s has invalid disposition %q", row.Operation, row.Disposition))
		}
		if row.GapID != "" && !ids[row.GapID] {
			problems = append(problems, fmt.Sprintf("%s references unknown gap %s", row.Operation, row.GapID))
		}
	}
	for _, a := range repo.Anomalies {
		problems = append(problems, fmt.Sprintf("inventory anomaly: %s %s (%s)", a.Kind, a.Service, a.Detail))
	}
	return problems
}

// writeLedger emits docs/aws/conformance/ledger.csv.
func (r *Repo) writeLedger(path string, d *Dispositions, root string) error {
	rows := r.buildLedger(d, root)
	data, err := ledgerCSV(rows)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, 0o644)
}
