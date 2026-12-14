package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func findRoot() (string, error) {
	dir, err := os.Getwd()
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir, nil
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", fmt.Errorf("go.mod not found")
		}
		dir = parent
	}
}

func writeFixture(t *testing.T, files map[string]string) string {
	t.Helper()
	root := t.TempDir()
	for rel, body := range files {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root
}

func loadFixture(t *testing.T, files map[string]string) *Repo {
	t.Helper()
	root := writeFixture(t, files)
	r, err := loadRepo(root)
	if err != nil {
		t.Fatal(err)
	}
	r.applyCoverage()
	r.runChecks()
	return r
}

func baseServices(extra string) string {
	return `package aws

type ServiceDescriptor struct{ SigV4Name, TargetPrefix, ProviderPrefix string }

var awsServices = []ServiceDescriptor{
	{SigV4Name: "demo", ProviderPrefix: "Demo"},
` + extra + `}
`
}

func hasFinding(r *Repo, ac, opSubstr string) bool {
	for _, f := range r.Findings {
		if f.AC == ac && strings.Contains(f.Operation, opSubstr) {
			return true
		}
	}
	return false
}

func TestInventoryExtractsServicesAndRoutes(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

import "jaiscloud/internal/provider"

type Provider struct{}
type handlerFunc = provider.HandlerFunc

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Demo.CreateWidget": p.CreateWidget,
		"Demo.GetWidget":    p.GetWidget,
		"Demo.Export":       p.notImplemented("Export"),
	}
}

func (p *Provider) CreateWidget() {}
func (p *Provider) GetWidget()    {}
func (p *Provider) notImplemented(string) {}

var unrelated = map[string]string{"Demo.NotARoute": "ignored"}
`,
	})
	if len(r.Services) != 1 || r.Services[0].SigV4Name != "demo" {
		t.Fatalf("services = %+v", r.Services)
	}
	if len(r.Operations) != 3 {
		t.Fatalf("operations = %d, want 3", len(r.Operations))
	}
	byKey := map[string]*Operation{}
	for _, op := range r.Operations {
		byKey[op.ProviderPrefix+"."+op.Action] = op
	}
	if op := byKey["Demo.CreateWidget"]; op == nil || op.Handler != "CreateWidget" || op.File == "" {
		t.Fatalf("CreateWidget not linked: %+v", op)
	}
	if !byKey["Demo.Export"].Stub {
		t.Fatal("Export should be marked stub")
	}
	for _, a := range r.Anomalies {
		if a.Kind == "unclassified-route" {
			t.Fatalf("unexpected unclassified route: %+v", a)
		}
	}
}

func TestDuplicateCreateCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type Provider struct{ resources store }

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {
	name := strParam(nr.Params, "Name")
	_ = name
	p.resources.Upsert(ctx, nr.AccountID, nr.Region, entry{})
}
`,
	})
	if !hasFinding(r, ACCreateSemantics, "CreateWidget") {
		t.Fatalf("expected AC1 duplicate-create finding, got %+v", r.Findings)
	}
}

func TestParamRoundTripCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type widget struct {
	WidgetName  string
	Description string
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {
	name := strParam(nr.Params, "WidgetName")
	desc := strParam(nr.Params, "Description")
	color := strParam(nr.Params, "Color")
	_ = color
	w := widget{WidgetName: name, Description: desc}
	_ = w
}
`,
	})
	if !hasFinding(r, ACFieldRoundTrip, "CreateWidget") {
		t.Fatalf("expected AC2 finding, got %+v", r.Findings)
	}
	for _, f := range r.Findings {
		if f.AC == ACFieldRoundTrip && !strings.Contains(f.Summary, "Color") {
			t.Fatalf("expected Color to be the missing field, got %+v", f)
		}
	}
}

func TestCreateTagsCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type widget struct {
	WidgetName string
	Tags       map[string]string
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Demo.CreateDropped": p.CreateDropped,
		"Demo.CreateKept":    p.CreateKept,
	}
}

func (p *Provider) CreateDropped(ctx context.Context, nr *model.NormalizedRequest) {
	tags := tagMap(nr.Params["Tags"])
	_ = tags
	w := widget{WidgetName: strParam(nr.Params, "WidgetName")}
	_ = w
}

func (p *Provider) CreateKept(ctx context.Context, nr *model.NormalizedRequest) {
	tags := tagMap(nr.Params["Tags"])
	w := widget{WidgetName: strParam(nr.Params, "WidgetName"), Tags: tags}
	_ = w
}
`,
	})
	if !hasFinding(r, ACTags, "CreateDropped") {
		t.Fatalf("expected AC4 finding for CreateDropped, got %+v", r.Findings)
	}
	if hasFinding(r, ACTags, "CreateKept") {
		t.Fatal("CreateKept persists tags and must not be flagged")
	}
}

func TestHardcodedARNCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.GetWidget": p.GetWidget}
}

func (p *Provider) GetWidget(nr) {
	arn := "arn:aws:demo:" + nr.Region + ":widget/" + "x"
	_ = arn
}

func allowed(nr) string {
	arn := "arn:aws:demo:" + nr.Region + ":widget/" + "x" //nolint:hardcoded-arn test
	return arn
}

func parse(s string) bool { return strings.HasPrefix(s, "arn:") }
`,
	})
	n := 0
	for _, f := range r.Findings {
		if f.AC == ACIdentity {
			n++
			if !strings.Contains(f.Evidence, `"arn:aws:demo:"`) {
				t.Fatalf("wrong evidence: %+v", f)
			}
		}
	}
	if n != 1 {
		t.Fatalf("AC3 findings = %d, want 1 (nolint and HasPrefix excluded): %+v", n, r.Findings)
	}
}

func TestStatusNeverSetCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type missingState struct {
	State string ` + "`json:\"State\"`" + `
}

type populatedState struct {
	State string ` + "`json:\"State\"`" + `
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.GetWidget": p.GetWidget}
}

func (p *Provider) GetWidget(nr) {
	_ = populatedState{State: "ACTIVE"}
	_ = missingState{}
}
`,
	})
	found := false
	for _, f := range r.Findings {
		if f.AC == ACState {
			found = true
			if !strings.Contains(f.Summary, "missingState.State") {
				t.Fatalf("wrong AC5 finding: %+v", f)
			}
		}
	}
	if !found {
		t.Fatal("expected AC5 finding for missingState.State")
	}
}

func TestUpdateClearingCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type widget struct {
	Layers []string
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"Demo.UpdateBroken": p.UpdateBroken,
		"Demo.UpdateClear":  p.UpdateClear,
		"Demo.UpdateMap":    p.UpdateMap,
	}
}

func (p *Provider) UpdateBroken(ctx context.Context, nr *model.NormalizedRequest) {
	var w widget
	if ids := stringListParam(nr.Params, "Layers"); len(ids) > 0 {
		w.Layers = ids
	}
}

func (p *Provider) UpdateClear(ctx context.Context, nr *model.NormalizedRequest) {
	var w widget
	if ids := stringListParam(nr.Params, "Layers"); len(ids) > 0 {
		w.Layers = ids
	} else {
		w.Layers = nil
	}
}

func (p *Provider) UpdateMap(ctx context.Context, nr *model.NormalizedRequest) {
	var w widget
	if ids := stringListParam(nr.Params, "Layers"); ids != nil {
		w.Layers = ids
	}
}
`,
	})
	if !hasFinding(r, ACUpdate, "UpdateBroken") {
		t.Fatalf("expected AC7 for UpdateBroken, got %+v", r.Findings)
	}
	if hasFinding(r, ACUpdate, "UpdateClear") {
		t.Fatal("UpdateClear has an else-clear path and must not be flagged")
	}
	if hasFinding(r, ACUpdate, "UpdateMap") {
		t.Fatal("a present/nil guard is not a non-empty guard and must not be flagged")
	}
}

func TestStorePersistenceCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/store/demo/memory.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type MemoryDemoStore struct{}

func (s *MemoryDemoStore) Snapshot(ctx context.Context, w io.Writer) error { return nil }
`,
	})
	found := false
	for _, f := range r.Findings {
		if f.AC == ACPersistence {
			found = true
		}
	}
	if !found {
		t.Fatal("expected AC6 finding for Snapshot without Restore")
	}
}

func TestCFNParityCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {
	_ = strParam(nr.Params, "WidgetName")
	_ = strParam(nr.Params, "Description")
	_ = strParam(nr.Params, "Color")
}
`,
		"internal/aws/provider/stack/handlers/widget.go": `package handlers

import (
	"context"

	"jaiscloud/internal/model"
)

func NewWidgetHandler(call Invoker) stackprovider.ResourceHandler {
	return stackprovider.ResourceHandler{
		Create: func(ctx context.Context, logicalID string, props map[string]any, nr *model.NormalizedRequest) (string, map[string]any, error) {
			name := propStr(props, "WidgetName", logicalID)
			desc := propStr(props, "Description", "")
			_, err := call(ctx, "Demo.CreateWidget", child(nr, map[string]any{
				"WidgetName":  name,
				"Description": desc,
			}))
			return name, map[string]any{"WidgetName": name}, err
		},
	}
}
`,
		"cmd/jaiscloud-aws/main.go": `package main

func wire(stackP interface{}, call interface{}) {
	stackP.RegisterHandler("AWS::Demo::Widget", handlers.NewWidgetHandler(call))
}
`,
	})
	found := false
	for _, f := range r.Findings {
		if f.AC == ACCloudFormation {
			found = true
			if !strings.Contains(f.Evidence, "Color") {
				t.Fatalf("expected Color missing, got %+v", f)
			}
		}
	}
	if !found {
		t.Fatalf("expected AC8 finding, got %+v", r.Findings)
	}
}

func TestIntegrationCoverageFromRawTarget(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": `package aws

type ServiceDescriptor struct{ SigV4Name, TargetPrefix, ProviderPrefix string }

var awsServices = []ServiceDescriptor{
	{SigV4Name: "demo", TargetPrefix: "Demo.", ProviderPrefix: "Demo"},
}
`,
		"internal/aws/provider/demo/provider.go": `package demo

import "jaiscloud/internal/provider"

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {}
`,
		"tests/integration/raw_test.go": `package integration_test

func call() {
	req.Header.Set("X-Amz-Target", "Demo."+action)
	_ = CreateWidget
}
`,
	})
	if op := r.byKey["Demo.CreateWidget"]; op == nil || !op.IntegrationTest {
		t.Fatalf("raw X-Amz-Target test should count as integration coverage: %+v", op)
	}
}

func TestDeclaredActionCheck(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": `package aws

type ServiceDescriptor struct {
	SigV4Name, TargetPrefix, ProviderPrefix string
	QueryActions                            []string
}

var awsServices = []ServiceDescriptor{
	{SigV4Name: "demo", ProviderPrefix: "Demo", QueryActions: []string{"CreateWidget", "MissingAction"}},
}
`,
		"internal/aws/provider/demo/provider.go": `package demo

import "jaiscloud/internal/provider"

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {}
`,
	})
	found := false
	for _, f := range r.Findings {
		if f.AC == ACErrors && f.Check == "declared-action" {
			found = true
			if !strings.Contains(f.Operation, "MissingAction") {
				t.Fatalf("wrong declared-action finding: %+v", f)
			}
		}
	}
	if !found {
		t.Fatal("expected AC9 declared-action finding for MissingAction")
	}
}

func TestFullRepositoryInventory(t *testing.T) {
	root, err := findRoot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := loadRepo(root)
	if err != nil {
		t.Fatal(err)
	}
	r.applyCoverage()
	r.runChecks()

	if len(r.Services) < 40 {
		t.Fatalf("services = %d, want at least 40", len(r.Services))
	}
	if len(r.Operations) < 1200 {
		t.Fatalf("operations = %d, want at least 1200", len(r.Operations))
	}
	if rows := r.cfnRows(); len(rows) < 40 {
		t.Errorf("CloudFormation handlers = %d, want at least 40", len(rows))
	}
	want := []string{
		"Queue.CreateQueue", "Notification.CreateTopic", "StepFunctions.CreateStateMachine",
		"Gateway.CreateRestApi", "Object.CreateBucket", "Function.CreateFunction",
	}
	for _, key := range want {
		if r.byKey[key] == nil {
			t.Errorf("missing operation %s", key)
		}
	}
	if op := r.byKey["Gateway.Invoke"]; op == nil || op.Service != "execute-api" {
		t.Errorf("Gateway.Invoke must be attributed to execute-api, got %+v", op)
	}
	if op := r.byKey["Gateway.CreateRestApi"]; op == nil || op.Service != "apigateway" {
		t.Errorf("Gateway.CreateRestApi must be attributed to apigateway, got %+v", op)
	}
	for _, a := range r.Anomalies {
		if a.Kind == "unclassified-route" {
			t.Errorf("unclassified route: %+v", a)
		}
	}
	for _, op := range r.Operations {
		if op.Service == "" {
			t.Errorf("operation without a service: %s.%s", op.ProviderPrefix, op.Action)
		}
		if !op.Stub && op.File == "" {
			t.Errorf("operation without a handler location: %s.%s", op.ProviderPrefix, op.Action)
		}
	}
	// Every declared Query action must have a route.
	for _, f := range r.Findings {
		if f.AC == ACErrors && f.Check == "declared-action" {
			t.Errorf("declared action without a route: %s", f.Operation)
		}
	}
}

func TestGeneratedArtifactsAreDeterministic(t *testing.T) {
	root, err := findRoot()
	if err != nil {
		t.Fatal(err)
	}
	r, err := loadRepo(root)
	if err != nil {
		t.Fatal(err)
	}
	r.applyCoverage()
	r.runChecks()
	dir := t.TempDir()
	a1, a2 := filepath.Join(dir, "a.csv"), filepath.Join(dir, "b.csv")
	if err := r.writeInventory(a1); err != nil {
		t.Fatal(err)
	}
	if err := r.writeInventory(a2); err != nil {
		t.Fatal(err)
	}
	b1, _ := os.ReadFile(a1)
	b2, _ := os.ReadFile(a2)
	if string(b1) != string(b2) {
		t.Fatal("inventory output is not deterministic")
	}
	g1, g2 := filepath.Join(dir, "a.md"), filepath.Join(dir, "b.md")
	if err := r.writeGapReport(g1, nil); err != nil {
		t.Fatal(err)
	}
	if err := r.writeGapReport(g2, nil); err != nil {
		t.Fatal(err)
	}
	c1, _ := os.ReadFile(g1)
	c2, _ := os.ReadFile(g2)
	if string(c1) != string(c2) {
		t.Fatal("gap report output is not deterministic")
	}
	if !strings.HasPrefix(string(b1), "service,provider_prefix,operation,implementation_tier") {
		t.Fatalf("unexpected inventory header: %s", strings.SplitN(string(b1), "\n", 2)[0])
	}
}

// TestDuplicateCreateDoesNotTreatExistsIdentifierAsHandled pins the scanner
// blind spot from A1: an UpsertAtomic create whose callback boolean is named
// exists is still an upsert with no duplicate/conflict path.
func TestDuplicateCreateDoesNotTreatExistsIdentifierAsHandled(t *testing.T) {
	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {
	name := strParam(nr.Params, "Name")
	p.resources.UpsertAtomic(ctx, nr.AccountID, nr.Region, "widget", name,
		func(current entry, exists bool) (entry, error) {
			if exists {
				return current, nil
			}
			return entry{}, nil
		})
}
`,
	})
	if !hasFinding(r, ACCreateSemantics, "CreateWidget") {
		t.Fatalf("expected AC1 finding when exists is only a callback boolean, got %+v", r.Findings)
	}
}

// TestLowercaseWireParamsAreChecked pins the other blind spot from A1: JSON
// providers with lowerCamel wire members (redshift-serverless) must be checked
// by the duplicate-create check, while all-lowercase internal keys must not.
func TestLowercaseWireParamsAreChecked(t *testing.T) {
	if !looksLikeParamKey("workgroupName") {
		t.Fatal("lowerCamel wire parameter must be recognised")
	}
	if looksLikeParamKey("key") || looksLikeParamKey("value") || looksLikeParamKey("status") {
		t.Fatal("all-lowercase internal keys must not be treated as wire parameters")
	}

	r := loadFixture(t, map[string]string{
		"internal/aws/adapter/services.go": baseServices(""),
		"internal/aws/provider/demo/provider.go": `package demo

import (
	"context"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{"Demo.CreateWidget": p.CreateWidget}
}

func (p *Provider) CreateWidget(ctx context.Context, nr *model.NormalizedRequest) {
	name := strParam(nr.Params, "widgetName")
	p.resources.Upsert(ctx, nr.AccountID, nr.Region, entry{})
}
`,
	})
	if !hasFinding(r, ACCreateSemantics, "CreateWidget") {
		t.Fatalf("expected AC1 finding for lowerCamel wire parameter, got %+v", r.Findings)
	}
}

// TestDispositionsRegister pins the C1 gate semantics: an undisposed finding,
// a gap with no owner, and an expired review all fail validation; the committed
// register is valid and the committed artifacts match a fresh scan.
func TestDispositionsRegister(t *testing.T) {
	today := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)

	root, err := findRoot()
	if err != nil {
		t.Fatal(err)
	}
	d, err := loadDispositions(filepath.Join(root, "docs/aws/conformance/dispositions.json"))
	if err != nil {
		t.Fatal(err)
	}
	if problems := validateDispositions(d, nil, today); len(problems) > 0 {
		t.Fatalf("committed dispositions are invalid: %v", problems)
	}

	// A new finding without a disposition fails.
	finding := &Finding{AC: ACCreateSemantics, Service: "demo", Operation: "Demo.CreateWidget"}
	if problems := validateDispositions(d, []*Finding{finding}, today); len(problems) == 0 {
		t.Fatal("expected a finding with no disposition to fail validation")
	}

	// Missing owner and expired review fail.
	bad := &Dispositions{Gaps: []GapEntry{
		{ID: "GAP-X", Service: "demo", AC: "AC1", Disposition: "fix", ReviewBy: "2020-01-01", Reason: "r"},
	}}
	problems := validateDispositions(bad, nil, today)
	joined := strings.Join(problems, "\n")
	if !strings.Contains(joined, "has no owner") || !strings.Contains(joined, "review expired") {
		t.Fatalf("expected owner and expiry problems, got: %s", joined)
	}

	// Ledger invariants: a gap reference must exist, and an unclassified
	// operation fails.
	rows := []ledgerRow{{Service: "(unclassified)", Operation: "X.Y", Disposition: DispNone, GapID: "GAP-MISSING"}}
	ledgerProblems := strings.Join(validateLedger(rows, d, &Repo{}), "\n")
	if !strings.Contains(ledgerProblems, "unclassified") || !strings.Contains(ledgerProblems, "unknown gap") {
		t.Fatalf("expected unclassified and unknown-gap problems, got: %s", ledgerProblems)
	}

	// The committed artifacts are up to date with a fresh scan.
	repo, err := loadRepo(root)
	if err != nil {
		t.Fatal(err)
	}
	repo.applyCoverage()
	repo.runChecks()
	if problems := repo.runCheck(root, "docs/aws/conformance/inventory.csv",
		"docs/aws/conformance/gap-report.md", "docs/aws/conformance/ledger.csv", d, today); len(problems) > 0 {
		t.Fatalf("committed conformance artifacts/ledger are invalid: %v", problems)
	}
}
