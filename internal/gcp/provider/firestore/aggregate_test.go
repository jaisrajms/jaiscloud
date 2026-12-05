package firestore

import (
	"context"
	"encoding/json"
	"testing"

	firestorepb "cloud.google.com/go/firestore/apiv1/firestorepb"
	firestorestore "jaiscloud/internal/gcp/store/firestore"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

// aggregationResult is the decoded REST aggregation frame.
type aggregationResult struct {
	Result struct {
		AggregateFields map[string]map[string]any `json:"aggregateFields"`
	} `json:"result"`
	ReadTime string `json:"readTime"`
}

// runAggregationREST drives the REST handler with a protojson-shaped body.
func runAggregationREST(t *testing.T, p *Provider, parent string, body map[string]any) aggregationResult {
	t.Helper()
	nr := testNR()
	nr.Params["name"] = parent
	nr.Params["body"] = body
	resp, err := p.RunAggregationQuery(context.Background(), nr)
	if err != nil {
		t.Fatalf("RunAggregationQuery: %v", err)
	}
	lines := ndjsonLines(t, resp.Data)
	if len(lines) != 1 {
		t.Fatalf("expected 1 NDJSON frame, got %d: %v", len(lines), lines)
	}
	var out aggregationResult
	if err := json.Unmarshal([]byte(lines[0]), &out); err != nil {
		t.Fatalf("decode aggregation frame %q: %v", lines[0], err)
	}
	if out.ReadTime == "" {
		t.Fatalf("aggregation frame has no readTime: %q", lines[0])
	}
	return out
}

func aggregationQuery(from []any, aggs []any) map[string]any {
	return map[string]any{
		"structuredAggregationQuery": map[string]any{
			"structuredQuery": map[string]any{"from": from},
			"aggregations":    aggs,
		},
	}
}

func TestRunAggregationQueryREST(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	for id, price := range map[string]int64{"p1": 10, "p2": 25, "p3": 100} {
		if err := p.store.CreateDocument(ctx, firestorestore.Document{
			Name: "projects/proj/databases/(default)/documents/products/" + id,
			Fields: map[string]*firestorestore.Value{
				"price":  intField(price),
				"active": firestorestore.BoolVal(id != "p3"),
			},
		}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}

	// COUNT over the whole collection plus SUM/AVG restricted by a filter.
	out := runAggregationREST(t, p, "databases/(default)/documents", aggregationQuery(
		[]any{map[string]any{"collectionId": "products"}},
		[]any{
			map[string]any{"alias": "total", "count": map[string]any{}},
			map[string]any{"alias": "sum", "sum": map[string]any{"field": map[string]any{"fieldPath": "price"}}},
			map[string]any{"alias": "avg", "avg": map[string]any{"field": map[string]any{"fieldPath": "price"}}},
		},
	))
	fields := out.Result.AggregateFields
	if got := fields["total"]["integerValue"]; got != "3" {
		t.Errorf("count = %v, want 3", got)
	}
	if got := fields["sum"]["integerValue"]; got != "135" {
		t.Errorf("sum = %v, want 135", got)
	}
	if got := fields["avg"]["doubleValue"]; got != float64(45) {
		t.Errorf("avg = %v, want 45", got)
	}

	// A filtered aggregation sees only the matching documents.
	out = runAggregationREST(t, p, "databases/(default)/documents", map[string]any{
		"structuredAggregationQuery": map[string]any{
			"structuredQuery": map[string]any{
				"from": []any{map[string]any{"collectionId": "products"}},
				"where": map[string]any{
					"fieldFilter": map[string]any{
						"field": map[string]any{"fieldPath": "active"},
						"op":    "EQUAL",
						"value": map[string]any{"booleanValue": true},
					},
				},
			},
			"aggregations": []any{map[string]any{"alias": "total", "count": map[string]any{}}},
		},
	})
	if got := out.Result.AggregateFields["total"]["integerValue"]; got != "2" {
		t.Errorf("filtered count = %v, want 2", got)
	}
}

// TestRunAggregationQueryDocumentParent proves the REST handler scopes the
// aggregation to a document parent (a subcollection), matching runQuery.
func TestRunAggregationQueryDocumentParent(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	for _, id := range []string{"a", "b"} {
		if err := p.store.CreateDocument(ctx, firestorestore.Document{
			Name: "projects/proj/databases/(default)/documents/cities/SF/landmarks/" + id,
			Fields: map[string]*firestorestore.Value{
				"qty": intField(2),
			},
		}); err != nil {
			t.Fatalf("seed %s: %v", id, err)
		}
	}
	// A sibling subcollection at the root is outside the document parent and
	// must not be counted.
	if err := p.store.CreateDocument(ctx, firestorestore.Document{
		Name:   "projects/proj/databases/(default)/documents/landmarks/x",
		Fields: map[string]*firestorestore.Value{"qty": intField(99)},
	}); err != nil {
		t.Fatalf("seed root: %v", err)
	}

	out := runAggregationREST(t, p, "databases/(default)/documents/cities/SF", aggregationQuery(
		[]any{map[string]any{"collectionId": "landmarks"}},
		[]any{map[string]any{"alias": "total", "count": map[string]any{}}},
	))
	if got := out.Result.AggregateFields["total"]["integerValue"]; got != "2" {
		t.Errorf("document-parent count = %v, want 2", got)
	}
}

func TestAggregateDefaultAliases(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	if err := p.store.CreateDocument(ctx, firestorestore.Document{
		Name:   "projects/proj/databases/(default)/documents/products/p1",
		Fields: map[string]*firestorestore.Value{"price": intField(1)},
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	q := &StructuredQuery{From: []CollectionSelector{{CollectionID: "products"}}}

	results, err := p.Service.Aggregate(ctx, "proj", "(default)", "", q, []AggregationSpec{
		{Alias: "a", Op: AggregationCount},
		{Alias: "b", Op: AggregationCount},
		{Op: AggregationCount},
		{Op: AggregationCount},
	}, nil)
	if err != nil {
		t.Fatalf("Aggregate: %v", err)
	}
	want := []string{"a", "b", "field_1", "field_2"}
	for i, r := range results {
		if r.Alias != want[i] {
			t.Errorf("result %d alias = %q, want %q", i, r.Alias, want[i])
		}
	}
}

func TestAggregateValidation(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	q := &StructuredQuery{From: []CollectionSelector{{CollectionID: "products"}}}
	for _, upTo := range []int64{0, -1} {
		v := upTo
		_, err := p.Service.Aggregate(ctx, "proj", "(default)", "", q, []AggregationSpec{
			{Op: AggregationCount, UpTo: &v},
		}, nil)
		assertInvalidArgumentErr(t, err)
	}

	// The Discovery schema requires 1..5 aggregations per query.
	_, err := p.Service.Aggregate(ctx, "proj", "(default)", "", q, nil, nil)
	assertInvalidArgumentErr(t, err)
	six := make([]AggregationSpec, 6)
	for i := range six {
		six[i] = AggregationSpec{Op: AggregationCount}
	}
	_, err = p.Service.Aggregate(ctx, "proj", "(default)", "", q, six, nil)
	assertInvalidArgumentErr(t, err)
}

// TestRunQueryRejectsCollectionParent pins the Discovery parent grammar: a
// runQuery/aggregation parent is the documents root or a document, never a
// collection.
func TestRunQueryRejectsCollectionParent(t *testing.T) {
	ctx := context.Background()
	p := newTestProvider()
	nr := testNR()
	nr.Params["name"] = "databases/(default)/documents/cities"
	nr.Params["body"] = map[string]any{
		"structuredQuery": map[string]any{"from": []any{map[string]any{"collectionId": "cities"}}},
	}
	_, err := p.RunQuery(ctx, nr)
	assertInvalidArgumentErr(t, err)

	nr.Params["body"] = aggregationQuery(
		[]any{map[string]any{"collectionId": "cities"}},
		[]any{map[string]any{"alias": "total", "count": map[string]any{}}},
	)
	_, err = p.RunAggregationQuery(ctx, nr)
	assertInvalidArgumentErr(t, err)
}

// TestProtoDecode covers the shared proto→wire conversion the gRPC transcoder
// and the REST handlers both use.
func TestProtoDecode(t *testing.T) {
	q, err := StructuredQueryFromProto(&firestorepb.StructuredQuery{
		From: []*firestorepb.StructuredQuery_CollectionSelector{{CollectionId: "cities", AllDescendants: true}},
		Where: &firestorepb.StructuredQuery_Filter{FilterType: &firestorepb.StructuredQuery_Filter_FieldFilter{
			FieldFilter: &firestorepb.StructuredQuery_FieldFilter{
				Field: &firestorepb.StructuredQuery_FieldReference{FieldPath: "pop"},
				Op:    firestorepb.StructuredQuery_FieldFilter_GREATER_THAN,
				Value: &firestorepb.Value{ValueType: &firestorepb.Value_IntegerValue{IntegerValue: 100}},
			},
		}},
		OrderBy: []*firestorepb.StructuredQuery_Order{{
			Field:     &firestorepb.StructuredQuery_FieldReference{FieldPath: "pop"},
			Direction: firestorepb.StructuredQuery_DESCENDING,
		}},
	})
	if err != nil {
		t.Fatalf("StructuredQueryFromProto: %v", err)
	}
	if len(q.From) != 1 || q.From[0].CollectionID != "cities" || !q.From[0].AllDescendants {
		t.Errorf("from = %+v", q.From)
	}
	if q.Where == nil || q.Where.FieldFilter == nil || q.Where.FieldFilter.Op != "GREATER_THAN" {
		t.Errorf("where = %+v", q.Where)
	}
	if len(q.OrderBy) != 1 || q.OrderBy[0].Direction != "DESCENDING" {
		t.Errorf("orderBy = %+v", q.OrderBy)
	}

	up := int64(5)
	specs := AggregationSpecsFromProto([]*firestorepb.StructuredAggregationQuery_Aggregation{
		{Alias: "c", Operator: &firestorepb.StructuredAggregationQuery_Aggregation_Count_{
			Count: &firestorepb.StructuredAggregationQuery_Aggregation_Count{
				UpTo: &wrapperspb.Int64Value{Value: up},
			},
		}},
		{Operator: &firestorepb.StructuredAggregationQuery_Aggregation_Sum_{
			Sum: &firestorepb.StructuredAggregationQuery_Aggregation_Sum{
				Field: &firestorepb.StructuredQuery_FieldReference{FieldPath: "price"},
			},
		}},
	})
	if len(specs) != 2 || specs[0].Op != AggregationCount || specs[0].UpTo == nil || *specs[0].UpTo != up {
		t.Fatalf("count spec = %+v", specs)
	}
	if specs[1].Op != AggregationSum || specs[1].Field != "price" {
		t.Fatalf("sum spec = %+v", specs[1])
	}
}
