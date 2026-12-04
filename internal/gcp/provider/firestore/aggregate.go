package firestore

import (
	"context"
	"math"
	"strconv"
	"strings"

	firestorestore "jaiscloud/internal/gcp/store/firestore"
	"jaiscloud/internal/model"
)

// AggregationOp is a StructuredAggregationQuery operator. The zero value is
// AggregationUnset so a request with no operator (or an operator this build
// does not know) yields a null result instead of being mistaken for COUNT.
type AggregationOp int

const (
	AggregationUnset AggregationOp = iota
	AggregationCount
	AggregationSum
	AggregationAvg
)

// maxAggregations is the Discovery-documented cap on aggregations per query
// ("A minimum of one and maximum of five aggregations per query").
const maxAggregations = 5

// AggregationSpec is the transport-neutral form of one aggregation: the
// operator, its optional field (sum/avg) and optional count bound, plus the
// alias. An empty alias is assigned the Firestore default (field_<n>, counting
// only the unnamed aggregations) by Service.Aggregate.
type AggregationSpec struct {
	Alias string
	Op    AggregationOp
	Field string
	UpTo  *int64
}

// AggregationResult is one computed aggregation, keyed by its alias.
type AggregationResult struct {
	Alias string
	Value *firestorestore.Value
}

// Aggregate runs the structured query and evaluates every aggregation over its
// result set. It shares RunQuery, so parent scoping, filters, ordering, offset
// and limit, transaction read recording, and composite-index enforcement are
// identical to a plain runQuery. Both transports call this one implementation.
func (s *Service) Aggregate(ctx context.Context, project, database, path string, q *StructuredQuery, aggs []AggregationSpec, transaction []byte) ([]AggregationResult, error) {
	if len(aggs) == 0 || len(aggs) > maxAggregations {
		return nil, model.NewProviderError("InvalidArgument",
			"an aggregation query requires between 1 and 5 aggregations", 400)
	}
	specs := make([]AggregationSpec, len(aggs))
	copy(specs, aggs)
	nextAlias := 1
	for i := range specs {
		if specs[i].UpTo != nil && *specs[i].UpTo <= 0 {
			return nil, model.NewProviderError("InvalidArgument", "count up_to must be greater than zero", 400)
		}
		if specs[i].Alias == "" {
			specs[i].Alias = "field_" + strconv.Itoa(nextAlias)
			nextAlias++
		}
	}

	docs, err := s.RunQuery(ctx, project, database, path, q, transaction)
	if err != nil {
		return nil, err
	}

	out := make([]AggregationResult, 0, len(specs))
	for _, spec := range specs {
		out = append(out, AggregationResult{Alias: spec.Alias, Value: evalAggregation(docs, spec)})
	}
	return out, nil
}

// evalAggregation computes a single aggregation over the matching documents.
func evalAggregation(docs []firestorestore.Document, spec AggregationSpec) *firestorestore.Value {
	switch spec.Op {
	case AggregationCount:
		n := int64(len(docs))
		if spec.UpTo != nil && *spec.UpTo < n {
			n = *spec.UpTo
		}
		return firestorestore.IntVal(n)
	case AggregationSum:
		return sumField(docs, spec.Field)
	case AggregationAvg:
		return avgField(docs, spec.Field)
	}
	return firestorestore.NullVal()
}

// docFieldValue resolves a dot-delimited field path on a document, returning
// nil when the field is absent.
func docFieldValue(doc *firestorestore.Document, fieldPath string) *firestorestore.Value {
	if doc == nil || doc.Fields == nil {
		return nil
	}
	parts := strings.Split(fieldPath, ".")
	cur, ok := doc.Fields[parts[0]]
	if !ok {
		return nil
	}
	for _, p := range parts[1:] {
		if cur == nil || cur.MapValue == nil {
			return nil
		}
		cur = cur.MapValue.Fields[p]
	}
	return cur
}

// sumField aggregates the numeric values of fieldPath across docs. Non-numeric
// values are skipped; an empty set yields integer 0; all-integer input yields an
// integer (overflow ignored); mixed input yields a double; NaN propagates.
func sumField(docs []firestorestore.Document, fieldPath string) *firestorestore.Value {
	var intSum int64
	var floatSum float64
	allInt := true
	any := false
	nan := false
	for i := range docs {
		v := docFieldValue(&docs[i], fieldPath)
		switch {
		case v == nil:
			continue
		case v.IntegerValue != nil:
			intSum += *v.IntegerValue
			floatSum += float64(*v.IntegerValue)
			any = true
		case v.DoubleValue != nil:
			if math.IsNaN(*v.DoubleValue) {
				nan = true
			}
			floatSum += *v.DoubleValue
			allInt = false
			any = true
		}
	}
	if nan {
		return firestorestore.DoubleVal(math.NaN())
	}
	if !any {
		return firestorestore.IntVal(0)
	}
	if allInt {
		return firestorestore.IntVal(intSum)
	}
	return firestorestore.DoubleVal(floatSum)
}

// avgField averages the numeric values of fieldPath across docs. Non-numeric
// values are skipped; an empty set yields null; the result is always a double.
func avgField(docs []firestorestore.Document, fieldPath string) *firestorestore.Value {
	var sum float64
	count := 0
	nan := false
	for i := range docs {
		v := docFieldValue(&docs[i], fieldPath)
		switch {
		case v == nil:
			continue
		case v.IntegerValue != nil:
			sum += float64(*v.IntegerValue)
			count++
		case v.DoubleValue != nil:
			if math.IsNaN(*v.DoubleValue) {
				nan = true
			}
			sum += *v.DoubleValue
			count++
		}
	}
	if nan {
		return firestorestore.DoubleVal(math.NaN())
	}
	if count == 0 {
		return firestorestore.NullVal()
	}
	return firestorestore.DoubleVal(sum / float64(count))
}
