package firestore

import (
	"fmt"

	firestorepb "cloud.google.com/go/firestore/apiv1/firestorepb"
)

// StructuredQueryFromProto converts a protobuf StructuredQuery into the
// package's REST wire shape. One implementation serves the gRPC transcoder and
// the REST runQuery/runAggregationQuery/partitionQuery handlers, so the two
// transports cannot decode a query differently.
func StructuredQueryFromProto(pb *firestorepb.StructuredQuery) (*StructuredQuery, error) {
	if pb == nil {
		return nil, fmt.Errorf("structuredQuery is required")
	}
	q := &StructuredQuery{}
	if sel := pb.GetSelect(); sel != nil {
		proj := &Projection{}
		for _, f := range sel.GetFields() {
			proj.Fields = append(proj.Fields, FieldReference{FieldPath: f.GetFieldPath()})
		}
		q.Select = proj
	}
	for _, cs := range pb.GetFrom() {
		q.From = append(q.From, CollectionSelector{
			CollectionID:   cs.GetCollectionId(),
			AllDescendants: cs.GetAllDescendants(),
		})
	}
	if w := pb.GetWhere(); w != nil {
		f, err := decodeFilterFromProto(w)
		if err != nil {
			return nil, err
		}
		q.Where = f
	}
	for _, o := range pb.GetOrderBy() {
		q.OrderBy = append(q.OrderBy, Order{
			Field:     FieldReference{FieldPath: o.GetField().GetFieldPath()},
			Direction: directionToString(o.GetDirection()),
		})
	}
	if sa := pb.GetStartAt(); sa != nil {
		c, err := decodeCursorFromProto(sa)
		if err != nil {
			return nil, err
		}
		q.StartAt = c
	}
	if ea := pb.GetEndAt(); ea != nil {
		c, err := decodeCursorFromProto(ea)
		if err != nil {
			return nil, err
		}
		q.EndAt = c
	}
	q.Offset = int64(pb.GetOffset())
	if l := pb.GetLimit(); l != nil {
		q.Limit = int64(l.GetValue())
	}
	return q, nil
}

// AggregationSpecsFromProto converts a protobuf aggregation list into the
// transport-neutral specs Service.Aggregate evaluates. Default aliases are
// assigned by Service.Aggregate, not here.
func AggregationSpecsFromProto(aggs []*firestorepb.StructuredAggregationQuery_Aggregation) []AggregationSpec {
	out := make([]AggregationSpec, 0, len(aggs))
	for _, a := range aggs {
		spec := AggregationSpec{Alias: a.GetAlias()}
		switch op := a.GetOperator().(type) {
		case *firestorepb.StructuredAggregationQuery_Aggregation_Count_:
			spec.Op = AggregationCount
			if up := op.Count.GetUpTo(); up != nil {
				v := up.GetValue()
				spec.UpTo = &v
			}
		case *firestorepb.StructuredAggregationQuery_Aggregation_Sum_:
			spec.Op = AggregationSum
			spec.Field = op.Sum.GetField().GetFieldPath()
		case *firestorepb.StructuredAggregationQuery_Aggregation_Avg_:
			spec.Op = AggregationAvg
			spec.Field = op.Avg.GetField().GetFieldPath()
		}
		out = append(out, spec)
	}
	return out
}

func decodeFilterFromProto(pb *firestorepb.StructuredQuery_Filter) (*Filter, error) {
	switch f := pb.FilterType.(type) {
	case *firestorepb.StructuredQuery_Filter_CompositeFilter:
		cf := &CompositeFilter{Op: compositeOpToString(f.CompositeFilter.GetOp())}
		for _, c := range f.CompositeFilter.GetFilters() {
			sub, err := decodeFilterFromProto(c)
			if err != nil {
				return nil, err
			}
			cf.Filters = append(cf.Filters, sub)
		}
		return &Filter{CompositeFilter: cf}, nil
	case *firestorepb.StructuredQuery_Filter_FieldFilter:
		ff := &FieldFilter{
			Field: FieldReference{FieldPath: f.FieldFilter.GetField().GetFieldPath()},
			Op:    fieldFilterOpToString(f.FieldFilter.GetOp()),
		}
		if v := f.FieldFilter.GetValue(); v != nil {
			fv, err := ValueFromProto(v)
			if err != nil {
				return nil, err
			}
			ff.Value = fv
		}
		return &Filter{FieldFilter: ff}, nil
	case *firestorepb.StructuredQuery_Filter_UnaryFilter:
		uf := &UnaryFilter{
			Op:    unaryOpToString(f.UnaryFilter.GetOp()),
			Field: FieldReference{FieldPath: f.UnaryFilter.GetField().GetFieldPath()},
		}
		return &Filter{UnaryFilter: uf}, nil
	}
	return nil, fmt.Errorf("unsupported filter type %T", pb.FilterType)
}

func decodeCursorFromProto(c *firestorepb.Cursor) (*Cursor, error) {
	cur := &Cursor{Before: c.GetBefore()}
	for _, v := range c.GetValues() {
		dv, err := ValueFromProto(v)
		if err != nil {
			return nil, err
		}
		cur.Values = append(cur.Values, dv)
	}
	return cur, nil
}

// ─── enum mappings (proto int → internal JSON string) ────────────────────────

func fieldFilterOpToString(op firestorepb.StructuredQuery_FieldFilter_Operator) string {
	switch op {
	case firestorepb.StructuredQuery_FieldFilter_LESS_THAN:
		return "LESS_THAN"
	case firestorepb.StructuredQuery_FieldFilter_LESS_THAN_OR_EQUAL:
		return "LESS_THAN_OR_EQUAL"
	case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN:
		return "GREATER_THAN"
	case firestorepb.StructuredQuery_FieldFilter_GREATER_THAN_OR_EQUAL:
		return "GREATER_THAN_OR_EQUAL"
	case firestorepb.StructuredQuery_FieldFilter_EQUAL:
		return "EQUAL"
	case firestorepb.StructuredQuery_FieldFilter_NOT_EQUAL:
		return "NOT_EQUAL"
	case firestorepb.StructuredQuery_FieldFilter_ARRAY_CONTAINS:
		return "ARRAY_CONTAINS"
	case firestorepb.StructuredQuery_FieldFilter_IN:
		return "IN"
	case firestorepb.StructuredQuery_FieldFilter_ARRAY_CONTAINS_ANY:
		return "ARRAY_CONTAINS_ANY"
	case firestorepb.StructuredQuery_FieldFilter_NOT_IN:
		return "NOT_IN"
	}
	return ""
}

func directionToString(d firestorepb.StructuredQuery_Direction) string {
	switch d {
	case firestorepb.StructuredQuery_DESCENDING:
		return "DESCENDING"
	default:
		return "ASCENDING"
	}
}

func compositeOpToString(op firestorepb.StructuredQuery_CompositeFilter_Operator) string {
	switch op {
	case firestorepb.StructuredQuery_CompositeFilter_OR:
		return "OR"
	default:
		return "AND"
	}
}

func unaryOpToString(op firestorepb.StructuredQuery_UnaryFilter_Operator) string {
	switch op {
	case firestorepb.StructuredQuery_UnaryFilter_IS_NAN:
		return "IS_NAN"
	case firestorepb.StructuredQuery_UnaryFilter_IS_NULL:
		return "IS_NULL"
	case firestorepb.StructuredQuery_UnaryFilter_IS_NOT_NAN:
		return "IS_NOT_NAN"
	case firestorepb.StructuredQuery_UnaryFilter_IS_NOT_NULL:
		return "IS_NOT_NULL"
	}
	return ""
}
