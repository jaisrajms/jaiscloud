package firestore

import (
	"context"

	firestorepb "cloud.google.com/go/firestore/apiv1/firestorepb"
	"jaiscloud/internal/clock"
	firestoreprovider "jaiscloud/internal/gcp/provider/firestore"
	"jaiscloud/internal/gcp/timestamp"
	"jaiscloud/internal/model"
)

// RunAggregationQuery executes a StructuredAggregationQuery over the shared
// query engine and streams a single AggregationResult (count/sum/avg) back.
// The aggregation reducer lives in the provider package, so REST and gRPC share
// one implementation.
func (s *Service) RunAggregationQuery(req *firestorepb.RunAggregationQueryRequest, stream firestorepb.Firestore_RunAggregationQueryServer) error {
	ctx := stream.Context()
	aq := req.GetStructuredAggregationQuery()
	if aq == nil {
		return mapError(model.NewProviderError("InvalidArgument", "structured_aggregation_query is required", 400))
	}
	project, database, rel, ok := splitParent(req.GetParent())
	if !ok {
		return mapError(model.NewProviderError("InvalidArgument", "invalid parent resource name", 400))
	}
	if project == "" {
		project = s.resolveProject(ctx)
	}
	q, err := decodeStructuredQuery(aq.GetStructuredQuery())
	if err != nil {
		return mapError(model.NewProviderError("InvalidArgument", err.Error(), 400))
	}
	results, err := s.svc.Aggregate(ctx, project, database, rel, q,
		firestoreprovider.AggregationSpecsFromProto(aq.GetAggregations()), req.GetTransaction())
	if err != nil {
		return mapError(err)
	}

	fields := make(map[string]*firestorepb.Value, len(results))
	for _, r := range results {
		fields[r.Alias] = encodeValue(r.Value)
	}
	return stream.Send(&firestorepb.RunAggregationQueryResponse{
		Result:   &firestorepb.AggregationResult{AggregateFields: fields},
		ReadTime: timestamp.Proto(clock.Now()),
	})
}

// PartitionQuery returns partition cursors for parallel reads. The request's
// structured query is executed through the shared provider engine and the
// ordered result set is split into up to partition_count partitions at even
// document boundaries; each returned cursor is the full reference name of the
// document starting that partition. Per the proto, an empty result is returned
// when the query yields too few documents to partition (or when the caller asks
// for a single partition), which the SDK treats as a single full-range
// partition.
func (s *Service) PartitionQuery(ctx context.Context, req *firestorepb.PartitionQueryRequest) (*firestorepb.PartitionQueryResponse, error) {
	project, database, rel, ok := splitParent(req.GetParent())
	if !ok {
		return nil, mapError(model.NewProviderError("InvalidArgument", "invalid parent resource name", 400))
	}
	count := int(req.GetPartitionCount())
	if count <= 1 {
		return &firestorepb.PartitionQueryResponse{}, nil
	}
	q, err := decodeStructuredQuery(req.GetStructuredQuery())
	if err != nil {
		return nil, mapError(model.NewProviderError("InvalidArgument", err.Error(), 400))
	}
	if project == "" {
		project = s.resolveProject(ctx)
	}
	docs, err := s.svc.RunQuery(ctx, project, database, rel, q, nil)
	if err != nil {
		return nil, mapError(err)
	}
	if len(docs) < count {
		return &firestorepb.PartitionQueryResponse{}, nil
	}
	partitions := make([]*firestorepb.Cursor, 0, count-1)
	for i := 1; i < count; i++ {
		idx := len(docs) * i / count
		if idx >= len(docs) {
			break
		}
		partitions = append(partitions, &firestorepb.Cursor{
			Values: []*firestorepb.Value{{
				ValueType: &firestorepb.Value_ReferenceValue{ReferenceValue: docs[idx].Name},
			}},
		})
	}
	return &firestorepb.PartitionQueryResponse{Partitions: partitions}, nil
}
