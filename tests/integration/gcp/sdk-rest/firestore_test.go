// Package sdkrest_test exercises the Firestore documents REST surface through the
// official apiary client (google.golang.org/api/firestore/v1).
package sdkrest_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	firestore "google.golang.org/api/firestore/v1"

	"github.com/stretchr/testify/require"
)

const fsParent = "projects/proj/databases/(default)/documents"

func fsStr(v string) *firestore.Value { return &firestore.Value{StringValue: v} }
func fsInt(v int64) *firestore.Value  { return &firestore.Value{IntegerValue: v} }

func TestSDKFirestoreCRUD(t *testing.T) {
	ctx := context.Background()
	svc, err := firestore.NewService(ctx, opts()...)
	require.NoError(t, err)

	coll := unique("cities")

	// createDocument with an explicit documentId.
	doc, err := svc.Projects.Databases.Documents.CreateDocument(fsParent, coll, &firestore.Document{
		Fields: map[string]firestore.Value{
			"name":       *fsStr("San Francisco"),
			"population": *fsInt(800000),
		},
	}).DocumentId("SF").Do()
	require.NoError(t, err)
	require.NotEmpty(t, doc.Name)
	require.Equal(t, "San Francisco", doc.Fields["name"].StringValue)

	// get.
	got, err := svc.Projects.Databases.Documents.Get(doc.Name).Do()
	require.NoError(t, err)
	require.Equal(t, "San Francisco", got.Fields["name"].StringValue)
	require.EqualValues(t, 800000, got.Fields["population"].IntegerValue)

	// patch with updateMask.
	patched, err := svc.Projects.Databases.Documents.Patch(doc.Name, &firestore.Document{
		Fields: map[string]firestore.Value{"population": *fsInt(900000)},
	}).UpdateMaskFieldPaths("population").Do()
	require.NoError(t, err)
	require.EqualValues(t, 900000, patched.Fields["population"].IntegerValue)

	// list.
	list, err := svc.Projects.Databases.Documents.List(fsParent, coll).Do()
	require.NoError(t, err)
	require.Len(t, list.Documents, 1)

	// delete.
	_, err = svc.Projects.Databases.Documents.Delete(doc.Name).Do()
	require.NoError(t, err)

	// get after delete → 404.
	_, err = svc.Projects.Databases.Documents.Get(doc.Name).Do()
	require.Error(t, err)
}

func TestSDKFirestoreCommitBatchWrite(t *testing.T) {
	ctx := context.Background()
	svc, err := firestore.NewService(ctx, opts()...)
	require.NoError(t, err)

	coll := unique("cities")

	// commit: two creates.
	db := "projects/proj/databases/(default)"
	commit, err := svc.Projects.Databases.Documents.Commit(db, &firestore.CommitRequest{
		Writes: []*firestore.Write{
			{Update: &firestore.Document{Name: fsParent + "/" + coll + "/a", Fields: map[string]firestore.Value{"n": *fsInt(1)}}},
			{Update: &firestore.Document{Name: fsParent + "/" + coll + "/b", Fields: map[string]firestore.Value{"n": *fsInt(2)}}},
		},
	}).Do()
	require.NoError(t, err)
	require.Len(t, commit.WriteResults, 2)
	require.NotEmpty(t, commit.CommitTime)

	// A present-but-empty update mask with no field transforms is AIP-134's
	// no-op: the write result echoes the stored update_time and the stored
	// document does not move (matching real GCP).
	created := commit.WriteResults[1].UpdateTime
	noop, err := svc.Projects.Databases.Documents.Commit(db, &firestore.CommitRequest{
		Writes: []*firestore.Write{{
			Update:     &firestore.Document{Name: fsParent + "/" + coll + "/b", Fields: map[string]firestore.Value{"n": *fsInt(99)}},
			UpdateMask: &firestore.DocumentMask{FieldPaths: []string{}},
		}},
	}).Do()
	require.NoError(t, err)
	require.Len(t, noop.WriteResults, 1)
	require.Equal(t, created, noop.WriteResults[0].UpdateTime)
	stored, err := svc.Projects.Databases.Documents.Get(fsParent + "/" + coll + "/b").Do()
	require.NoError(t, err)
	require.Equal(t, created, stored.UpdateTime)
	require.EqualValues(t, 2, stored.Fields["n"].IntegerValue)

	// batchWrite: one valid update, one delete.
	bw, err := svc.Projects.Databases.Documents.BatchWrite(db, &firestore.BatchWriteRequest{
		Writes: []*firestore.Write{
			{Update: &firestore.Document{Name: fsParent + "/" + coll + "/c", Fields: map[string]firestore.Value{"n": *fsInt(3)}}},
			{Delete: fsParent + "/" + coll + "/a"},
		},
	}).Do()
	require.NoError(t, err)
	require.Len(t, bw.Status, 2)
	require.EqualValues(t, 0, bw.Status[0].Code)
	require.EqualValues(t, 0, bw.Status[1].Code)
}

func TestSDKFirestoreTransaction(t *testing.T) {
	ctx := context.Background()
	svc, err := firestore.NewService(ctx, opts()...)
	require.NoError(t, err)

	db := "projects/proj/databases/(default)"
	begin, err := svc.Projects.Databases.Documents.BeginTransaction(db, &firestore.BeginTransactionRequest{}).Do()
	require.NoError(t, err)
	require.NotEmpty(t, begin.Transaction)

	_, err = svc.Projects.Databases.Documents.Rollback(db, &firestore.RollbackRequest{Transaction: begin.Transaction}).Do()
	require.NoError(t, err)
}

// TestSDKFirestoreRunQuery exercises runQuery via a raw HTTP call, because the
// apiary RunQuery.Do decodes a single object while Firestore's server-streaming
// REST response is newline-delimited JSON (one object per line).
func TestSDKFirestoreRunQuery(t *testing.T) {
	ctx := context.Background()
	svc, err := firestore.NewService(ctx, opts()...)
	require.NoError(t, err)

	coll := unique("cities")
	for _, id := range []string{"a", "b", "c"} {
		_, err := svc.Projects.Databases.Documents.CreateDocument(fsParent, coll, &firestore.Document{
			Fields: map[string]firestore.Value{"pop": *fsInt(int64(len(id) * 100))},
		}).DocumentId(id).Do()
		require.NoError(t, err)
	}

	reqBody, _ := json.Marshal(map[string]any{
		"structuredQuery": map[string]any{
			"from": []map[string]any{{"collectionId": coll}},
			"where": map[string]any{
				"fieldFilter": map[string]any{
					"field": map[string]any{"fieldPath": "pop"},
					"op":    "GREATER_THAN",
					"value": map[string]any{"integerValue": "50"},
				},
			},
			"orderBy": []map[string]any{
				{"field": map[string]any{"fieldPath": "pop"}, "direction": "ASCENDING"},
			},
		},
	})

	url := strings.TrimRight(endpoint(), "/") + "/v1/" + fsParent + ":runQuery"
	resp, err := http.Post(url, "application/json", strings.NewReader(string(reqBody)))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	body, _ := io.ReadAll(resp.Body)
	var docs []map[string]any
	var done bool
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var msg map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &msg))
		if _, ok := msg["document"]; ok {
			docs = append(docs, msg)
		}
		if d, ok := msg["done"].(bool); ok && d {
			done = true
		}
	}
	require.Len(t, docs, 3)
	require.True(t, done)
}

// TestSDKFirestoreDocumentParentCalls exercises the four document-parent REST
// methods: listCollectionIds, runQuery, runAggregationQuery and partitionQuery
// addressed at a document (…/documents/{collection}/{doc}:verb), which the
// shared JSON codec used to reject with 501.
func TestSDKFirestoreDocumentParentCalls(t *testing.T) {
	ctx := context.Background()
	svc, err := firestore.NewService(ctx, opts()...)
	require.NoError(t, err)

	coll := unique("cities")
	sub := unique("landmarks")
	docParent := fsParent + "/" + coll + "/SF"

	_, err = svc.Projects.Databases.Documents.CreateDocument(fsParent, coll, &firestore.Document{
		Fields: map[string]firestore.Value{"population": *fsInt(800000)},
	}).DocumentId("SF").Do()
	require.NoError(t, err)
	_, err = svc.Projects.Databases.Documents.CreateDocument(docParent, sub, &firestore.Document{
		Fields: map[string]firestore.Value{"qty": *fsInt(2)},
	}).DocumentId("a").Do()
	require.NoError(t, err)

	// listCollectionIds under a document parent discovers the subcollection.
	ids, err := svc.Projects.Databases.Documents.ListCollectionIds(docParent, &firestore.ListCollectionIdsRequest{}).Do()
	require.NoError(t, err)
	require.Contains(t, ids.CollectionIds, sub)

	// runQuery under the document parent (raw HTTP: the REST response is NDJSON).
	reqBody, _ := json.Marshal(map[string]any{
		"structuredQuery": map[string]any{"from": []map[string]any{{"collectionId": sub}}},
	})
	url := strings.TrimRight(endpoint(), "/") + "/v1/" + docParent + ":runQuery"
	resp, err := http.Post(url, "application/json", strings.NewReader(string(reqBody)))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	body, _ := io.ReadAll(resp.Body)
	var found, done bool
	for _, line := range strings.Split(string(body), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		var msg map[string]any
		require.NoError(t, json.Unmarshal([]byte(line), &msg))
		if doc, ok := msg["document"].(map[string]any); ok {
			name, _ := doc["name"].(string)
			if strings.HasSuffix(name, "/"+coll+"/SF/"+sub+"/a") {
				found = true
			}
		}
		if d, ok := msg["done"].(bool); ok && d {
			done = true
		}
	}
	require.True(t, found, "document-parent runQuery did not return the subcollection document")
	require.True(t, done, "document-parent runQuery did not end with a done frame")

	// runAggregationQuery at the root counts the top-level collection.
	agg, err := svc.Projects.Databases.Documents.RunAggregationQuery(fsParent, &firestore.RunAggregationQueryRequest{
		StructuredAggregationQuery: &firestore.StructuredAggregationQuery{
			StructuredQuery: &firestore.StructuredQuery{
				From: []*firestore.CollectionSelector{{CollectionId: coll}},
			},
			Aggregations: []*firestore.Aggregation{
				{Alias: "total", Count: &firestore.Count{}},
				{Alias: "sum", Sum: &firestore.Sum{Field: &firestore.FieldReference{FieldPath: "population"}}},
			},
		},
	}).Do()
	require.NoError(t, err)
	require.EqualValues(t, 1, agg.Result.AggregateFields["total"].IntegerValue)
	require.EqualValues(t, 800000, agg.Result.AggregateFields["sum"].IntegerValue)
	require.NotEmpty(t, agg.ReadTime)

	// The same aggregation under the document parent counts the subcollection.
	agg, err = svc.Projects.Databases.Documents.RunAggregationQuery(docParent, &firestore.RunAggregationQueryRequest{
		StructuredAggregationQuery: &firestore.StructuredAggregationQuery{
			StructuredQuery: &firestore.StructuredQuery{
				From: []*firestore.CollectionSelector{{CollectionId: sub}},
			},
			Aggregations: []*firestore.Aggregation{
				{Alias: "total", Count: &firestore.Count{}},
			},
		},
	}).Do()
	require.NoError(t, err)
	require.EqualValues(t, 1, agg.Result.AggregateFields["total"].IntegerValue)

	// partitionQuery under the document parent no longer 501s.
	part, err := svc.Projects.Databases.Documents.PartitionQuery(docParent, &firestore.PartitionQueryRequest{
		StructuredQuery: &firestore.StructuredQuery{
			From: []*firestore.CollectionSelector{{CollectionId: sub}},
		},
		PartitionCount: 2,
	}).Do()
	require.NoError(t, err)
	require.NotNil(t, part)
}

// TestSDKFirestoreCompositeIndexRejected verifies strict composite-index
// enforcement: a multi-field orderBy without a registered index is rejected
// with FAILED_PRECONDITION (HTTP 400).
func TestSDKFirestoreCompositeIndexRejected(t *testing.T) {
	coll := unique("cities")
	reqBody, _ := json.Marshal(map[string]any{
		"structuredQuery": map[string]any{
			"from": []map[string]any{{"collectionId": coll}},
			"orderBy": []map[string]any{
				{"field": map[string]any{"fieldPath": "a"}, "direction": "ASCENDING"},
				{"field": map[string]any{"fieldPath": "b"}, "direction": "ASCENDING"},
			},
		},
	})
	url := strings.TrimRight(endpoint(), "/") + "/v1/" + fsParent + ":runQuery"
	resp, err := http.Post(url, "application/json", strings.NewReader(string(reqBody)))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusBadRequest, resp.StatusCode)

	body, _ := io.ReadAll(resp.Body)
	require.Contains(t, string(body), "FAILED_PRECONDITION")
}
