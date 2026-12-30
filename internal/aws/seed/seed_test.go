package seed

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	paramstore "jaiscloud/internal/aws/parameter"
	cwlogs "jaiscloud/internal/aws/provider/cloudwatch/logs"
	secretstore "jaiscloud/internal/aws/secret"
	dynamostore "jaiscloud/internal/aws/store/dynamodb"
	s3store "jaiscloud/internal/aws/store/s3"
	sqsstore "jaiscloud/internal/aws/store/sqs"
	streamstore "jaiscloud/internal/aws/store/stream"
	"jaiscloud/internal/model"
	"jaiscloud/internal/persistence/version"
	"jaiscloud/internal/store"
)

func TestLoadInventory(t *testing.T) {
	dir := t.TempDir()
	state := map[string]any{
		"version":           4,
		"terraform_version": "1.6.0",
		"serial":            2,
		"lineage":           "lineage-1",
		"outputs":           map[string]any{},
		"resources": []any{
			map[string]any{
				"mode":     "managed",
				"type":     "aws_s3_bucket",
				"name":     "b",
				"provider": `provider["registry.terraform.io/hashicorp/aws"]`,
				"instances": []any{map[string]any{
					"attributes": map[string]any{"id": "bucket-1", "bucket": "bucket-1"},
				}},
			},
			map[string]any{
				"mode": "data",
				"type": "aws_region",
				"name": "current",
				"instances": []any{map[string]any{
					"attributes": map[string]any{"id": "us-east-1"},
				}},
			},
			map[string]any{
				"module":   "module.app",
				"mode":     "managed",
				"type":     "aws_s3_object",
				"name":     "file",
				"provider": `provider["registry.terraform.io/hashicorp/aws"]`,
				"instances": []any{
					map[string]any{
						"index_key": "one",
						"attributes": map[string]any{
							"id": "bucket-1/file.txt", "bucket": "bucket-1", "key": "file.txt",
						},
					},
					map[string]any{
						"index_key": 0,
						"deposed":   "abc",
						"attributes": map[string]any{
							"id": "bucket-1/old.txt", "bucket": "bucket-1", "key": "old.txt",
						},
					},
				},
			},
		},
	}
	writeStateFile(t, dir, "prod/terraform.tfstate", state)
	if err := os.WriteFile(filepath.Join(dir, ".terraform.lock.hcl"), []byte(`
provider "registry.terraform.io/hashicorp/aws" {
  version     = "5.100.0"
  constraints = "~> 5.100"
}
`), 0o644); err != nil {
		t.Fatal(err)
	}

	inv, err := LoadInventory(dir)
	if err != nil {
		t.Fatalf("LoadInventory: %v", err)
	}
	if len(inv.Workspaces) != 1 {
		t.Fatalf("workspaces = %d, want 1", len(inv.Workspaces))
	}
	ws := inv.Workspaces[0]
	if ws.Name != "prod" {
		t.Errorf("workspace name = %q, want prod", ws.Name)
	}
	if ws.TerraformVersion != "1.6.0" || ws.Serial != 2 || ws.Lineage != "lineage-1" {
		t.Errorf("workspace metadata = %+v", ws)
	}
	if ws.ProviderVersions["registry.terraform.io/hashicorp/aws"] != "5.100.0" {
		t.Errorf("provider versions = %+v", ws.ProviderVersions)
	}
	if len(inv.Resources) != 2 {
		t.Fatalf("managed resources = %d, want 2", len(inv.Resources))
	}
	if len(inv.ResourcesOfType("aws_region")) != 0 {
		t.Error("data source should be ignored")
	}
	objs := inv.ResourcesOfType("aws_s3_object")
	if len(objs) != 1 {
		t.Fatalf("aws_s3_object resources = %d, want 1", len(objs))
	}
	if objs[0].Address != `module.app.aws_s3_object.file["one"]` {
		t.Errorf("address = %q", objs[0].Address)
	}
	if objs[0].AttrString("bucket") != "bucket-1" || objs[0].AttrString("key") != "file.txt" {
		t.Errorf("attrs = %+v", objs[0].Attributes)
	}
}

func TestExportS3FiltersRuntimeObjectsAndBlobs(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "s3.tfstate", managedState(
		"aws_s3_object", "file", map[string]any{
			"id": "managed-bucket/file.txt", "bucket": "managed-bucket", "key": "file.txt",
		},
	))

	s3 := s3store.NewMemoryS3ObjectMetaStore()
	ctx := context.Background()
	if err := s3.CreateBucket(ctx, "managed-bucket", map[string]any{"AccountID": "000000000000"}); err != nil {
		t.Fatal(err)
	}
	if err := s3.PutObjectMeta(ctx, "managed-bucket", "file.txt", s3store.ObjectMeta{
		Key: "file.txt", ETag: "etag1", Size: 7, ContentType: "text/plain",
	}); err != nil {
		t.Fatal(err)
	}
	if err := s3.PutObjectMeta(ctx, "managed-bucket", "runtime.txt", s3store.ObjectMeta{
		Key: "runtime.txt", ETag: "etag2", Size: 8, ContentType: "text/plain",
	}); err != nil {
		t.Fatal(err)
	}
	var snap bytes.Buffer
	if err := s3.Snapshot(ctx, &snap); err != nil {
		t.Fatal(err)
	}

	snapshotPath := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, snapshotPath, map[string]json.RawMessage{
		"s3_objects": snap.Bytes(),
	}, map[string][]byte{
		"managed-bucket/file.txt":             []byte("managed"),
		"managed-bucket/runtime.txt":          []byte("runtime"),
		"managed-bucket/__parts__/u1/part1":   []byte("part"),
		"lambda-code/000/fn/$LATEST/code.zip": []byte("zip"),
	})

	outPath := filepath.Join(dir, "seed.tar.gz")
	manifestPath := filepath.Join(dir, "seed-manifest.json")
	m, err := Export(ExportOptions{
		SnapshotPath: snapshotPath,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      outPath,
		ManifestPath: manifestPath,
	})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}

	env, blobs := readTarball(t, outPath)
	if env.SchemaVersion != version.CodeSnapshotVersion || env.Cloud != "aws" {
		t.Errorf("envelope = %+v", env)
	}
	if len(blobs) != 2 {
		t.Fatalf("blobs kept = %v, want managed object + lambda code", keysOf(blobs))
	}
	if string(blobs["managed-bucket/file.txt"]) != "managed" {
		t.Errorf("managed blob = %q", blobs["managed-bucket/file.txt"])
	}
	if _, ok := blobs["lambda-code/000/fn/$LATEST/code.zip"]; !ok {
		t.Error("lambda code blob should be retained")
	}
	if _, ok := blobs["managed-bucket/runtime.txt"]; ok {
		t.Error("runtime object blob should be removed")
	}
	if _, ok := blobs["managed-bucket/__parts__/u1/part1"]; ok {
		t.Error("multipart part blob should be removed")
	}

	var got map[string]any
	if err := json.Unmarshal(env.Stores["s3_objects"], &got); err != nil {
		t.Fatal(err)
	}
	objects := got["objects"].(map[string]any)["managed-bucket"].(map[string]any)
	if _, ok := objects["file.txt"]; !ok {
		t.Error("managed object metadata missing")
	}
	if _, ok := objects["runtime.txt"]; ok {
		t.Error("runtime object metadata should be removed")
	}
	if uploads := got["uploads"].(map[string]any); len(uploads) != 0 {
		t.Error("uploads should be empty")
	}

	// Restore into a fresh store to prove the projected snapshot is importable.
	fresh := s3store.NewMemoryS3ObjectMetaStore()
	if err := fresh.Restore(ctx, bytes.NewReader(env.Stores["s3_objects"])); err != nil {
		t.Fatalf("restore projected s3_objects: %v", err)
	}
	if _, err := fresh.GetObjectMeta(ctx, "managed-bucket", "file.txt"); err != nil {
		t.Errorf("managed object missing after restore: %v", err)
	}
	if _, err := fresh.GetObjectMeta(ctx, "managed-bucket", "runtime.txt"); err == nil {
		t.Error("runtime object still present after restore")
	}
	if _, err := fresh.GetBucket(ctx, "managed-bucket"); err != nil {
		t.Errorf("bucket missing after restore: %v", err)
	}

	if m.SourceSnapshotSHA256 == "" || m.SeedSHA256 == "" {
		t.Error("manifest checksums missing")
	}
	if m.Blobs.Kept != 2 || m.Blobs.Cleared != 2 {
		t.Errorf("blob report = %+v", m.Blobs)
	}
	if m.Policies[0].Name != "s3_objects" || m.Policies[0].Cleared != 1 {
		t.Errorf("s3 policy report = %+v", m.Policies[0])
	}
	if _, err := os.Stat(manifestPath); err != nil {
		t.Errorf("manifest not written: %v", err)
	}
}

func TestExportS3MissingManagedObjectFails(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "s3.tfstate", managedState(
		"aws_s3_object", "file", map[string]any{
			"id": "managed-bucket/missing.txt", "bucket": "managed-bucket", "key": "missing.txt",
		},
	))
	s3 := s3store.NewMemoryS3ObjectMetaStore()
	ctx := context.Background()
	if err := s3.CreateBucket(ctx, "managed-bucket", nil); err != nil {
		t.Fatal(err)
	}
	var snap bytes.Buffer
	if err := s3.Snapshot(ctx, &snap); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, path, map[string]json.RawMessage{"s3_objects": snap.Bytes()}, nil)

	_, err := Export(ExportOptions{
		SnapshotPath: path,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      filepath.Join(dir, "seed.tar.gz"),
	})
	if err == nil {
		t.Fatal("expected missing managed S3 object to fail")
	}
}

func TestExportDynamoStreamsSQSAndResources(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "data.tfstate", managedState(
		"aws_dynamodb_table_item", "item", map[string]any{
			"id":         "Orders|managed",
			"table_name": "Orders",
			"hash_key":   "id",
			"range_key":  nil,
			"item":       `{"id":{"S":"managed"},"v":{"S":"keep"}}`,
		},
	))

	ctx := context.Background()
	dynamo := dynamostore.NewBundledDynamoDBItemStore()
	if err := dynamo.CreateTableSchema(ctx, "000000000000", "us-east-1", dynamostore.TableSchema{
		TableName: "Orders", PKAttr: "id", PKType: "S", BillingMode: "PAY_PER_REQUEST",
	}); err != nil {
		t.Fatal(err)
	}
	managedItem := map[string]any{"id": map[string]any{"S": "managed"}, "v": map[string]any{"S": "keep"}}
	runtimeItem := map[string]any{"id": map[string]any{"S": "runtime"}, "v": map[string]any{"S": "drop"}}
	if _, err := dynamo.PutItem(ctx, "000000000000", "us-east-1", "Orders", "hash-managed", managedItem, dynamostore.ConditionSpec{}); err != nil {
		t.Fatal(err)
	}
	if _, err := dynamo.PutItem(ctx, "000000000000", "us-east-1", "Orders", "hash-runtime", runtimeItem, dynamostore.ConditionSpec{}); err != nil {
		t.Fatal(err)
	}
	var dynamoSnap bytes.Buffer
	if err := dynamo.Snapshot(ctx, &dynamoSnap); err != nil {
		t.Fatal(err)
	}

	sqs := sqsstore.NewBundledSQSStore()
	for _, body := range []string{"one", "two"} {
		if _, _, err := sqs.Send(ctx, "000000000000", "us-east-1", sqsstore.SQSMessage{
			MessageID: "m-" + body, QueueURL: "http://queue/Orders", Body: body,
		}); err != nil {
			t.Fatal(err)
		}
	}
	var sqsSnap bytes.Buffer
	if err := sqs.Snapshot(ctx, &sqsSnap); err != nil {
		t.Fatal(err)
	}

	streams := streamstore.NewMemoryStreamStore()
	streams.Enable("Orders", "arn:aws:dynamodb:us-east-1:000000000000:table/Orders/stream/label")
	streams.Append("Orders", streamstore.Record{EventID: "e1", EventName: "INSERT"})
	streams.Append("Orders", streamstore.Record{EventID: "e2", EventName: "MODIFY"})
	var streamSnap bytes.Buffer
	if err := streams.Snapshot(ctx, &streamSnap); err != nil {
		t.Fatal(err)
	}

	res := store.NewMemoryResourceStore()
	tableData := map[string]any{
		"TableName":      "Orders",
		"ItemCount":      2,
		"TableSizeBytes": 123,
		"GlobalSecondaryIndexes": []any{
			map[string]any{"IndexName": "g1", "ItemCount": 2, "IndexSizeBytes": 50},
		},
	}
	rawTable, _ := json.Marshal(tableData)
	if err := res.Create(ctx, "000000000000", "us-east-1", store.ResourceEntry{
		Type: "dynamodb_tables", ID: "Orders", Data: rawTable,
	}); err != nil {
		t.Fatal(err)
	}
	var resSnap bytes.Buffer
	if err := res.Snapshot(ctx, &resSnap); err != nil {
		t.Fatal(err)
	}

	snapshotPath := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, snapshotPath, map[string]json.RawMessage{
		"dynamodb_items":   dynamoSnap.Bytes(),
		"dynamodb_streams": streamSnap.Bytes(),
		"sqs_messages":     sqsSnap.Bytes(),
		"resources":        resSnap.Bytes(),
	}, nil)
	outPath := filepath.Join(dir, "seed.tar.gz")
	m, err := Export(ExportOptions{
		SnapshotPath: snapshotPath,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      outPath,
		ManifestPath: filepath.Join(dir, "manifest.json"),
	})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	_ = m
	env, _ := readTarball(t, outPath)

	// DynamoDB projected store restores and preserves only the managed item.
	if err := dynamo.Restore(ctx, bytes.NewReader(env.Stores["dynamodb_items"])); err != nil {
		t.Fatalf("restore projected dynamodb_items: %v", err)
	}
	dynamo = dynamostore.NewBundledDynamoDBItemStore()
	if err := dynamo.Restore(ctx, bytes.NewReader(env.Stores["dynamodb_items"])); err != nil {
		t.Fatalf("restore projected dynamodb_items into fresh store: %v", err)
	}
	if item, err := dynamo.GetItem(ctx, "000000000000", "us-east-1", "Orders", "hash-managed"); err != nil || item == nil {
		t.Errorf("managed item missing after restore: item=%v err=%v", item, err)
	}
	if item, err := dynamo.GetItem(ctx, "000000000000", "us-east-1", "Orders", "hash-runtime"); err != nil || item != nil {
		t.Errorf("runtime item present after restore: item=%v err=%v", item, err)
	}

	// DynamoDB stream config survives but records are gone.
	freshStreams := streamstore.NewMemoryStreamStore()
	if err := freshStreams.Restore(ctx, bytes.NewReader(env.Stores["dynamodb_streams"])); err != nil {
		t.Fatalf("restore projected dynamodb_streams: %v", err)
	}
	if !freshStreams.IsEnabled("Orders") {
		t.Error("stream enabled flag lost")
	}
	if recs, _ := freshStreams.GetRecords("Orders", -1); len(recs) != 0 {
		t.Errorf("stream records survived: %d", len(recs))
	}

	// SQS queue structure survives but messages are gone.
	freshSQS := sqsstore.NewBundledSQSStore()
	if err := freshSQS.Restore(ctx, bytes.NewReader(env.Stores["sqs_messages"])); err != nil {
		t.Fatalf("restore projected sqs_messages: %v", err)
	}
	if msgs, _, err := freshSQS.Peek(ctx, "000000000000", "us-east-1", "http://queue/Orders", 0, 10); err != nil || len(msgs) != 0 {
		t.Errorf("messages survived after restore: msgs=%d err=%v", len(msgs), err)
	}

	// Resources table counts are recomputed to zero.
	freshRes := store.NewMemoryResourceStore()
	if err := freshRes.Restore(ctx, bytes.NewReader(env.Stores["resources"])); err != nil {
		t.Fatalf("restore projected resources: %v", err)
	}
	e, err := freshRes.Get(ctx, "000000000000", "us-east-1", "dynamodb_tables", "Orders")
	if err != nil {
		t.Fatalf("table resource missing: %v", err)
	}
	var tableAfter map[string]any
	if err := json.Unmarshal(e.Data, &tableAfter); err != nil {
		t.Fatal(err)
	}
	if tableAfter["ItemCount"].(float64) != 0 || tableAfter["TableSizeBytes"].(float64) != 0 {
		t.Errorf("table counts = %v/%v, want zero", tableAfter["ItemCount"], tableAfter["TableSizeBytes"])
	}
	gsi := tableAfter["GlobalSecondaryIndexes"].([]any)[0].(map[string]any)
	if gsi["ItemCount"].(float64) != 0 || gsi["IndexSizeBytes"].(float64) != 0 {
		t.Errorf("gsi counts = %v/%v, want zero", gsi["ItemCount"], gsi["IndexSizeBytes"])
	}
}

func TestExportLogsClearsEventsAndUnmanagedStreams(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "logs.tfstate", managedState(
		"aws_cloudwatch_log_stream", "managed", map[string]any{
			"id":             "arn:aws:logs:us-east-1:000000000000:log-group:/app:log-stream:managed",
			"log_group_name": "/app",
			"name":           "managed",
		},
	))
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	p := cwlogs.NewWithStore(res)
	call := func(action string, params map[string]any) {
		t.Helper()
		resp, err := p.Routes()["CloudWatchLogs."+action](ctx, &model.NormalizedRequest{
			Service: "logs", Region: "us-east-1", AccountID: "000000000000", Params: params,
			ResourceID: func(_, name string) string {
				return "arn:aws:logs:us-east-1:000000000000:log-group:" + name
			},
		})
		if err != nil {
			t.Fatalf("%s: %v", action, err)
		}
		_ = resp
	}
	call("CreateLogGroup", map[string]any{"logGroupName": "/app"})
	call("PutRetentionPolicy", map[string]any{"logGroupName": "/app", "retentionInDays": 14})
	for _, stream := range []string{"managed", "runtime"} {
		call("CreateLogStream", map[string]any{"logGroupName": "/app", "logStreamName": stream})
		call("PutLogEvents", map[string]any{
			"logGroupName": "/app", "logStreamName": stream,
			"logEvents": []any{map[string]any{"timestamp": 1000.0, "message": "secret " + stream}},
		})
	}
	var logsSnap, resSnap bytes.Buffer
	if err := p.Snapshot(ctx, &logsSnap); err != nil {
		t.Fatal(err)
	}
	if err := res.Snapshot(ctx, &resSnap); err != nil {
		t.Fatal(err)
	}
	snapshotPath := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, snapshotPath, map[string]json.RawMessage{
		"cw_logs":   logsSnap.Bytes(),
		"resources": resSnap.Bytes(),
	}, nil)
	outPath := filepath.Join(dir, "seed.tar.gz")
	if _, err := Export(ExportOptions{
		SnapshotPath: snapshotPath,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      outPath,
	}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	env, _ := readTarball(t, outPath)

	fresh := cwlogs.New()
	if err := fresh.Restore(ctx, bytes.NewReader(env.Stores["cw_logs"])); err != nil {
		t.Fatalf("restore projected cw_logs: %v", err)
	}
	nr := func(params map[string]any) *model.NormalizedRequest {
		return &model.NormalizedRequest{
			Service: "logs", Region: "us-east-1", AccountID: "000000000000", Params: params,
			ResourceID: func(_, name string) string {
				return "arn:aws:logs:us-east-1:000000000000:log-group:" + name
			},
		}
	}
	resp, err := fresh.Routes()["CloudWatchLogs.GetLogEvents"](ctx, nr(map[string]any{
		"logGroupName": "/app", "logStreamName": "managed",
	}))
	if err != nil {
		t.Fatalf("managed stream read after seed: %v", err)
	}
	if events := resp.Data["events"]; events != nil {
		if arr, ok := events.([]any); !ok || len(arr) != 0 {
			t.Errorf("managed stream events = %#v, want empty", events)
		}
	}
	if _, err := fresh.Routes()["CloudWatchLogs.GetLogEvents"](ctx, nr(map[string]any{
		"logGroupName": "/app", "logStreamName": "runtime",
	})); err == nil {
		t.Error("runtime stream survived seed")
	}
	resp, err = fresh.Routes()["CloudWatchLogs.DescribeLogGroups"](ctx, nr(map[string]any{"logGroupNamePrefix": "/app"}))
	if err != nil {
		t.Fatalf("DescribeLogGroups: %v", err)
	}
	groups := resp.Data["logGroups"].([]any)
	if len(groups) != 1 {
		t.Fatalf("log groups after seed = %d, want 1", len(groups))
	}
	g := groups[0].(map[string]any)
	if numAsInt(g["retentionInDays"]) != 14 {
		t.Errorf("retention = %v, want 14", g["retentionInDays"])
	}
	if numAsInt(g["storedBytes"]) != 0 {
		t.Errorf("storedBytes = %v, want 0", g["storedBytes"])
	}

	// The resources/logs_state mirror must not retain the old events either.
	freshRes := store.NewMemoryResourceStore()
	if err := freshRes.Restore(ctx, bytes.NewReader(env.Stores["resources"])); err != nil {
		t.Fatal(err)
	}
	e, err := freshRes.Get(ctx, "000000000000", store.GlobalRegion, "logs_state", "state")
	if err != nil {
		t.Fatalf("logs_state mirror missing: %v", err)
	}
	if bytes.Contains(e.Data, []byte("secret runtime")) || bytes.Contains(e.Data, []byte("secret managed")) {
		t.Error("logs_state mirror still contains event payloads")
	}
}

func TestExportClearsOtherRuntimeStores(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "empty.tfstate", managedState(
		"aws_s3_bucket", "b", map[string]any{"id": "b", "bucket": "b"},
	))
	stores := map[string]json.RawMessage{
		"cloudwatch_metrics": json.RawMessage(`{"rings":{"a":{"account":"x","points":[1]}}}`),
		"sts-sessions":       json.RawMessage(`{"AKIA":{"session_kind":"assumed-role"}}`),
		"kinesis": json.RawMessage(`{"streams":{"arn:aws:kinesis:us-east-1:1:stream/s":{` +
			`"Stream":{"StreamName":"s"},"Shards":[{"Shard":{"ShardId":"shard-1"},"Records":[{"data":"x"}],"NextSeq":2}]}},` +
			`"name_scope":{},"iterators":{"tok":{"seq":1}}}`),
		"ecr": json.RawMessage(`{"repos":{"repo":{"Name":"repo","Images":{"sha":{"Digest":"sha"}}}},` +
			`"ptc_rules":{},"replication_config":""}`),
		"stepfunctions": json.RawMessage(`{"machines":{"arn:sm":{"Name":"m"}},"executions":{"e":{"Name":"exec"}},` +
			`"activities":{},"tags":{}}`),
	}
	path := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, path, stores, nil)
	outPath := filepath.Join(dir, "seed.tar.gz")
	if _, err := Export(ExportOptions{
		SnapshotPath: path,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      outPath,
	}); err != nil {
		t.Fatalf("Export: %v", err)
	}
	env, _ := readTarball(t, outPath)

	if got := string(mustCompact(t, env.Stores["cloudwatch_metrics"])); got != `{"rings":{}}` {
		t.Errorf("cloudwatch_metrics = %s", got)
	}
	if got := string(mustCompact(t, env.Stores["sts-sessions"])); got != `{}` {
		t.Errorf("sts-sessions = %s", got)
	}
	var kin map[string]any
	if err := json.Unmarshal(env.Stores["kinesis"], &kin); err != nil {
		t.Fatal(err)
	}
	if iters := kin["iterators"].(map[string]any); len(iters) != 0 {
		t.Errorf("kinesis iterators not cleared: %v", iters)
	}
	shard := kin["streams"].(map[string]any)["arn:aws:kinesis:us-east-1:1:stream/s"].(map[string]any)["Shards"].([]any)[0].(map[string]any)
	if len(shard["Records"].([]any)) != 0 {
		t.Errorf("kinesis records not cleared: %v", shard["Records"])
	}
	if numAsInt(shard["NextSeq"]) != 2 {
		t.Errorf("kinesis NextSeq not preserved: %v", shard["NextSeq"])
	}
	var ecr map[string]any
	if err := json.Unmarshal(env.Stores["ecr"], &ecr); err != nil {
		t.Fatal(err)
	}
	repo := ecr["repos"].(map[string]any)["repo"].(map[string]any)
	if len(repo["Images"].(map[string]any)) != 0 || repo["Name"] != "repo" {
		t.Errorf("ecr repo = %v", repo)
	}
	var sfn map[string]any
	if err := json.Unmarshal(env.Stores["stepfunctions"], &sfn); err != nil {
		t.Fatal(err)
	}
	if len(sfn["executions"].(map[string]any)) != 0 {
		t.Errorf("stepfunctions executions not cleared: %v", sfn["executions"])
	}
	if _, ok := sfn["machines"].(map[string]any)["arn:sm"]; !ok {
		t.Error("stepfunctions state machine lost")
	}
}

func mustCompact(t *testing.T, raw json.RawMessage) []byte {
	t.Helper()
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestExportSecretsAndParameters(t *testing.T) {
	dir := t.TempDir()
	state := map[string]any{
		"version":           4,
		"terraform_version": "1.6.0",
		"resources": []any{
			map[string]any{
				"mode": "managed", "type": "aws_secretsmanager_secret_version", "name": "v",
				"instances": []any{map[string]any{"attributes": map[string]any{
					"id":             "app-abc123|managed-v1",
					"secret_id":      "arn:aws:secretsmanager:us-east-1:000000000000:secret:app-abc123",
					"version_id":     "managed-v1",
					"version_stages": []any{"AWSCURRENT"},
				}}},
			},
			map[string]any{
				"mode": "managed", "type": "aws_ssm_parameter", "name": "p",
				"instances": []any{map[string]any{"attributes": map[string]any{
					"id": "managed-param", "name": "/app/managed", "type": "String", "value": "managed-value",
				}}},
			},
		},
	}
	writeStateFile(t, filepath.Join(dir, "tfstates"), "sp.tfstate", state)

	ctx := context.Background()
	sec := secretstore.NewMemorySecretStore()
	if err := sec.CreateSecret(ctx, secretstore.SecretEntry{
		AccountID: "000000000000", Region: "us-east-1", SecretID: "secret-1",
		Name: "app", RandomSuffix: "abc123",
	}); err != nil {
		t.Fatal(err)
	}
	if err := sec.PutVersion(ctx, secretstore.VersionEntry{
		AccountID: "000000000000", Region: "us-east-1", SecretID: "secret-1",
		VersionID: "managed-v1", SecretBinary: []byte("managed"), Stages: []string{"AWSCURRENT"},
	}); err != nil {
		t.Fatal(err)
	}
	if err := sec.PutVersion(ctx, secretstore.VersionEntry{
		AccountID: "000000000000", Region: "us-east-1", SecretID: "secret-1",
		VersionID: "runtime-v2", SecretBinary: []byte("runtime"), Stages: []string{"AWSPREVIOUS"},
	}); err != nil {
		t.Fatal(err)
	}
	var secSnap bytes.Buffer
	if err := sec.Snapshot(ctx, &secSnap); err != nil {
		t.Fatal(err)
	}

	param := paramstore.NewMemoryParameterStore()
	putParam := func(name, value string) {
		if err := param.PutParameter(ctx, &paramstore.ParameterEntry{
			AccountID: "000000000000", Region: "us-east-1", Name: name,
			Type: "String", Value: []byte(value), Tier: "Standard",
		}, true); err != nil {
			t.Fatal(err)
		}
	}
	putParam("/app/managed", "old-value")
	if _, err := param.LabelParameterVersion(ctx, "000000000000", "/app/managed", 1, []string{"old"}); err != nil {
		t.Fatal(err)
	}
	putParam("/app/managed", "managed-value")
	if _, err := param.LabelParameterVersion(ctx, "000000000000", "/app/managed", 2, []string{"live"}); err != nil {
		t.Fatal(err)
	}
	putParam("/app/runtime", "runtime-value")
	var paramSnap bytes.Buffer
	if err := param.Snapshot(ctx, &paramSnap); err != nil {
		t.Fatal(err)
	}

	snapshotPath := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, snapshotPath, map[string]json.RawMessage{
		"secrets":    secSnap.Bytes(),
		"parameters": paramSnap.Bytes(),
	}, nil)
	outPath := filepath.Join(dir, "seed.tar.gz")
	m, err := Export(ExportOptions{
		SnapshotPath: snapshotPath,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      outPath,
		ManifestPath: filepath.Join(dir, "manifest.json"),
	})
	if err != nil {
		t.Fatalf("Export: %v", err)
	}
	env, _ := readTarball(t, outPath)

	freshSec := secretstore.NewMemorySecretStore()
	if err := freshSec.Restore(ctx, bytes.NewReader(env.Stores["secrets"])); err != nil {
		t.Fatalf("restore secrets: %v", err)
	}
	if _, err := freshSec.GetVersion(ctx, "secret-1", "managed-v1"); err != nil {
		t.Errorf("managed secret version missing: %v", err)
	}
	if _, err := freshSec.GetVersion(ctx, "secret-1", "runtime-v2"); err == nil {
		t.Error("runtime secret version survived")
	}
	if _, err := freshSec.GetSecret(ctx, "secret-1"); err != nil {
		t.Errorf("secret metadata missing: %v", err)
	}

	freshParam := paramstore.NewMemoryParameterStore()
	if err := freshParam.Restore(ctx, bytes.NewReader(env.Stores["parameters"])); err != nil {
		t.Fatalf("restore parameters: %v", err)
	}
	p, err := freshParam.GetParameter(ctx, "000000000000", "/app/managed")
	if err != nil || string(p.Value) != "managed-value" {
		t.Errorf("managed parameter = %+v err=%v", p, err)
	}
	if hist, err := freshParam.GetParameterHistory(ctx, "000000000000", "/app/managed"); err != nil || len(hist) != 0 {
		t.Errorf("parameter history survived: %v err=%v", hist, err)
	}
	if labels, _ := freshParam.GetLabelsByVersion(ctx, "000000000000", "/app/managed", 2); len(labels) != 1 || labels[0] != "live" {
		t.Errorf("current labels = %v", labels)
	}
	if labels, _ := freshParam.GetLabelsByVersion(ctx, "000000000000", "/app/managed", 1); len(labels) != 0 {
		t.Errorf("old label survived: %v", labels)
	}
	if _, err := freshParam.GetParameter(ctx, "000000000000", "/app/runtime"); err != nil {
		t.Errorf("unmanaged current parameter metadata/value missing: %v", err)
	}
	if byName := policyReportsByName(m); byName["secrets"].Cleared != 1 || byName["secrets"].PreservedManaged != 1 {
		t.Errorf("secrets policy report = %+v", byName["secrets"])
	}
	if byName := policyReportsByName(m); byName["parameters"].Cleared < 1 || byName["parameters"].PreservedManaged != 1 {
		t.Errorf("parameters policy report = %+v", byName["parameters"])
	}
}

func policyReportsByName(m *Manifest) map[string]PolicyReport {
	out := make(map[string]PolicyReport, len(m.Policies))
	for _, p := range m.Policies {
		out[p.Name] = p
	}
	return out
}

func TestExportRejectsUnknownStoreAndBlobNamespace(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "empty.tfstate", managedState(
		"aws_s3_bucket", "b", map[string]any{"id": "b", "bucket": "b"},
	))
	path := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, path, map[string]json.RawMessage{
		"mystery_store": json.RawMessage(`{}`),
	}, nil)
	_, err := Export(ExportOptions{
		SnapshotPath: path,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      filepath.Join(dir, "seed.tar.gz"),
	})
	if err == nil {
		t.Fatal("expected unknown store error")
	}

	// Now a known store but an unowned blob namespace.
	path2 := filepath.Join(dir, "full2.tar.gz")
	buildExportTarball(t, path2, map[string]json.RawMessage{
		"s3_objects": json.RawMessage(`{"buckets":{"b":{}},"objects":{"b":{}},"uploads":{},"versions":{"b":{}},"versioning_status":{}}`),
	}, map[string][]byte{"mystery/foo": []byte("x")})
	_, err = Export(ExportOptions{
		SnapshotPath: path2,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      filepath.Join(dir, "seed2.tar.gz"),
	})
	if err == nil {
		t.Fatal("expected unknown blob namespace error")
	}
	out3 := filepath.Join(dir, "seed3.tar.gz")
	m, err := Export(ExportOptions{
		SnapshotPath: path2,
		TFStateDir:   filepath.Join(dir, "tfstates"),
		OutPath:      out3,
		UnknownBlobs: "drop",
	})
	if err != nil {
		t.Fatalf("drop unknown blobs: %v", err)
	}
	if len(m.Blobs.UnknownDroppedNs) != 1 || m.Blobs.UnknownDroppedNs[0] != "mystery" {
		t.Errorf("unknown dropped namespaces = %v", m.Blobs.UnknownDroppedNs)
	}
	if _, blobs := readTarball(t, out3); len(blobs) != 0 {
		t.Errorf("unknown blob was not dropped: %v", keysOf(blobs))
	}
}

func TestExportDeterministic(t *testing.T) {
	dir := t.TempDir()
	writeStateFile(t, filepath.Join(dir, "tfstates"), "s3.tfstate", managedState(
		"aws_s3_object", "file", map[string]any{
			"id": "b/f", "bucket": "b", "key": "f",
		},
	))
	path := filepath.Join(dir, "full.tar.gz")
	buildExportTarball(t, path, map[string]json.RawMessage{
		"s3_objects": json.RawMessage(`{"buckets":{"b":{}},"objects":{"b":{"f":{"key":"f","size":1}}},"uploads":{},"versions":{"b":{}},"versioning_status":{}}`),
	}, map[string][]byte{"b/f": []byte("x")})
	out1 := filepath.Join(dir, "seed1.tar.gz")
	out2 := filepath.Join(dir, "seed2.tar.gz")
	for _, out := range []string{out1, out2} {
		if _, err := Export(ExportOptions{
			SnapshotPath:    path,
			TFStateDir:      filepath.Join(dir, "tfstates"),
			OutPath:         out,
			IncludeTFStates: true,
		}); err != nil {
			t.Fatalf("Export %s: %v", out, err)
		}
	}
	h1, _ := fileSHA256(out1)
	h2, _ := fileSHA256(out2)
	if h1 != h2 {
		t.Errorf("seed output not deterministic: %s != %s", h1, h2)
	}
	names := readTarNames(t, out1)
	if _, ok := names["tfstates/s3.tfstate"]; !ok {
		t.Errorf("included tfstate missing: %v", names)
	}
}

func readTarNames(t *testing.T, path string) map[string]struct{} {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	out := map[string]struct{}{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		out[hdr.Name] = struct{}{}
	}
	return out
}

// ─── test helpers ────────────────────────────────────────────────────────────

func writeStateFile(t *testing.T, dir, rel string, state any) {
	t.Helper()
	full := filepath.Join(dir, rel)
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(full, b, 0o644); err != nil {
		t.Fatal(err)
	}
}

func managedState(typ, name string, attrs map[string]any) map[string]any {
	return map[string]any{
		"version":           4,
		"terraform_version": "1.6.0",
		"serial":            1,
		"lineage":           "test-lineage",
		"resources": []any{
			map[string]any{
				"mode":     "managed",
				"type":     typ,
				"name":     name,
				"provider": `provider["registry.terraform.io/hashicorp/aws"]`,
				"instances": []any{map[string]any{
					"attributes": attrs,
				}},
			},
		},
	}
}

func buildExportTarball(t *testing.T, path string, stores map[string]json.RawMessage, blobs map[string][]byte) {
	t.Helper()
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	gz := gzip.NewWriter(f)
	tw := tar.NewWriter(gz)
	env := version.Envelope{
		SchemaVersion: version.CodeSnapshotVersion,
		InstanceID:    "test-instance",
		Cloud:         "aws",
		Region:        "us-east-1",
		AccountID:     "000000000000",
		CreatedAt:     time.Unix(1, 0).UTC(),
		Stores:        stores,
	}
	envBytes, err := json.Marshal(env)
	if err != nil {
		t.Fatal(err)
	}
	if err := writeTarEntry(tw, "envelope.json", envBytes); err != nil {
		t.Fatal(err)
	}
	blobKeys := make([]string, 0, len(blobs))
	for k := range blobs {
		blobKeys = append(blobKeys, k)
	}
	sort.Strings(blobKeys)
	for _, k := range blobKeys {
		if err := writeTarEntry(tw, "blobs/"+k, blobs[k]); err != nil {
			t.Fatal(err)
		}
	}
	if err := tw.Close(); err != nil {
		t.Fatal(err)
	}
	if err := gz.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

func readTarball(t *testing.T, path string) (version.Envelope, map[string][]byte) {
	t.Helper()
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	var env version.Envelope
	blobs := map[string][]byte{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		if hdr.Name == "envelope.json" {
			if err := json.Unmarshal(data, &env); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if len(hdr.Name) > len("blobs/") && hdr.Name[:len("blobs/")] == "blobs/" {
			blobs[hdr.Name[len("blobs/"):]] = data
		}
	}
	return env, blobs
}

func numAsInt(v any) int64 {
	switch n := v.(type) {
	case int:
		return int64(n)
	case int64:
		return n
	case float64:
		return int64(n)
	}
	return -1
}

func keysOf(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
