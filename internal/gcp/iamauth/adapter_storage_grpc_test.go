package iamauth

import (
	"context"
	"testing"

	"jaiscloud/internal/clock"
	gcauth "jaiscloud/internal/gcp/auth"
	"jaiscloud/internal/gcp/downscope"
	storagepb "jaiscloud/internal/gcp/grpc/storage/storagepb"
	gcsstore "jaiscloud/internal/gcp/store/gcs"
	"jaiscloud/internal/store"

	iampb "cloud.google.com/go/iam/apiv1/iampb"
	"google.golang.org/grpc/metadata"
)

func storageGRPCEnv(t *testing.T) (*AdapterEnv, *gcsstore.MemoryObjectStore) {
	t.Helper()
	res := store.NewMemoryResourceStore()
	objects := gcsstore.NewMemoryObjectStore()
	if err := objects.CreateBucket(context.Background(), "proj", "bkt", map[string]any{"name": "bkt"}); err != nil {
		t.Fatal(err)
	}
	return &AdapterEnv{Resources: res, BucketMetadata: objects, DefaultProject: "proj"}, objects
}

func TestStorageGRPCResolutionAndResumable(t *testing.T) {
	ctx := context.Background()
	env, objects := storageGRPCEnv(t)
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("storage")
	resolver := adapter.(GRPCResolver)

	r, err := resolver.ResolveGRPC(ctx, env, storagepb.Storage_GetObject_FullMethodName, &storagepb.GetObjectRequest{Bucket: "bkt", Object: "a"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "storage.objects.get" || r.Checks[0].Resource.Parents[0].PolicyID != "bkt" {
		t.Fatalf("GetObject resolution = %+v err=%v", r, err)
	}
	// DeleteBucket uses bucket permission and project from bucket metadata.
	r, err = resolver.ResolveGRPC(ctx, env, storagepb.Storage_DeleteBucket_FullMethodName, &storagepb.DeleteBucketRequest{Name: "projects/_/buckets/bkt"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "storage.buckets.delete" {
		t.Fatalf("DeleteBucket resolution = %+v err=%v", r, err)
	}
	// CreateBucket is project-scoped.
	r, err = resolver.ResolveGRPC(ctx, env, storagepb.Storage_CreateBucket_FullMethodName, &storagepb.CreateBucketRequest{Parent: "projects/proj", BucketId: "new"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Resource.PolicyType != ProjectPolicyType {
		t.Fatalf("CreateBucket resolution = %+v err=%v", r, err)
	}
	// Missing bucket metadata fails closed.
	if _, err := resolver.ResolveGRPC(ctx, env, storagepb.Storage_GetBucket_FullMethodName, &storagepb.GetBucketRequest{Name: "ghost"}); err == nil {
		t.Fatal("missing bucket metadata did not fail closed")
	}
	// Compose checks destination create + every source get.
	r, err = resolver.ResolveGRPC(ctx, env, storagepb.Storage_ComposeObject_FullMethodName, &storagepb.ComposeObjectRequest{
		Destination:   &storagepb.Object{Bucket: "bkt", Name: "out"},
		SourceObjects: []*storagepb.ComposeObjectRequest_SourceObject{{Name: "a"}, {Name: "b"}},
	})
	if err != nil || len(r.Checks) != 3 {
		t.Fatalf("Compose resolution = %+v err=%v", r, err)
	}
	// Rewrite checks source get + destination create.
	r, err = resolver.ResolveGRPC(ctx, env, storagepb.Storage_RewriteObject_FullMethodName, &storagepb.RewriteObjectRequest{
		SourceBucket: "bkt", SourceObject: "a", DestinationBucket: "bkt", DestinationName: "b",
	})
	if err != nil || len(r.Checks) != 2 {
		t.Fatalf("Rewrite resolution = %+v err=%v", r, err)
	}
	// Resumable sessions resolve by stored upload id, not caller-supplied object;
	// unknown upload ids fail closed.
	if err := objects.InitResumable(ctx, gcsstore.ResumableSession{UploadID: "up1", Bucket: "bkt", Name: "obj", LastAccess: clock.RealNow()}); err != nil {
		t.Fatal(err)
	}
	r, err = resolver.ResolveGRPC(ctx, env, storagepb.Storage_QueryWriteStatus_FullMethodName, &storagepb.QueryWriteStatusRequest{UploadId: "up1"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Resource.PolicyID != "bkt/obj" {
		t.Fatalf("QueryWriteStatus resolution = %+v err=%v", r, err)
	}
	if _, err := resolver.ResolveGRPC(ctx, env, storagepb.Storage_QueryWriteStatus_FullMethodName, &storagepb.QueryWriteStatusRequest{UploadId: "missing"}); err == nil {
		t.Fatal("unknown resumable session did not fail closed")
	}
	// Storage IAM testIamPermissions resolves target resource and filters.
	r, err = resolver.ResolveGRPC(ctx, env, storagepb.Storage_TestIamPermissions_FullMethodName, &iampb.TestIamPermissionsRequest{Resource: "projects/_/buckets/bkt"})
	if err != nil || !r.Operation.FilterPermissions || len(r.Checks) != 1 || r.Checks[0].Resource.Type != "bucket" {
		t.Fatalf("TestIamPermissions resolution = %+v err=%v", r, err)
	}
}

func TestStorageGRPCCABOrdering(t *testing.T) {
	ctx := context.Background()
	env, _ := storageGRPCEnv(t)
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("storage")
	resolver := adapter.(GRPCResolver)
	options := `{"accessBoundary":{"accessBoundaryRules":[{"availableResource":"//storage.googleapis.com/projects/_/buckets/bkt","availablePermissions":["inRole:roles/storage.objectViewer"],"availabilityCondition":{"expression":"resource.name.startsWith('projects/_/buckets/bkt/objects/allowed/')"}}]}}`
	rules, err := downscope.ParseOptions(options)
	if err != nil {
		t.Fatal(err)
	}
	token := gcauth.MintDownscopedToken("sa@proj.iam.gserviceaccount.com", "proj", rules)
	ctxTok := metadata.NewIncomingContext(ctx, metadata.Pairs("authorization", "Bearer "+token))
	if _, err := resolver.ResolveGRPC(ctxTok, env, storagepb.Storage_ReadObject_FullMethodName, &storagepb.ReadObjectRequest{Bucket: "bkt", Object: "allowed/a"}); err != nil {
		t.Fatalf("CAB-allowed read failed: %v", err)
	}
	if _, err := resolver.ResolveGRPC(ctxTok, env, storagepb.Storage_ReadObject_FullMethodName, &storagepb.ReadObjectRequest{Bucket: "bkt", Object: "denied/a"}); err == nil {
		t.Fatal("CAB-denied read did not fail")
	}
	if _, err := resolver.ResolveGRPC(ctxTok, env, storagepb.Storage_GetBucket_FullMethodName, &storagepb.GetBucketRequest{Name: "bkt"}); err == nil {
		t.Fatal("downscoped bucket admin was not denied")
	}
}

func TestStorageGRPCTestIamPermissionsParity(t *testing.T) {
	ctx := context.Background()
	env, _ := storageGRPCEnv(t)
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("storage")
	resolver := adapter.(GRPCResolver)

	// Bucket and object IAM probes resolve the same resource shapes as REST.
	bucket, err := resolver.ResolveGRPC(ctx, env, storagepb.Storage_TestIamPermissions_FullMethodName,
		&iampb.TestIamPermissionsRequest{Resource: "projects/_/buckets/bkt"})
	if err != nil || !bucket.Operation.FilterPermissions || len(bucket.Checks) != 1 || bucket.Checks[0].Resource.Type != "bucket" {
		t.Fatalf("gRPC bucket testIamPermissions = %+v err=%v", bucket, err)
	}
	object, err := resolver.ResolveGRPC(ctx, env, storagepb.Storage_TestIamPermissions_FullMethodName,
		&iampb.TestIamPermissionsRequest{Resource: "projects/_/buckets/bkt/objects/obj"})
	if err != nil || !object.Operation.FilterPermissions || len(object.Checks) != 1 || object.Checks[0].Resource.Type != "object" {
		t.Fatalf("gRPC object testIamPermissions = %+v err=%v", object, err)
	}
	// An absent bucket resolves (handler returns empty set) rather than failing
	// closed before the handler runs.
	missing, err := resolver.ResolveGRPC(ctx, env, storagepb.Storage_TestIamPermissions_FullMethodName,
		&iampb.TestIamPermissionsRequest{Resource: "projects/_/buckets/ghost"})
	if err != nil || !missing.Operation.FilterPermissions {
		t.Fatalf("gRPC missing bucket testIamPermissions = %+v err=%v", missing, err)
	}
}

func TestStorageGRPCStreamFollowUpTargetPredicate(t *testing.T) {
	env, _ := storageGRPCEnv(t)
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	adapter, _ := reg.Adapter("storage")
	table, ok := adapter.(interface{ GRPCMethods() map[string]GRPCSpec })
	if !ok {
		t.Fatal("storage adapter exposes no gRPC method table")
	}
	for _, method := range []string{
		storagepb.Storage_WriteObject_FullMethodName,
		storagepb.Storage_BidiWriteObject_FullMethodName,
		storagepb.Storage_BidiReadObject_FullMethodName,
	} {
		spec, ok := table.GRPCMethods()[method]
		if !ok || spec.StreamFollowUpTargetsResource == nil {
			t.Fatalf("%s has no StreamFollowUpTargetsResource predicate", method)
		}
	}
	writeSpec := table.GRPCMethods()[storagepb.Storage_BidiWriteObject_FullMethodName]
	first := &storagepb.BidiWriteObjectRequest{FirstMessage: &storagepb.BidiWriteObjectRequest_UploadId{UploadId: "u1"}}
	if !writeSpec.StreamFollowUpTargetsResource(first) {
		t.Error("BidiWriteObject target message must resolve")
	}
	chunk := &storagepb.BidiWriteObjectRequest{WriteOffset: 10}
	if writeSpec.StreamFollowUpTargetsResource(chunk) {
		t.Error("BidiWriteObject data-only message must reuse prior resolution")
	}
	readSpec := table.GRPCMethods()[storagepb.Storage_BidiReadObject_FullMethodName]
	if !readSpec.StreamFollowUpTargetsResource(&storagepb.BidiReadObjectRequest{ReadObjectSpec: &storagepb.BidiReadObjectSpec{Bucket: "bkt", Object: "o"}}) {
		t.Error("BidiReadObject spec must resolve")
	}
	if readSpec.StreamFollowUpTargetsResource(&storagepb.BidiReadObjectRequest{}) {
		t.Error("BidiReadObject range-only message must reuse prior resolution")
	}
	if !reg.GRPCStreamFollowUpTargetsResource(storagepb.Storage_BidiWriteObject_FullMethodName, first) {
		t.Error("registry predicate did not resolve target message")
	}
}
