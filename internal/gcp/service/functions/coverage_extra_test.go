package functions

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/executor/container"
	"jaiscloud/internal/gcp/eventing"
	functionsstore "jaiscloud/internal/gcp/store/functions"
	"jaiscloud/internal/gcp/store/gcs"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
	"jaiscloud/internal/virtualtime"
)

func TestFunctionsSimpleSurfaceIAMLocationsAndSource(t *testing.T) {
	ctx := context.Background()
	fs := functionsstore.NewMemoryStore()
	res := store.NewMemoryResourceStore()
	blobs := blobfs.NewMemoryBlobStore()
	imageCalled := false
	s := NewService(fs, res,
		WithRuntimeImageResolver(func(f functionsstore.Function) string {
			imageCalled = true
			return "image:" + f.ID
		}),
		WithEventTargets(fakeTargets{}),
		WithSubscriptions(&fakeSubs{}),
		WithSourceBuckets(testBucketEnsurer{}),
	)
	if s.Resources() != res {
		t.Fatal("Resources did not return the shared store")
	}
	s.SetEventTargets(nil)
	s.SetSubscriptions(nil)
	if !IsNotFound(mapErr(functionsstore.ErrNoSuchFunction)) {
		t.Fatal("IsNotFound(mapErr(ErrNoSuchFunction)) = false")
	}
	if IsNotFound(errors.New("other")) {
		t.Fatal("IsNotFound(other) = true")
	}
	if !IsNotFound(&model.ProviderError{Code: "NotFound"}) {
		t.Fatal("IsNotFound(provider NotFound) = false")
	}

	if got := LocationJSON("p", "us-central1"); got["name"] != "projects/p/locations/us-central1" ||
		got["locationId"] != "us-central1" || got["displayName"] != "us-central1" {
		t.Fatalf("LocationJSON = %v", got)
	}
	locs, next, err := s.ListLocations("p", 5, "")
	if err != nil || len(locs) != 5 || next == "" {
		t.Fatalf("ListLocations = %d/%q/%v", len(locs), next, err)
	}
	if _, _, err := s.ListLocations("p", -1, ""); err == nil {
		t.Fatal("ListLocations negative pageSize should fail")
	}
	if _, err := s.GetLocation("p", ""); err == nil {
		t.Fatal("GetLocation empty location should fail")
	}
	if loc, err := s.GetLocation("p", "us-east1"); err != nil || loc["locationId"] != "us-east1" {
		t.Fatalf("GetLocation = %v, %v", loc, err)
	}

	// Missing function IAM paths.
	if _, err := s.GetIamPolicy(ctx, "p", "us-central1", "missing"); err == nil {
		t.Fatal("GetIamPolicy missing succeeded")
	}
	if _, err := s.SetIamPolicy(ctx, "p", "us-central1", "missing", nil); err == nil {
		t.Fatal("SetIamPolicy missing succeeded")
	}
	if _, err := s.TestIamPermissions(ctx, "p", "us-central1", "missing", []string{"x"}); err == nil {
		t.Fatal("TestIamPermissions missing succeeded")
	}

	// Create validation branches.
	if _, _, err := s.CreateFunction(ctx, "p", "", "f", FunctionInput{Runtime: "nodejs20"}, V1); err == nil {
		t.Fatal("CreateFunction missing location succeeded")
	}
	if _, _, err := s.CreateFunction(ctx, "p", "us-central1", "f", FunctionInput{}, V1); err == nil {
		t.Fatal("CreateFunction missing runtime succeeded")
	}
	if _, _, err := s.CreateFunction(ctx, "p", "us-central1", "", FunctionInput{Runtime: "nodejs20"}, V1); err == nil {
		t.Fatal("CreateFunction missing id succeeded")
	}
	if _, _, err := s.CreateFunction(ctx, "p", "us-central1", "", FunctionInput{
		Name: "bogus", Runtime: "nodejs20",
	}, V1); err == nil {
		t.Fatal("CreateFunction malformed name succeeded")
	}
	if _, _, err := s.CreateFunction(ctx, "p", "us-central1", "explicit", FunctionInput{
		Name: "projects/p/locations/europe-west1/functions/other", Runtime: "nodejs20",
	}, V1); err == nil {
		t.Fatal("CreateFunction location mismatch succeeded")
	}
	fromName, _, err := s.CreateFunction(ctx, "p", "us-central1", "", FunctionInput{
		Name: "projects/p/locations/us-central1/functions/fromname", Runtime: "nodejs20",
	}, V1)
	if err != nil || fromName.ID != "fromname" {
		t.Fatalf("CreateFunction name-derived id = %+v, %v", fromName, err)
	}
	if _, _, err := s.CreateFunction(ctx, "p", "us-central1", "f", FunctionInput{
		Runtime: "nodejs20", AvailableMemoryMB: 300,
	}, V1); err == nil {
		t.Fatal("CreateFunction invalid memory succeeded")
	}
	if _, _, err := s.CreateFunction(ctx, "p", "us-central1", "kms", FunctionInput{
		Runtime: "nodejs20", KmsKeyName: "not-a-key",
	}, V1); err == nil {
		t.Fatal("CreateFunction malformed kms key succeeded")
	}

	// Create a valid function and exercise IAM and download URL helpers.
	f, _, err := s.CreateFunction(ctx, "p", "us-central1", "fn", FunctionInput{Runtime: "nodejs20"}, V1)
	if err != nil {
		t.Fatalf("CreateFunction: %v", err)
	}
	pol, err := s.GetIamPolicy(ctx, "p", "us-central1", "fn")
	if err != nil {
		t.Fatalf("GetIamPolicy: %v", err)
	}
	_ = pol
	if _, err := s.SetIamPolicy(ctx, "p", "us-central1", "fn", map[string]any{
		"bindings": []any{map[string]any{
			"role":    "roles/cloudfunctions.invoker",
			"members": []any{"user:a@example.com"},
		}},
	}); err != nil {
		t.Fatalf("SetIamPolicy: %v", err)
	}
	perms, err := s.TestIamPermissions(ctx, "p", "us-central1", "fn", []string{"cloudfunctions.functions.invoke"})
	if err != nil || len(perms) != 1 {
		t.Fatalf("TestIamPermissions = %v, %v", perms, err)
	}
	if got := s.loadPolicy(ctx, "p", "us-central1", "fn"); got.Version == 0 && len(got.Bindings) == 0 {
		t.Fatal("loadPolicy after SetIamPolicy returned empty policy")
	}
	if got, err := s.GenerateDownloadURL(ctx, "p", "us-central1", "fn"); err != nil || !strings.HasSuffix(got, "/us-central1/fn.zip") {
		t.Fatalf("GenerateDownloadURL = %q, %v", got, err)
	}
	if _, err := s.GenerateDownloadURL(ctx, "p", "us-central1", "missing"); err == nil {
		t.Fatal("GenerateDownloadURL missing succeeded")
	}

	// Get/List/Update/Delete branch coverage.
	if _, err := s.GetFunction(ctx, "p", "", "fn"); err == nil {
		t.Fatal("GetFunction missing location succeeded")
	}
	if _, err := s.GetFunction(ctx, "p", "us-central1", "missing"); err == nil {
		t.Fatal("GetFunction missing fn succeeded")
	}
	all, _, err := s.ListFunctions(ctx, "p", "-", 0, "")
	if err != nil || len(all) != 2 {
		t.Fatalf("ListFunctions all locations = %d, %v", len(all), err)
	}
	if _, _, err := s.ListFunctions(ctx, "p", "us-central1", 0, ""); err != nil {
		t.Fatalf("ListFunctions location: %v", err)
	}
	if _, _, err := s.UpdateFunction(ctx, "p", "", "fn", FunctionInput{}, nil, V1); err == nil {
		t.Fatal("UpdateFunction missing location succeeded")
	}
	if _, _, err := s.UpdateFunction(ctx, "p", "us-central1", "missing", FunctionInput{}, nil, V1); err == nil {
		t.Fatal("UpdateFunction missing fn succeeded")
	}
	if _, _, err := s.UpdateFunction(ctx, "p", "us-central1", "fn", FunctionInput{AvailableMemoryMB: 300}, nil, V1); err == nil {
		t.Fatal("UpdateFunction invalid config succeeded")
	}
	if _, _, err := s.UpdateFunction(ctx, "p", "us-central1", "fn", FunctionInput{}, []string{"noSuchField"}, V1); err == nil {
		t.Fatal("UpdateFunction invalid mask succeeded")
	}
	if _, _, err := s.UpdateFunction(ctx, "p", "us-central1", "fn", FunctionInput{Description: "d"}, []string{"description"}, V1); err != nil {
		t.Fatalf("UpdateFunction description: %v", err)
	}
	if _, err := s.DeleteFunction(ctx, "p", "", "fn"); err == nil {
		t.Fatal("DeleteFunction missing location succeeded")
	}
	if _, err := s.DeleteFunction(ctx, "p", "us-central1", "missing"); err == nil {
		t.Fatal("DeleteFunction missing fn succeeded")
	}
	if _, err := s.DeleteFunction(ctx, "p", "us-central1", "fn"); err != nil {
		t.Fatalf("DeleteFunction fn: %v", err)
	}

	// Invoke an existing function to cover runtime image hook, default timeout parsing,
	// and cloudevent signature selection for event-triggered functions.
	exec := &recordingExecutor{}
	s2 := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		WithExecutor(exec), WithRuntimeImageResolver(func(f functionsstore.Function) string {
			imageCalled = true
			return "img:" + f.ID
		}))
	if _, _, err := s2.CreateFunction(ctx, "p", "us-central1", "inv", FunctionInput{
		Runtime: "nodejs20", Timeout: "not-a-duration",
	}, V1); err != nil {
		t.Fatalf("create inv: %v", err)
	}
	if _, _, _, err := s2.CallFunction(ctx, "p", "us-central1", "inv", CallInput{Data: "x"}); err != nil {
		t.Fatalf("CallFunction inv: %v", err)
	}
	if !imageCalled || exec.req.Image != "img:inv" {
		t.Fatalf("runtime image resolver not used: called=%v image=%q", imageCalled, exec.req.Image)
	}
	if _, _, _, err := s2.CallFunction(ctx, "p", "us-central1", "missing", CallInput{}); err == nil {
		t.Fatal("CallFunction missing succeeded")
	}
	if got := signatureType(functionsstore.Function{EventTrigger: &functionsstore.EventTrigger{}}, ""); got != "cloudevent" {
		t.Fatalf("signatureType event = %q", got)
	}
	_ = f
	_ = blobs
}

type testBucketEnsurer struct{}

func (testBucketEnsurer) EnsureBucket(context.Context, string, string, string) error { return nil }

func TestFunctionsSourceHelperBranches(t *testing.T) {
	ctx := context.Background()
	if got := SourceBucket("!!!", ""); got != sourceBucketPrefix {
		t.Fatalf("SourceBucket empty sanitized = %q", got)
	}
	if got := SourceBucket(strings.Repeat("a", 100), "us"); len(got) > maxGCSCBucketName {
		t.Fatalf("SourceBucket long = %q (%d)", got, len(got))
	}
	if b, o := splitGSURL("http://x/y"); b != "" || o != "" {
		t.Fatalf("splitGSURL non-gs = %q %q", b, o)
	}
	if b, o := splitGSURL("gs:///object"); b != "" || o != "" {
		t.Fatalf("splitGSURL missing bucket = %q %q", b, o)
	}
	if b, o := splitGSURL("gs://bucket/"); b != "" || o != "" {
		t.Fatalf("splitGSURL missing object = %q %q", b, o)
	}
	if _, _, ok := splitCodeKey(".x"); ok {
		t.Fatal("splitCodeKey leading dot accepted")
	}
	if _, _, ok := splitCodeKey("x."); ok {
		t.Fatal("splitCodeKey trailing dot accepted")
	}

	// Source storage not configured branches.
	fs := functionsstore.NewMemoryStore()
	sNoBlobs := NewService(fs, store.NewMemoryResourceStore())
	if _, err := sNoBlobs.GenerateUploadURL(ctx, "p", "us", "https://host"); err == nil {
		t.Fatal("GenerateUploadURL without blobs succeeded")
	}
	if _, _, _, err := sNoBlobs.StoreSource(ctx, "p", "us", "id", []byte("zip")); err == nil {
		t.Fatal("StoreSource without blobs succeeded")
	}
	if got, err := sNoBlobs.LoadCode(ctx, "p", "badkey", "v"); err != nil || got != nil {
		t.Fatalf("LoadCode bad key = %v, %v", got, err)
	}
	if got, err := sNoBlobs.GetFunctionCodeZip(ctx, "p", "us.id", "v"); !errors.Is(err, gcs.ErrNoSuchObject) || got != nil {
		t.Fatalf("GetFunctionCodeZip no blobs = %v, %v", got, err)
	}
	if got, err := sNoBlobs.GetLayerCodeZip(ctx, "p", "us.id", 1); !errors.Is(err, gcs.ErrNoSuchObject) || got != nil {
		t.Fatalf("GetLayerCodeZip = %v, %v", got, err)
	}
	sNoBlobs.resetSources(ctx) // nil blobs no-op

	blobs := blobfs.NewMemoryBlobStore()
	s := newSourceTestService(t, blobs, &fakeFetcher{objects: map[string][]byte{"b/o.zip": []byte("zip-bytes")}}, nil)
	// GenerateUploadURL: empty base fallback, with bucket ensurer error handled below.
	if up, err := s.GenerateUploadURL(ctx, "p", "us", ""); err != nil || !strings.HasPrefix(up.URL, "https://storage.googleapis.com/") {
		t.Fatalf("GenerateUploadURL empty base = %+v, %v", up, err)
	}
	sErr := newSourceTestService(t, blobs, &fakeFetcher{objects: map[string][]byte{}}, nil)
	sErr.sourceBuckets = testErrBucketEnsurer{err: errors.New("bucket ensure failed")}
	if _, err := sErr.GenerateUploadURL(ctx, "p", "us", "https://host"); err == nil {
		t.Fatal("GenerateUploadURL bucket ensurer error ignored")
	}
	// StoreSource blob error.
	sPutErr := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore(), WithBlobs(testFailPutBlobs{}))
	if _, _, _, err := sPutErr.StoreSource(ctx, "p", "us", "id", []byte("zip")); err == nil {
		t.Fatal("StoreSource blob put error ignored")
	}
	// Fetcher non-NotFound error and StoreSource error propagate.
	sFetchErr := newSourceTestService(t, blobs, &fakeFetcher{err: errors.New("fetch boom")}, nil)
	if _, _, err := sFetchErr.CreateFunction(ctx, "p", "us", "f", FunctionInput{
		Runtime: "nodejs20", SourceBucket: "b", SourceObject: "o.zip",
	}, V1); err == nil {
		t.Fatal("CreateFunction fetch error ignored")
	}
	sStoreErr := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		WithBlobs(testFailPutBlobs{}), WithSourceFetcher(&fakeFetcher{objects: map[string][]byte{"b/o.zip": []byte("zip")}}))
	if _, _, err := sStoreErr.CreateFunction(ctx, "p", "us", "f", FunctionInput{
		Runtime: "nodejs20", SourceBucket: "b", SourceObject: "o.zip",
	}, V1); err == nil {
		t.Fatal("CreateFunction source store error ignored")
	}

	// Create a function with a blob, then exercise GetFunctionCodeZip success and
	// missing/blob-less failures.
	created, _, err := s.CreateFunction(ctx, "p", "us", "f", FunctionInput{
		Runtime: "nodejs20", SourceBucket: "b", SourceObject: "o.zip",
	}, V1)
	if err != nil {
		t.Fatalf("create sourced fn: %v", err)
	}
	if got, err := s.GetFunctionCodeZip(ctx, "p", CodeKey("us", "f"), "v"); err != nil || string(got) != "zip-bytes" {
		t.Fatalf("GetFunctionCodeZip success = %q, %v", got, err)
	}
	if _, err := s.GetFunctionCodeZip(ctx, "p", "badkey", "v"); !errors.Is(err, gcs.ErrNoSuchObject) {
		t.Fatalf("GetFunctionCodeZip bad key err = %v", err)
	}
	if _, err := s.GetFunctionCodeZip(ctx, "p", CodeKey("us", "missing"), "v"); !errors.Is(err, gcs.ErrNoSuchObject) {
		t.Fatalf("GetFunctionCodeZip missing fn err = %v", err)
	}
	if got, err := s.GetFunctionCodeZip(ctx, "p", CodeKey("us", "nosrc"), "v"); !errors.Is(err, gcs.ErrNoSuchObject) {
		t.Fatalf("GetFunctionCodeZip missing source = %v, %v", got, err)
	}
	// LoadCode with stored blob and stored function lacking source.
	if got, err := s.LoadCode(ctx, "p", CodeKey("us", "f"), "v"); err != nil || string(got) != "zip-bytes" {
		t.Fatalf("LoadCode success = %q, %v", got, err)
	}
	sNoSrc := NewService(fs, store.NewMemoryResourceStore(), WithBlobs(blobs))
	if _, _, err := sNoSrc.CreateFunction(ctx, "p", "us", "nosrc", FunctionInput{Runtime: "nodejs20"}, V1); err != nil {
		t.Fatal(err)
	}
	if got, err := sNoSrc.LoadCode(ctx, "p", CodeKey("us", "nosrc"), "v"); err != nil || got != nil {
		t.Fatalf("LoadCode no source = %v, %v", got, err)
	}
	if _, err := sNoSrc.GetFunctionCodeZip(ctx, "p", CodeKey("us", "nosrc"), "v"); !errors.Is(err, gcs.ErrNoSuchObject) {
		t.Fatalf("GetFunctionCodeZip no source err = %v", err)
	}
	_ = created
	s.resetSources(ctx)
}

type testErrBucketEnsurer struct{ err error }

func (e testErrBucketEnsurer) EnsureBucket(context.Context, string, string, string) error {
	return e.err
}

type testFailPutBlobs struct{ blobfs.BlobStore }

func (testFailPutBlobs) Put(context.Context, string, string, []byte) error {
	return errors.New("put failed")
}

func TestFunctionsModelAndInputHelperBranches(t *testing.T) {
	// Backoff math edge cases.
	p := deliveryRetryPolicy{min: 2 * time.Second, max: time.Second}
	if got := p.backoff(1); got != 2*time.Second {
		t.Fatalf("backoff max<min = %v", got)
	}
	if got := defaultDeliveryRetryPolicy().backoff(50); got != deliveryBackoffMax {
		t.Fatalf("backoff huge = %v", got)
	}
	if got := backoffFor(100); got != deliveryBackoffMax {
		t.Fatalf("backoffFor overflow = %v", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if sleepCtx(ctx, time.Millisecond) {
		t.Fatal("sleepCtx canceled returned true")
	}

	// deliveryCloudEvent fallback source/resource branches.
	ce := deliveryCloudEvent(functionsstore.Delivery{
		Source: "", Resource: "custom/resource", EventType: "custom.event", CreateTime: time.Now(),
	}, "", time.Time{})
	if ce.Source != "custom/resource" || ce.Type != "custom.event" || ce.ID != "" {
		t.Fatalf("deliveryCloudEvent empty source = %+v", ce)
	}
	ce = deliveryCloudEvent(functionsstore.Delivery{
		Source: "dataproc", EventType: "dp.event", CreateTime: time.Now(),
	}, "", time.Time{})
	if ce.Source != "dataproc" || ce.Type != "dp.event" {
		t.Fatalf("deliveryCloudEvent dataproc = %+v", ce)
	}
	ce = deliveryCloudEvent(functionsstore.Delivery{
		Source: eventing.SourceStorage, EventType: eventing.TypeStorageFinalize,
		Resource: "projects/_/buckets/b", Attributes: map[string]string{"objectId": "o"},
		UpdateTime: time.Now(),
	}, "", time.Time{})
	if ce.Subject != "objects/o" || ce.Time.IsZero() {
		t.Fatalf("deliveryCloudEvent storage = %+v", ce)
	}

	// Input mapping helper branches for rare fields.
	in := newFunction("p", "us", "id", FunctionInput{
		Runtime: "nodejs20", KmsKeyName: "k", ServiceAccountEmail: "sa@example.com",
		HttpsTriggerSecurityLevel: "SECURE_ALWAYS",
	})
	if in.KmsKeyName != "k" || in.ServiceAccountEmail != "sa@example.com" || in.HttpsTriggerSecurityLevel != "SECURE_ALWAYS" {
		t.Fatalf("newFunction fields = %+v", in)
	}
	// V1 top-level kms/serviceAccount parse.
	v1 := FunctionInputFromMap(map[string]any{
		"runtime": "nodejs20", "kmsKeyName": "k1", "serviceAccountEmail": "sa@x",
	}, V1)
	if !v1.HasKmsKeyName || v1.KmsKeyName != "k1" || !v1.HasServiceAccountEmail || v1.ServiceAccountEmail != "sa@x" {
		t.Fatalf("v1 kms/serviceAccount = %+v", v1)
	}
	// decodeSecretEnvVars / eventFilterValue skip malformed entries.
	if got := decodeSecretEnvVars("not-a-list"); got != nil {
		t.Fatalf("decodeSecretEnvVars malformed = %v", got)
	}
	if got := decodeSecretEnvVars([]any{
		"bad", map[string]any{}, map[string]any{"key": "k"}, map[string]any{"key": "k2", "value": "v"},
	}); len(got) == 0 || got[len(got)-1].Key != "k2" {
		t.Fatalf("decodeSecretEnvVars = %+v", got)
	}
	if got := eventFilterValue([]any{"bad", map[string]any{"attribute": "x"}}, "x"); got != "" {
		t.Fatalf("eventFilterValue malformed = %q", got)
	}
	if got := decodeEventFilters(map[string]any{"eventFilters": []any{"bad"}}); len(got) != 0 {
		t.Fatalf("decodeEventFilters bad = %+v", got)
	}
	// ApplyFunctionUpdate rare field branches.
	f := functionsstore.Function{Runtime: "nodejs20"}
	if err := ApplyFunctionUpdate(&f, FunctionInput{
		SourceUploadURL: "up", SourceArchiveURL: "ar", Labels: map[string]string{"k": "v"},
		AvailableMemoryMB: 512, MaxInstanceRequestConcurrency: 5, HasMaxInstanceRequestConcurrency: true,
		EventTrigger: &functionsstore.EventTrigger{
			EventType: "t", PubsubTopic: "p", EventFilters: []functionsstore.EventFilter{{Attribute: "a", Value: "v"}},
		},
		HttpsTriggerSecurityLevel:    "",
		HasHttpsTriggerSecurityLevel: true,
		DockerRegistry:               "r",
		HasDockerRegistry:            true,
		DockerRepository:             "repo",
		HasDockerRepository:          true,
		BuildWorkerPool:              "pool",
		HasBuildWorkerPool:           true,
		ServiceAccountEmail:          "sa",
		HasServiceAccountEmail:       true,
		SourceBucket:                 "b",
		SourceObject:                 "o",
		SourceStorageUploadURL:       "us",
		HasSourceStorageUploadURL:    true,
	}, nil); err != nil {
		t.Fatalf("ApplyFunctionUpdate rare fields: %v", err)
	}
	if f.SourceUploadURL != "up" || f.SourceArchiveURL != "gs://b/o" || f.Labels["k"] != "v" ||
		f.AvailableMemoryMB != 512 || f.MaxInstanceRequestConcurrency != 5 || f.EventTrigger == nil ||
		f.EventTrigger.EventFilters[0].Attribute != "a" || f.HttpsTriggerSecurityLevel != "SECURE_ALWAYS" ||
		f.DockerRegistry != "r" || f.DockerRepository != "repo" || f.BuildWorkerPool != "pool" ||
		f.ServiceAccountEmail != "sa" || f.SourceStorageUploadURL != "us" {
		t.Fatalf("ApplyFunctionUpdate rare result = %+v", f)
	}
	// Masked nested eventTrigger creation and partial updates.
	f2 := functionsstore.Function{Runtime: "nodejs20", EventTrigger: &functionsstore.EventTrigger{
		EventType: "old", Resource: "r", PubsubTopic: "old-t",
	}}
	if err := ApplyFunctionUpdate(&f2, FunctionInput{EventTrigger: &functionsstore.EventTrigger{
		EventType: "new", Resource: "r2", PubsubTopic: "new-t",
	}}, []string{"event_trigger.event_type"}); err != nil {
		t.Fatal(err)
	}
	if f2.EventTrigger.EventType != "new" || f2.EventTrigger.PubsubTopic != "old-t" {
		t.Fatalf("nested event type update = %+v", f2.EventTrigger)
	}
	if err := ApplyFunctionUpdate(&f2, FunctionInput{EventTrigger: &functionsstore.EventTrigger{
		PubsubTopic: "new-t", Resource: "r3",
	}}, []string{"eventTrigger.pubsubTopic"}); err != nil {
		t.Fatal(err)
	}
	if f2.EventTrigger.PubsubTopic != "new-t" || f2.EventTrigger.Resource != "r3" {
		t.Fatalf("nested pubsubTopic update = %+v", f2.EventTrigger)
	}
	f3 := functionsstore.Function{Runtime: "nodejs20"}
	if err := ApplyFunctionUpdate(&f3, FunctionInput{EventTrigger: &functionsstore.EventTrigger{
		EventFilters: []functionsstore.EventFilter{{Attribute: "a", Value: "v"}},
	}}, []string{"eventTrigger.eventFilters"}); err != nil {
		t.Fatal(err)
	}
	if f3.EventTrigger == nil || len(f3.EventTrigger.EventFilters) != 1 {
		t.Fatalf("nested eventFilters create = %+v", f3.EventTrigger)
	}
	// Masked sourceBucket/sourceObject splitGSURL branch.
	f4 := functionsstore.Function{Runtime: "nodejs20", SourceArchiveURL: "gs://old/obj"}
	if err := ApplyFunctionUpdate(&f4, FunctionInput{SourceBucket: "newb", SourceObject: "newobj"},
		[]string{"build_config.source.storage_source.bucket", "build_config.source.storage_source.object"}); err != nil {
		t.Fatal(err)
	}
	if f4.SourceArchiveURL != "gs://newb/newobj" {
		t.Fatalf("masked bucket/object = %q", f4.SourceArchiveURL)
	}
	if !maskAppliesSource([]string{"build_config.source.storage_source.bucket"}) {
		t.Fatal("maskAppliesSource source bucket = false")
	}
	if got, ok := canonicalMaskField("event_trigger.eventType"); !ok || got != "eventType" {
		t.Fatalf("canonicalMaskField = %q %v", got, ok)
	}
	// repeated block & event trigger retry empty-mask path.
	f5 := functionsstore.Function{Runtime: "nodejs20"}
	if err := ApplyFunctionUpdate(&f5, FunctionInput{EventTrigger: &functionsstore.EventTrigger{Retry: true}}, nil); err != nil {
		t.Fatal(err)
	}
	if f5.EventTrigger == nil || !f5.EventTrigger.Retry {
		t.Fatalf("empty-mask retry trigger = %+v", f5.EventTrigger)
	}
	// parseMemoryMB / timeoutSeconds edge branches.
	if got := parseMemoryMB("1Gi"); got != 1024 {
		t.Fatalf("parseMemoryMB 1Gi = %d", got)
	}
	if got := parseMemoryMB("512Mi"); got != 512 {
		t.Fatalf("parseMemoryMB 512Mi = %d", got)
	}
	if got := timeoutSeconds("bad"); got != 0 {
		t.Fatalf("timeoutSeconds bad = %d", got)
	}
}

func TestFunctionsTriggerAndOperationHelpers(t *testing.T) {
	ctx := context.Background()
	if _, ok := TriggerHostLabel("example.com"); ok {
		t.Fatal("TriggerHostLabel non-trigger = true")
	}
	if host, ok := TriggerHostLabel("us-central1-p.cloudfunctions.net:443"); !ok || host != "us-central1-p" {
		t.Fatalf("TriggerHostLabel = %q %v", host, ok)
	}
	if p, l, ok := ParseTriggerHost("us-central1-proj.cloudfunctions.net"); !ok || p != "proj" || l != "us-central1" {
		t.Fatalf("ParseTriggerHost = %q %q %v", p, l, ok)
	}
	if _, _, ok := ParseTriggerHost("unknown-region-proj.cloudfunctions.net"); ok {
		t.Fatal("ParseTriggerHost unknown region accepted")
	}
	s := NewService(functionsstore.NewMemoryStore(), store.NewMemoryResourceStore())
	if _, _, err := s.ResolveHTTPTriggerFunction(ctx, "", "id"); err == nil {
		t.Fatal("ResolveHTTPTriggerFunction empty label succeeded")
	}
	if _, _, err := s.ResolveHTTPTriggerFunction(ctx, "us-proj", "missing"); err == nil {
		t.Fatal("ResolveHTTPTriggerFunction missing succeeded")
	}
	// Event-only function matched by ambiguous label and error propagation.
	if _, _, err := s.CreateFunction(ctx, "p", "us", "fn", FunctionInput{
		Runtime: "nodejs20", EventTrigger: &functionsstore.EventTrigger{EventType: eventing.TypePubSubPublish, Resource: "projects/p/topics/t"},
	}, V1); err != nil {
		t.Fatal(err)
	}
	if proj, f, err := s.ResolveHTTPTriggerFunction(ctx, "us-p", "fn"); err != nil || proj != "p" || f.ID != "fn" {
		t.Fatalf("ResolveHTTPTriggerFunction event-only = %q %+v %v", proj, f, err)
	}
	if _, _, err := s.ResolveHTTPTriggerFunction(ctx, "a-b-c", "fn"); err == nil {
		t.Fatal("ResolveHTTPTriggerFunction no split succeeded")
	}
	if got := stripHostPort(""); got != "" {
		t.Fatalf("stripHostPort empty = %q", got)
	}
	if get := triggerEqual(nil, nil); !get {
		t.Fatal("triggerEqual nil nil = false")
	}
	if get := triggerEqual(nil, &functionsstore.EventTrigger{}); get {
		t.Fatal("triggerEqual nil/non-nil = true")
	}
	if get := triggerEqual(&functionsstore.EventTrigger{EventType: "a", Resource: "r"}, &functionsstore.EventTrigger{EventType: "b", Resource: "r"}); get {
		t.Fatal("triggerEqual different types = true")
	}
	if get := triggerEqual(&functionsstore.EventTrigger{EventType: "a", Resource: "r"}, &functionsstore.EventTrigger{EventType: "a", Resource: "r2"}); get {
		t.Fatal("triggerEqual different resources = true")
	}
	if get := triggerEqual(&functionsstore.EventTrigger{EventType: "a", Resource: "r", Retry: true}, &functionsstore.EventTrigger{EventType: "a", Resource: "r"}); get {
		t.Fatal("triggerEqual different retries = true")
	}
	if isEventarcBackedTrigger(nil) || isEventarcBackedTrigger(&functionsstore.EventTrigger{}) {
		t.Fatal("isEventarcBackedTrigger nil/empty = true")
	}
	if isEventarcBackedTrigger(&functionsstore.EventTrigger{EventType: "other", Resource: "r"}) {
		t.Fatal("isEventarcBackedTrigger unknown type = true")
	}

	// Operations: missing location, all-locations wildcard, bad filter, paging error,
	// malformed delete name, cancel/delete missing.
	if _, _, err := s.ListOperations(ctx, "p", "", V1, "", 0, ""); err == nil {
		t.Fatal("ListOperations missing location succeeded")
	}
	if _, op, err := s.CreateFunction(ctx, "p", "us", "op-fn", FunctionInput{Runtime: "nodejs20"}, V1); err != nil {
		t.Fatal(err)
	} else if _, _, err := s.ListOperations(ctx, "p", "-", V1, "", 0, ""); err != nil {
		_ = op
		t.Fatalf("ListOperations all locations: %v", err)
	}
	if _, _, err := s.ListOperations(ctx, "p", "us", V1, "not a filter ==", 0, ""); err == nil {
		t.Fatal("ListOperations invalid filter succeeded")
	}
	if _, _, err := s.ListOperations(ctx, "p", "us", V1, "done=true", 0, ""); err != nil {
		t.Fatalf("ListOperations done filter: %v", err)
	}
	if err := s.CancelOperation(ctx, "p", "operations/missing"); err == nil {
		t.Fatal("CancelOperation missing succeeded")
	}
	if err := s.DeleteOperation(ctx, "p", "bogus"); err == nil {
		t.Fatal("DeleteOperation malformed name succeeded")
	}
	if err := s.DeleteOperation(ctx, "p", "operations/missing"); err == nil {
		t.Fatal("DeleteOperation v1 missing succeeded")
	}
	if err := s.DeleteOperation(ctx, "p", "projects/p/locations/us/operations/missing"); err == nil {
		t.Fatal("DeleteOperation v2 missing succeeded")
	}

	// Dispatch nil-receiver wrappers.
	var nilSvc *Service
	nilSvc.DispatchEvent(ctx, eventing.Event{})
	if err := nilSvc.DispatchEventContext(ctx, eventing.Event{}); err != nil {
		t.Fatalf("nil DispatchEventContext = %v", err)
	}
}

func TestFunctionsDeliveryExtraBranches(t *testing.T) {
	ctx := context.Background()
	fs := functionsstore.NewMemoryStore()
	s := NewService(fs, store.NewMemoryResourceStore(), WithExecutor(&failingExecutor{}))
	fsvc := s.deliveries

	// Engine helpers without starting workers.
	fsvc.reset()
	if fsvc.context() == nil {
		t.Fatal("deliveryEngine.context() = nil")
	}
	fsvc.startWallWorkers(nil)
	fsvc.vtMu.Lock()
	fsvc.modeCh = nil
	fsvc.vtMu.Unlock()
	_ = fsvc.modeChan()
	fsvc.vtMu.Lock()
	fsvc.signalModeChangeLocked()
	fsvc.vtMu.Unlock()
	fsvc.ensureWallWorkers()

	// Start already-started branch and worker ctx cancellation.
	cctx, cancel := context.WithCancel(context.Background())
	s.Start(cctx)
	s.Start(cctx) // already started branch
	cancel()
	// Worker defer decrements workers.
	deadline := time.Now().Add(time.Second)
	for {
		s.deliveries.mu.Lock()
		workers := s.deliveries.workers
		s.deliveries.mu.Unlock()
		if workers == 0 || time.Now().After(deadline) {
			break
		}
		time.Sleep(time.Millisecond)
	}

	// Delivery error branches and retry-policy/dead-letter resolution.
	fs2 := functionsstore.NewMemoryStore()
	subs := &testErrSubs{}
	s2 := NewService(fs2, store.NewMemoryResourceStore(),
		WithExecutor(&failingExecutor{}), WithSubscriptions(subs))
	createRetryEventFunction(t, s2, "fn", true)
	setDeliverySubscription(t, fs2, "fn", "sub")
	// deadLetter/retryPolicy error branches and terminal retry.
	s2.deliveries.deadLetter(ctx, deliveryJob{retry: true, subscription: "sub", rec: functionsstore.Delivery{Project: "proj"}})
	s2.deliveries.retryPolicy(ctx, deliveryJob{retry: true, subscription: "sub", rec: functionsstore.Delivery{Project: "proj"}})
	// retry policy max/min clamping and maxDoublings.
	subs.retryMin, subs.retryMax, subs.retryMaxDoublings, subs.retryOK = 2*time.Second, time.Second, 2, true
	pol := s2.deliveries.retryPolicy(ctx, deliveryJob{subscription: "sub", rec: functionsstore.Delivery{Project: "proj"}})
	if pol.min != 2*time.Second || pol.max != 2*time.Second || pol.maxDoublings != 2 {
		t.Fatalf("retryPolicy clamp = %+v", pol)
	}
	subs.retryOK = false
	_ = s2.deliveries.retryPolicy(ctx, deliveryJob{subscription: "sub", rec: functionsstore.Delivery{Project: "proj"}})
	// deadLetter attempts <= 0 defaults, and ok false.
	subs.ok = true
	subs.dlqTopic = "dlq"
	subs.maxAttempts = 0
	if topic, attempts := s2.deliveries.deadLetter(ctx, deliveryJob{retry: true, subscription: "sub", rec: functionsstore.Delivery{Project: "proj"}}); topic != "dlq" || attempts != maxDeliveryAttempts {
		t.Fatalf("deadLetter default attempts = %q %d", topic, attempts)
	}
	subs.ok = false
	if topic, attempts := s2.deliveries.deadLetter(ctx, deliveryJob{retry: true, subscription: "sub", rec: functionsstore.Delivery{Project: "proj"}}); topic != "" || attempts != maxDeliveryAttempts {
		t.Fatalf("deadLetter no policy = %q %d", topic, attempts)
	}
	// forwardToDeadLetter self-topic skip and publish failure.
	if s2.deliveries.forwardToDeadLetter(ctx, functionsstore.Delivery{Resource: "projects/p/topics/t", Project: "proj"}, "sub", "t", time.Time{}) {
		t.Fatal("forwardToDeadLetter self-topic returned true")
	}
	subs.publishErr = errors.New("publish failed")
	if s2.deliveries.forwardToDeadLetter(ctx, functionsstore.Delivery{Resource: "projects/p/topics/t2", Project: "proj", CreateTime: time.Now()}, "sub", "dlq", time.Time{}) {
		t.Fatal("forwardToDeadLetter publish error returned true")
	}
	subs.publishErr = nil
	if !s2.deliveries.forwardToDeadLetter(ctx, functionsstore.Delivery{Resource: "projects/p/topics/t2", Project: "proj", CreateTime: time.Now()}, "sub", "dlq", time.Time{}) {
		t.Fatal("forwardToDeadLetter success returned false")
	}
	s2.deliveries.persist(ctx, functionsstore.Delivery{Project: "missing", Location: "us", ID: "nope"}) // persist error log branch

	// resolveTargets duplicate merge + function list error + event target merge.
	createEventFunction(t, s2, "dup", map[string]any{
		"eventType": eventing.TypePubSubPublish, "resource": "projects/proj/topics/t",
	})
	s2.SetEventTargets(fakeTargets{targets: []eventing.Target{
		{Project: "", Location: "us", FunctionID: "skip"},
		{Project: "proj", Location: "us-central1", FunctionID: "dup", Subscription: "sub2", Retry: true},
		{Project: "proj", Location: "us-central1", FunctionID: "dup", Subscription: "sub3"},
	}})
	targets := s2.resolveTargets(ctx, pubsubEventForTest())
	foundDup := false
	for _, target := range targets {
		if target.id == "dup" {
			foundDup = true
			if target.subscription != "sub2" || !target.retry {
				t.Fatalf("resolveTargets merge dup = %+v", target)
			}
		}
	}
	if !foundDup {
		t.Fatalf("resolveTargets missing dup = %+v", targets)
	}
	// Store failure on ListFunctionsAllLocations -> log branch.
	sf := &testFunctionsStore{MemoryStore: fs2, listFunctionsAllErr: errors.New("list failed")}
	s3 := NewService(sf, store.NewMemoryResourceStore())
	s3.SetEventTargets(fakeTargets{targets: []eventing.Target{{Project: "p", Location: "l", FunctionID: "f"}}})
	if got := s3.resolveTargets(ctx, eventing.Event{Project: "p"}); len(got) != 1 || got[0].id != "f" {
		t.Fatalf("resolveTargets with list error = %+v", got)
	}

	// dispatchWithPolicy ensureGuard/createDelivery error branches and queue overflow.
	sfErr := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	se := NewService(sfErr, store.NewMemoryResourceStore(), WithExecutor(&recordingExecutor{}))
	// A fenced boundary without a tracked context rejects dispatch at ensureGuard.
	trFence, boundary := functionsBoundTracker(t, "S-test", time.Now())
	_ = trFence
	se.SetEffectBoundary(boundary)
	if err := se.DispatchEventContext(ctx, eventing.Event{Project: "p"}); err == nil {
		t.Fatal("dispatch under fence succeeded")
	}
	se.SetEventTargets(fakeTargets{targets: []eventing.Target{{Project: "proj", Location: "us-central1", FunctionID: "fn"}}})
	createRetryEventFunction(t, se, "fn", false)
	se.deliveries.started.Store(false)
	// Unfenced: createDelivery errors from the failing store.
	se.SetEffectBoundary(nil)
	sfErr.createDeliveryErr = errors.New("create failed")
	if err := se.DispatchEventContext(ctx, pubsubEventForTest()); err == nil {
		t.Fatal("dispatch with createDelivery error succeeded")
	}
	sfErr.createDeliveryErr = nil
	// Queue overflow path: unbuffered jobs channel and started=true.
	se.deliveries.jobs = make(chan deliveryJob)
	se.deliveries.started.Store(true)
	se.deliveries.ctx = ctx
	if err := se.DispatchEventContext(ctx, pubsubEventForTest()); err != nil {
		t.Fatalf("dispatch queue overflow: %v", err)
	}
	time.Sleep(20 * time.Millisecond)
	se.deliveries.jobs = make(chan deliveryJob, deliveryQueueSize)
	se.deliveries.started.Store(false)

	// FunctionExists branches.
	if ok, err := s2.FunctionExists(ctx, "p", "", "fn"); err != nil || ok {
		t.Fatalf("FunctionExists missing loc = %v %v", ok, err)
	}
	if ok, err := s2.FunctionExists(ctx, "proj", "us-central1", "missing"); err != nil || ok {
		t.Fatalf("FunctionExists missing fn = %v %v", ok, err)
	}
	if ok, err := s2.FunctionExists(ctx, "proj", "us-central1", "dup"); err != nil || !ok {
		t.Fatalf("FunctionExists existing = %v %v", ok, err)
	}
	sf.getFunctionErr = errors.New("boom")
	if _, err := s3.FunctionExists(ctx, "p", "l", "f"); err == nil {
		t.Fatal("FunctionExists store error ignored")
	}
	sf.getFunctionErr = nil

	// Service virtual wrappers nil receiver branches.
	var nilSvc *Service
	nilSvc.SetVirtualTimer(nil)
	if err := nilSvc.SetVirtualTimerContext(ctx, nil); err != nil {
		t.Fatal(err)
	}
	nilSvc.SetEffectBoundary(nil)
	if err := nilSvc.ReconcileVirtualTimers(ctx); err != nil {
		t.Fatal(err)
	}
	if res, err := nilSvc.HandleVirtualWake(ctx, virtualWakeForTest()); err != nil || res.Result != virtualtime.AckIncomplete {
		t.Fatalf("nil HandleVirtualWake = %+v %v", res, err)
	}
	if err := nilSvc.ResetVirtualState(ctx); err != nil {
		t.Fatal(err)
	}

	// Service.Reset logs and aborts when the virtual reset is fenced/untracked.
	fsBad := &testFunctionsStore{MemoryStore: functionsstore.NewMemoryStore()}
	sBad := NewService(fsBad, store.NewMemoryResourceStore())
	_, b2 := functionsBoundTracker(t, "S-reset-fail", time.Now())
	sBad.SetEffectBoundary(b2)
	sBad.Reset(ctx)
}

type testErrSubs struct {
	fakeSubs
	publishErr error
	deadErr    error
	retryErr   error
}

func (f *testErrSubs) SubscriptionDeadLetter(context.Context, string, string) (string, int, bool, error) {
	if f.deadErr != nil {
		return "", 0, false, f.deadErr
	}
	return f.fakeSubs.SubscriptionDeadLetter(context.Background(), "", "")
}
func (f *testErrSubs) SubscriptionRetryPolicy(context.Context, string, string) (time.Duration, time.Duration, int, bool, error) {
	if f.retryErr != nil {
		return 0, 0, 0, false, f.retryErr
	}
	return f.retryMin, f.retryMax, f.retryMaxDoublings, f.retryOK, nil
}
func (f *testErrSubs) PublishDeadLetter(ctx context.Context, p, t string, data []byte, attrs map[string]string) error {
	if f.publishErr != nil {
		return f.publishErr
	}
	return f.fakeSubs.PublishDeadLetter(ctx, p, t, data, attrs)
}

type testFunctionsStore struct {
	*functionsstore.MemoryStore
	listFunctionsAllErr    error
	createDeliveryErr      error
	getFunctionErr         error
	getDeliveryErr         error
	listDeliveriesErr      error
	updateDeliveryErr      error
	updateDeliveryFn       func(context.Context, string, string, functionsstore.Delivery) error
	createDeliveryFn       func(context.Context, string, string, functionsstore.Delivery) error
	listDeliveriesFn       func(context.Context, string, string) ([]functionsstore.Delivery, error)
	snapshotFn             func(io.Writer) error
	listOperationsAllErr   error
	listOperationsErr      error
	deleteOperationByIDErr error
	createOperationErr     error
}

func (s *testFunctionsStore) ListFunctionsAllLocations(ctx context.Context, projectID string) ([]functionsstore.Function, error) {
	if s.listFunctionsAllErr != nil {
		return nil, s.listFunctionsAllErr
	}
	return s.MemoryStore.ListFunctionsAllLocations(ctx, projectID)
}
func (s *testFunctionsStore) CreateDelivery(ctx context.Context, projectID, location string, d functionsstore.Delivery) error {
	if s.createDeliveryFn != nil {
		if err := s.createDeliveryFn(ctx, projectID, location, d); err != nil {
			return err
		}
	}
	if s.createDeliveryErr != nil {
		return s.createDeliveryErr
	}
	return s.MemoryStore.CreateDelivery(ctx, projectID, location, d)
}
func (s *testFunctionsStore) GetFunction(ctx context.Context, projectID, location, id string) (functionsstore.Function, error) {
	if s.getFunctionErr != nil {
		return functionsstore.Function{}, s.getFunctionErr
	}
	return s.MemoryStore.GetFunction(ctx, projectID, location, id)
}
func (s *testFunctionsStore) GetDelivery(ctx context.Context, projectID, location, id string) (functionsstore.Delivery, error) {
	if s.getDeliveryErr != nil {
		return functionsstore.Delivery{}, s.getDeliveryErr
	}
	return s.MemoryStore.GetDelivery(ctx, projectID, location, id)
}
func (s *testFunctionsStore) ListDeliveries(ctx context.Context, projectID, location string) ([]functionsstore.Delivery, error) {
	if s.listDeliveriesFn != nil {
		return s.listDeliveriesFn(ctx, projectID, location)
	}
	if s.listDeliveriesErr != nil {
		return nil, s.listDeliveriesErr
	}
	return s.MemoryStore.ListDeliveries(ctx, projectID, location)
}
func (s *testFunctionsStore) UpdateDelivery(ctx context.Context, projectID, location string, d functionsstore.Delivery) error {
	if s.updateDeliveryFn != nil {
		if err := s.updateDeliveryFn(ctx, projectID, location, d); err != nil {
			return err
		}
	}
	if s.updateDeliveryErr != nil {
		return s.updateDeliveryErr
	}
	return s.MemoryStore.UpdateDelivery(ctx, projectID, location, d)
}
func (s *testFunctionsStore) Snapshot(ctx context.Context, w io.Writer) error {
	if s.snapshotFn != nil {
		return s.snapshotFn(w)
	}
	return s.MemoryStore.Snapshot(ctx, w)
}
func (s *testFunctionsStore) ListOperationsAllLocations(ctx context.Context, projectID string) ([]functionsstore.Operation, error) {
	if s.listOperationsAllErr != nil {
		return nil, s.listOperationsAllErr
	}
	return s.MemoryStore.ListOperationsAllLocations(ctx, projectID)
}
func (s *testFunctionsStore) ListOperations(ctx context.Context, projectID, location string) ([]functionsstore.Operation, error) {
	if s.listOperationsErr != nil {
		return nil, s.listOperationsErr
	}
	return s.MemoryStore.ListOperations(ctx, projectID, location)
}
func (s *testFunctionsStore) DeleteOperationByID(ctx context.Context, id string) error {
	if s.deleteOperationByIDErr != nil {
		return s.deleteOperationByIDErr
	}
	return s.MemoryStore.DeleteOperationByID(ctx, id)
}
func (s *testFunctionsStore) CreateOperation(ctx context.Context, projectID, location string, op functionsstore.Operation) error {
	if s.createOperationErr != nil {
		return s.createOperationErr
	}
	return s.MemoryStore.CreateOperation(ctx, projectID, location, op)
}

func pubsubEventForTest() eventing.Event {
	return eventing.Event{
		Project: "proj", EventType: eventing.TypePubSubPublish,
		Resource: "projects/proj/topics/t", Source: eventing.SourcePubSub,
		EventID: "ev-1", Data: []byte("payload"),
	}
}

func virtualWakeForTest() virtualtime.WakeEvent { return virtualtime.WakeEvent{} }

type testMinimalVT struct{}

func (testMinimalVT) RegisterTimer(context.Context, virtualtime.TimerRegisterRequest) (*virtualtime.TimerRegisterResponse, error) {
	return &virtualtime.TimerRegisterResponse{}, nil
}
func (testMinimalVT) CancelTimer(context.Context, string) (*virtualtime.TimerCancelResponse, error) {
	return &virtualtime.TimerCancelResponse{}, nil
}
func (testMinimalVT) Boundary() *virtualtime.EffectBoundary { return nil }
func (testMinimalVT) EffectiveLimits() virtualtime.Limits   { return virtualtime.Limits{} }

var _ = container.Request{}
var _ = sync.Mutex{}
