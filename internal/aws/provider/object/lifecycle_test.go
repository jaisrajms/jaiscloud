package object

import (
	"context"
	"testing"

	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
)

// newLifecycleProvider returns a provider over an in-memory store with bucket
// "b" created.
func newLifecycleProvider(t *testing.T) (*ObjectProvider, *s3impl.MemoryS3ObjectMetaStore) {
	t.Helper()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	p := New(meta, blobfs.NewMemoryBlobStore())
	if err := meta.CreateBucket(context.Background(), "b", nil); err != nil {
		t.Fatalf("create bucket: %v", err)
	}
	return p, meta
}

func putLifecycleBody(t *testing.T, p *ObjectProvider, body string, params map[string]any) *model.ProviderResponse {
	t.Helper()
	pnr := map[string]any{"_bucket": "b", "_body": []byte(body)}
	for k, v := range params {
		pnr[k] = v
	}
	resp, err := p.PutBucketLifecycleConfiguration(context.Background(), &model.NormalizedRequest{Params: pnr})
	if err != nil {
		t.Fatalf("put lifecycle: %v", err)
	}
	return resp
}

func getLifecycleDoc(t *testing.T, p *ObjectProvider) string {
	t.Helper()
	resp, err := p.GetBucketLifecycleConfiguration(context.Background(), makeNR("b", ""))
	if err != nil {
		t.Fatalf("get lifecycle: %v", err)
	}
	doc, _ := resp.Data["_raw_xml"].(string)
	return doc
}

// TestLifecycle_RoundTripsEveryRuleType pins the full rule schema: every rule
// element the client sends must come back unchanged. The emulator stores the
// accepted document, so the assertion is on the document itself.
func TestLifecycle_RoundTripsEveryRuleType(t *testing.T) {
	cases := map[string]string{
		"empty-filter-expired-delete-marker": `<Rule><ID>all</ID><Status>Enabled</Status>` +
			`<Filter></Filter>` +
			`<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration></Rule>`,
		"prefix-filter-expiration-days": `<Rule><ID>logs</ID><Status>Enabled</Status>` +
			`<Filter><Prefix>logs/</Prefix></Filter>` +
			`<Expiration><Days>30</Days></Expiration></Rule>`,
		"tag-filter-expiration-date": `<Rule><ID>tagged</ID><Status>Enabled</Status>` +
			`<Filter><Tag><Key>tier</Key><Value>cold</Value></Tag></Filter>` +
			`<Expiration><Date>2030-01-01T00:00:00.000Z</Date></Expiration></Rule>`,
		"and-filter-transition": `<Rule><ID>and</ID><Status>Enabled</Status>` +
			`<Filter><And><Prefix>archive/</Prefix>` +
			`<Tag><Key>tier</Key><Value>cold</Value></Tag>` +
			`<ObjectSizeGreaterThan>1048576</ObjectSizeGreaterThan></And></Filter>` +
			`<Transition><Days>30</Days><StorageClass>STANDARD_IA</StorageClass></Transition></Rule>`,
		"size-filters-noncurrent": `<Rule><ID>noncurrent</ID><Status>Enabled</Status>` +
			`<Filter><ObjectSizeGreaterThan>1024</ObjectSizeGreaterThan>` +
			`<ObjectSizeLessThan>1048576</ObjectSizeLessThan></Filter>` +
			`<NoncurrentVersionExpiration><NoncurrentDays>7</NoncurrentDays>` +
			`<NewerNoncurrentVersions>3</NewerNoncurrentVersions></NoncurrentVersionExpiration>` +
			`<NoncurrentVersionTransition><NoncurrentDays>14</NoncurrentDays>` +
			`<NewerNoncurrentVersions>2</NewerNoncurrentVersions>` +
			`<StorageClass>GLACIER</StorageClass></NoncurrentVersionTransition></Rule>`,
		"abort-incomplete-multipart-upload": `<Rule><ID>abort</ID><Status>Enabled</Status>` +
			`<Filter><Prefix>uploads/</Prefix></Filter>` +
			`<AbortIncompleteMultipartUpload><DaysAfterInitiation>7</DaysAfterInitiation>` +
			`</AbortIncompleteMultipartUpload></Rule>`,
		"legacy-rule-prefix": `<Rule><ID>legacy</ID><Status>Disabled</Status>` +
			`<Prefix>legacy/</Prefix>` +
			`<Expiration><Days>90</Days></Expiration></Rule>`,
	}
	for name, rule := range cases {
		t.Run(name, func(t *testing.T) {
			p, _ := newLifecycleProvider(t)
			body := `<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` + rule + `</LifecycleConfiguration>`
			if resp := putLifecycleBody(t, p, body, nil); resp.HTTPStatus != 200 {
				t.Fatalf("put status = %d, want 200", resp.HTTPStatus)
			}
			if got := getLifecycleDoc(t, p); got != body {
				t.Fatalf("lifecycle document changed on read:\n got %q\nwant %q", got, body)
			}
		})
	}
}

// TestLifecycle_MixedConfigurationRoundTrips stores several rule types in one
// document, which is how real configurations (and Terraform) send them.
func TestLifecycle_MixedConfigurationRoundTrips(t *testing.T) {
	p, _ := newLifecycleProvider(t)
	body := `<?xml version="1.0" encoding="UTF-8"?>` +
		`<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">` +
		`<Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>tmp/</Prefix></Filter>` +
		`<Expiration><Days>1</Days></Expiration></Rule>` +
		`<Rule><ID>abort</ID><Status>Enabled</Status><Filter></Filter>` +
		`<AbortIncompleteMultipartUpload><DaysAfterInitiation>3</DaysAfterInitiation>` +
		`</AbortIncompleteMultipartUpload></Rule>` +
		`<Rule><ID>markers</ID><Status>Enabled</Status><Filter></Filter>` +
		`<Expiration><ExpiredObjectDeleteMarker>true</ExpiredObjectDeleteMarker></Expiration></Rule>` +
		`<Rule><ID>cold</ID><Status>Enabled</Status><Filter><Tag><Key>tier</Key><Value>cold</Value></Tag></Filter>` +
		`<Transition><Days>30</Days><StorageClass>STANDARD_IA</StorageClass></Transition>` +
		`<NoncurrentVersionExpiration><NoncurrentDays>30</NoncurrentDays></NoncurrentVersionExpiration></Rule>` +
		`</LifecycleConfiguration>`
	putLifecycleBody(t, p, body, nil)
	if got := getLifecycleDoc(t, p); got != body {
		t.Fatalf("mixed lifecycle document changed on read:\n got %q\nwant %q", got, body)
	}
}

// TestLifecycle_Projection keeps the x-amz-expiration projection working: it
// must carry the effective prefix (Filter.Prefix or the deprecated rule Prefix)
// and the expiration fields.
func TestLifecycle_Projection(t *testing.T) {
	ctx := context.Background()
	p, meta := newLifecycleProvider(t)
	body := `<LifecycleConfiguration>` +
		`<Rule><ID>filtered</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter>` +
		`<Expiration><Days>5</Days></Expiration></Rule>` +
		`<Rule><ID>legacy</ID><Status>Enabled</Status><Prefix>old/</Prefix>` +
		`<Expiration><Date>2030-01-01T00:00:00.000Z</Date></Expiration></Rule>` +
		`</LifecycleConfiguration>`
	putLifecycleBody(t, p, body, nil)

	bucketMeta, err := meta.GetBucket(ctx, "b")
	if err != nil {
		t.Fatalf("get bucket: %v", err)
	}
	rules, _ := bucketMeta[lifecycleRulesKey].([]any)
	if len(rules) != 2 {
		t.Fatalf("want 2 projected rules, got %d", len(rules))
	}
	first, _ := rules[0].(map[string]any)
	if first["Prefix"] != "logs/" || first["ExpirationDays"] != 5 {
		t.Fatalf("filtered projection = %v, want prefix logs/ and 5 days", first)
	}
	second, _ := rules[1].(map[string]any)
	if second["Prefix"] != "old/" || second["ExpirationDate"] != "2030-01-01T00:00:00.000Z" {
		t.Fatalf("legacy projection = %v, want the deprecated rule prefix and date", second)
	}
}

// TestLifecycle_TransitionMinSize covers the header Terraform's provider
// compares on create/refresh: it must round-trip, and default to AWS's value
// when the client does not send one.
func TestLifecycle_TransitionMinSize(t *testing.T) {
	body := `<LifecycleConfiguration><Rule><ID>r</ID><Status>Enabled</Status>` +
		`<Filter><Prefix>a/</Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule>` +
		`</LifecycleConfiguration>`

	p, _ := newLifecycleProvider(t)
	putResp := putLifecycleBody(t, p, body, nil)
	if got := putResp.Data["_transition_default_minimum_object_size"]; got != defaultTransitionMinSize {
		t.Fatalf("put min size = %v, want %q", got, defaultTransitionMinSize)
	}
	getResp, err := p.GetBucketLifecycleConfiguration(context.Background(), makeNR("b", ""))
	if err != nil {
		t.Fatalf("get lifecycle: %v", err)
	}
	if got := getResp.Data["_transition_default_minimum_object_size"]; got != defaultTransitionMinSize {
		t.Fatalf("get min size = %v, want the default %q", got, defaultTransitionMinSize)
	}

	p, _ = newLifecycleProvider(t)
	putLifecycleBody(t, p, body, map[string]any{"_transition_default_minimum_object_size": "varies_by_storage_class"})
	getResp, err = p.GetBucketLifecycleConfiguration(context.Background(), makeNR("b", ""))
	if err != nil {
		t.Fatalf("get lifecycle: %v", err)
	}
	if got := getResp.Data["_transition_default_minimum_object_size"]; got != "varies_by_storage_class" {
		t.Fatalf("get min size = %v, want the stored value", got)
	}
}

// TestLifecycle_LegacyProjectionState covers buckets written by an older binary
// (a projection but no stored document): reads still answer and deletion works.
func TestLifecycle_LegacyProjectionState(t *testing.T) {
	ctx := context.Background()
	p, meta := newLifecycleProvider(t)
	err := meta.UpdateBucketMeta(ctx, "b", map[string]any{
		lifecycleRulesKey: []any{map[string]any{
			"ID": "old", "Status": "Enabled", "Prefix": "logs/",
			"ExpirationDays": 30, "ExpirationDate": "",
		}},
	})
	if err != nil {
		t.Fatalf("seed legacy state: %v", err)
	}

	resp, err := p.GetBucketLifecycleConfiguration(ctx, makeNR("b", ""))
	if err != nil {
		t.Fatalf("get lifecycle: %v", err)
	}
	rules, _ := resp.Data["LifecycleRules"].([]any)
	if len(rules) != 1 {
		t.Fatalf("want the projected rule back, got %v", resp.Data)
	}
	if got := resp.Data["_transition_default_minimum_object_size"]; got != defaultTransitionMinSize {
		t.Fatalf("legacy state min size = %v, want the default", got)
	}

	if _, err := p.DeleteBucketLifecycle(ctx, makeNR("b", "")); err != nil {
		t.Fatalf("delete lifecycle: %v", err)
	}
	if _, err := p.GetBucketLifecycleConfiguration(ctx, makeNR("b", "")); err == nil {
		t.Fatal("want NoSuchLifecycleConfiguration after delete")
	}
}
