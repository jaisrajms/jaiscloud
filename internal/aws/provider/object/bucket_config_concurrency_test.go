package object

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"jaiscloud/internal/model"
)

// TestBucketSubResourceWritesAreAtomic applies every bucket sub-resource write
// concurrently to one bucket and checks that all of them read back. The writes
// all mutate the same bucket record, so a read-modify-write implementation
// without a per-bucket lock silently loses whichever write lands last.
func TestBucketSubResourceWritesAreAtomic(t *testing.T) {
	ctx := context.Background()
	p, _ := newLifecycleProvider(t)
	nr := func(params map[string]any) *model.NormalizedRequest {
		base := map[string]any{"_bucket": "b"}
		for k, v := range params {
			base[k] = v
		}
		return &model.NormalizedRequest{AccountID: "000000000000", Params: base}
	}
	call := func(fn func(context.Context, *model.NormalizedRequest) (*model.ProviderResponse, error), params map[string]any) error {
		_, err := fn(ctx, nr(params))
		return err
	}
	xmlBody := func(body string) map[string]any { return map[string]any{"_body": []byte(body)} }

	putVersioning := func() error {
		return call(p.PutBucketVersioning, xmlBody(`<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></VersioningConfiguration>`))
	}
	putEncryption := func() error {
		return call(p.PutBucketEncryption, xmlBody(`<ServerSideEncryptionConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>alias/atomic</KMSMasterKeyID></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>`))
	}
	putPublicAccessBlock := func() error {
		return call(p.PutPublicAccessBlock, xmlBody(`<PublicAccessBlockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>`))
	}
	putOwnership := func() error {
		return call(p.PutBucketOwnershipControls, xmlBody(`<OwnershipControls xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ObjectOwnership>BucketOwnerEnforced</ObjectOwnership></Rule></OwnershipControls>`))
	}
	putLogging := func() error {
		return call(p.PutBucketLogging, xmlBody(`<BucketLoggingStatus xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><LoggingEnabled><TargetBucket>log-bucket</TargetBucket><TargetPrefix>logs/</TargetPrefix></LoggingEnabled></BucketLoggingStatus>`))
	}
	putLifecycle := func() error {
		return call(p.PutBucketLifecycleConfiguration, xmlBody(`<LifecycleConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>tmp/</Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>`))
	}
	putPolicy := func() error {
		return call(p.PutBucketPolicy, map[string]any{"_body": []byte(`{"Version":"2012-10-17","Statement":[]}`)})
	}
	putACL := func() error {
		// bucket-owner-full-control is accepted even when the concurrent
		// ownership-controls write lands first (BucketOwnerEnforced).
		return call(p.PutBucketAcl, map[string]any{"_acl": "bucket-owner-full-control"})
	}
	putCORS := func() error {
		return call(p.PutBucketCors, xmlBody(`<CORSConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><CORSRule><AllowedOrigin>*</AllowedOrigin><AllowedMethod>GET</AllowedMethod></CORSRule></CORSConfiguration>`))
	}
	putTagging := func() error {
		return call(p.PutBucketTagging, xmlBody(`<Tagging xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><TagSet><Tag><Key>atomic</Key><Value>yes</Value></Tag></TagSet></Tagging>`))
	}
	putWebsite := func() error {
		return call(p.PutBucketWebsite, xmlBody(`<WebsiteConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IndexDocument><Suffix>index.html</Suffix></IndexDocument></WebsiteConfiguration>`))
	}
	putReplication := func() error {
		return call(p.PutBucketReplication, xmlBody(`<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Role>arn:aws:iam::000000000000:role/replication</Role><Rule><ID>copy</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::target</Bucket></Destination></Rule></ReplicationConfiguration>`))
	}
	putNotification := func() error {
		return call(p.PutBucketNotificationConfiguration, map[string]any{
			"_notification_config": map[string]any{"EventBridgeConfiguration": map[string]any{}},
		})
	}
	putAccelerate := func() error {
		return call(p.PutBucketAccelerateConfiguration, xmlBody(`<AccelerateConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Status>Enabled</Status></AccelerateConfiguration>`))
	}
	putRequestPayment := func() error {
		return call(p.PutBucketRequestPayment, xmlBody(`<RequestPaymentConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Payer>Requester</Payer></RequestPaymentConfiguration>`))
	}
	putObjectLock := func() error {
		return call(p.PutObjectLockConfiguration, xmlBody(`<ObjectLockConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>`))
	}

	put := []func() error{
		putVersioning, putEncryption, putPublicAccessBlock, putOwnership,
		putLogging, putLifecycle, putPolicy, putACL, putCORS, putTagging,
		putWebsite, putReplication, putNotification, putAccelerate,
		putRequestPayment, putObjectLock,
	}
	start := make(chan struct{})
	errs := make([]error, len(put))
	var wg sync.WaitGroup
	for i := range put {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			errs[i] = put[i]()
		}(i)
	}
	close(start)
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent sub-resource write %d failed: %v", i, err)
		}
	}

	check := []struct {
		name string
		get  func() (*model.ProviderResponse, error)
		want func(*model.ProviderResponse) error
	}{
		{"versioning", func() (*model.ProviderResponse, error) {
			return p.GetBucketVersioning(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			if got := r.Data["VersioningStatus"]; got != "Enabled" {
				return fmt.Errorf("versioning = %v", got)
			}
			return nil
		}},
		{"encryption", func() (*model.ProviderResponse, error) {
			return p.GetBucketEncryption(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			rule, _ := r.Data["EncryptionRule"].(map[string]any)
			if got := rule["Algorithm"]; got != "aws:kms" {
				return fmt.Errorf("encryption algorithm = %v", got)
			}
			return nil
		}},
		{"public-access-block", func() (*model.ProviderResponse, error) {
			return p.GetPublicAccessBlock(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "BlockPublicAcls") {
				return fmt.Errorf("public access block = %q", raw)
			}
			return nil
		}},
		{"ownership-controls", func() (*model.ProviderResponse, error) {
			return p.GetBucketOwnershipControls(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			if got := r.Data["ObjectOwnership"]; got != "BucketOwnerEnforced" {
				return fmt.Errorf("ownership = %v", got)
			}
			return nil
		}},
		{"logging", func() (*model.ProviderResponse, error) {
			return p.GetBucketLogging(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "log-bucket") {
				return fmt.Errorf("logging = %q", raw)
			}
			return nil
		}},
		{"lifecycle", func() (*model.ProviderResponse, error) {
			return p.GetBucketLifecycleConfiguration(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "expire") {
				return fmt.Errorf("lifecycle = %q", raw)
			}
			return nil
		}},
		{"policy", func() (*model.ProviderResponse, error) {
			return p.GetBucketPolicy(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_json"].(string)
			if !strings.Contains(raw, "2012-10-17") {
				return fmt.Errorf("policy = %q", raw)
			}
			return nil
		}},
		{"acl", func() (*model.ProviderResponse, error) {
			return p.GetBucketAcl(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			grants, _ := r.Data["Grants"].([]map[string]any)
			if len(grants) == 0 {
				return fmt.Errorf("acl grants = %v", r.Data["Grants"])
			}
			return nil
		}},
		{"cors", func() (*model.ProviderResponse, error) {
			return p.GetBucketCors(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			rules, _ := r.Data["CORSRules"].([]any)
			if len(rules) != 1 {
				return fmt.Errorf("cors rules = %v", r.Data["CORSRules"])
			}
			return nil
		}},
		{"tagging", func() (*model.ProviderResponse, error) {
			return p.GetBucketTagging(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			tags, _ := r.Data["Tags"].(map[string]string)
			if tags["atomic"] != "yes" {
				return fmt.Errorf("tags = %v", r.Data["Tags"])
			}
			return nil
		}},
		{"website", func() (*model.ProviderResponse, error) {
			return p.GetBucketWebsite(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "index.html") {
				return fmt.Errorf("website = %q", raw)
			}
			return nil
		}},
		{"replication", func() (*model.ProviderResponse, error) {
			return p.GetBucketReplication(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "target") {
				return fmt.Errorf("replication = %q", raw)
			}
			return nil
		}},
		{"notification", func() (*model.ProviderResponse, error) {
			return p.GetBucketNotificationConfiguration(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			if _, ok := r.Data["EventBridgeConfiguration"]; !ok {
				return fmt.Errorf("notification = %v", r.Data)
			}
			return nil
		}},
		{"accelerate", func() (*model.ProviderResponse, error) {
			return p.GetBucketAccelerateConfiguration(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "Enabled") {
				return fmt.Errorf("accelerate = %q", raw)
			}
			return nil
		}},
		{"request-payment", func() (*model.ProviderResponse, error) {
			return p.GetBucketRequestPayment(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			raw, _ := r.Data["_raw_xml"].(string)
			if !strings.Contains(raw, "Requester") {
				return fmt.Errorf("request payment = %q", raw)
			}
			return nil
		}},
		{"object-lock", func() (*model.ProviderResponse, error) {
			return p.GetObjectLockConfiguration(ctx, nr(nil))
		}, func(r *model.ProviderResponse) error {
			cfg, _ := r.Data["ObjectLockConfig"].(map[string]any)
			if got := cfg["ObjectLockEnabled"]; got != "Enabled" {
				return fmt.Errorf("object lock = %v", got)
			}
			return nil
		}},
	}
	for _, c := range check {
		resp, err := c.get()
		if err != nil {
			t.Errorf("%s did not read back: %v", c.name, err)
			continue
		}
		if err := c.want(resp); err != nil {
			t.Errorf("%s lost its write: %v", c.name, err)
		}
	}
}
