package object

import (
	"context"
	"strings"
	"testing"

	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func apNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "s3",
		AccountID: "000000000000",
		Region:    "us-east-1",
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:s3:us-east-1:000000000000:accesspoint/" + name
		},
	}
}

func newAPProvider(t *testing.T) *ObjectProvider {
	t.Helper()
	ctx := context.Background()
	meta := s3impl.NewMemoryS3ObjectMetaStore()
	require.NoError(t, meta.CreateBucket(ctx, "b", nil))
	return New(meta, blobfs.NewMemoryBlobStore()).WithResourceStore(store.NewMemoryResourceStore())
}

func TestAccessPointConfigPolicyAndReadback(t *testing.T) {
	ctx := context.Background()
	p := newAPProvider(t)

	body := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/">` +
		`<Bucket>b</Bucket>` +
		`<VpcConfiguration><VpcId>vpc-1</VpcId></VpcConfiguration>` +
		`<PublicAccessBlockConfiguration>` +
		`<BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls>` +
		`<BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets>` +
		`</PublicAccessBlockConfiguration></CreateAccessPointRequest>`)
	_, err := p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap1", "_body": body}))
	require.NoError(t, err)

	get, err := p.GetAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap1"}))
	require.NoError(t, err)
	assert.Equal(t, "VPC", get.Data["NetworkOrigin"])
	assert.Equal(t, map[string]any{"VpcId": "vpc-1"}, get.Data["VpcConfiguration"])
	pab := get.Data["PublicAccessBlockConfiguration"].(map[string]any)
	assert.Equal(t, true, pab["BlockPublicAcls"])
	assert.Equal(t, true, pab["RestrictPublicBuckets"])
	assert.Equal(t, "000000000000", get.Data["BucketAccountId"])
	assert.Equal(t, "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1", get.Data["AccessPointArn"])
	assert.NotEmpty(t, get.Data["Alias"])
	endpoints := get.Data["Endpoints"].(map[string]string)
	for _, k := range []string{"ipv4", "fips", "dualstack", "fips_dualstack"} {
		assert.NotEmpty(t, endpoints[k], k)
	}

	list, err := p.ListAccessPoints(ctx, apNR(map[string]any{}))
	require.NoError(t, err)
	items := list.Data["AccessPointList"].([]map[string]any)
	require.Len(t, items, 1)
	assert.Equal(t, map[string]any{"VpcId": "vpc-1"}, items[0]["VpcConfiguration"])
	assert.Contains(t, items[0], "PublicAccessBlockConfiguration")

	// A new access point without an explicit public-access block uses the all-true default.
	body2 := []byte(`<CreateAccessPointRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Bucket>b</Bucket></CreateAccessPointRequest>`)
	_, err = p.CreateAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap2x", "_body": body2}))
	require.NoError(t, err)
	get2, err := p.GetAccessPoint(ctx, apNR(map[string]any{"_key": "accesspoint/ap2x"}))
	require.NoError(t, err)
	assert.Equal(t, "Internet", get2.Data["NetworkOrigin"])
	assert.NotContains(t, get2.Data, "VpcConfiguration")
	pab2 := get2.Data["PublicAccessBlockConfiguration"].(map[string]any)
	for _, k := range []string{"BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"} {
		assert.Equal(t, true, pab2[k], k)
	}

	// Policy put/get stores the XML-unescaped JSON, not the XML envelope.
	policy := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]}`
	putBody := []byte(`<PutAccessPointPolicyRequest xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Policy>` + strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;").Replace(policy) + `</Policy></PutAccessPointPolicyRequest>`)
	_, err = p.PutAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy", "_body": putBody}))
	require.NoError(t, err)
	gotPolicy, err := p.GetAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.NoError(t, err)
	assert.Equal(t, policy, gotPolicy.Data["Policy"])

	_, err = p.DeleteAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.NoError(t, err)
	_, err = p.GetAccessPointPolicy(ctx, apNR(map[string]any{"_key": "accesspoint/ap1/policy"}))
	require.Error(t, err)
}
