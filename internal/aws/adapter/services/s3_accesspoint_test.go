package services

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestS3ControlAccessPointEncodeAndPolicy(t *testing.T) {
	policy := `{"Version":"2012-10-17","Statement":[]}`
	xmlBody := string(s3BuildXML("GetAccessPointPolicy", map[string]any{"Policy": policy}))
	assert.Contains(t, xmlBody, `<GetAccessPointPolicyResult xmlns="http://awss3control.amazonaws.com/doc/2018-08-20/"><Policy>`+policy+`</Policy></GetAccessPointPolicyResult>`)
	assert.False(t, strings.Contains(xmlBody, "PutAccessPointPolicyRequest"))

	ap := string(s3BuildXML("GetAccessPoint", map[string]any{
		"Name":             "ap1",
		"Bucket":           "b",
		"BucketAccountId":  "000000000000",
		"AccessPointArn":   "arn:aws:s3:us-east-1:000000000000:accesspoint/ap1",
		"Alias":            "ap1-alias",
		"NetworkOrigin":    "VPC",
		"CreationDate":     "2026-01-01T00:00:00Z",
		"VpcConfiguration": map[string]any{"VpcId": "vpc-1"},
		"PublicAccessBlockConfiguration": map[string]any{
			"BlockPublicAcls": true, "IgnorePublicAcls": true, "BlockPublicPolicy": true, "RestrictPublicBuckets": true,
		},
		"Endpoints": map[string]string{"ipv4": "ipv4.example", "fips": "fips.example"},
	}))
	for _, want := range []string{
		"<BucketAccountId>000000000000</BucketAccountId>",
		"<NetworkOrigin>VPC</NetworkOrigin>",
		"<VpcConfiguration><VpcId>vpc-1</VpcId></VpcConfiguration>",
		"<PublicAccessBlockConfiguration><BlockPublicAcls>true</BlockPublicAcls><IgnorePublicAcls>true</IgnorePublicAcls><BlockPublicPolicy>true</BlockPublicPolicy><RestrictPublicBuckets>true</RestrictPublicBuckets></PublicAccessBlockConfiguration>",
		"<Endpoints><entry><key>ipv4</key><value>ipv4.example</value></entry><entry><key>fips</key><value>fips.example</value></entry></Endpoints>",
	} {
		assert.Contains(t, ap, want)
	}
}
