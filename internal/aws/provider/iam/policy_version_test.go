package iam_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/iam"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupIAM(t *testing.T) (*iam.IAMProvider, string) {
	t.Helper()
	rs := store.NewMemoryResourceStore()
	p := iam.New(rs)
	arn := "arn:aws:iam::000000000000:policy/test"
	return p, arn
}

func iamNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "iam",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Clock:     clock.RealClock{},
		Params:    params,
		ResourceID: func(resourceType, name string) string {
			switch resourceType {
			case "iam-role":
				return "arn:aws:iam::000000000000:role/" + name
			case "iam-instance-profile":
				return "arn:aws:iam::000000000000:instance-profile/" + name
			case "iam-user":
				return "arn:aws:iam::000000000000:user/" + name
			case "iam-group":
				return "arn:aws:iam::000000000000:group/" + name
			case "iam-oidc-provider":
				return "arn:aws:iam::000000000000:oidc-provider/" + name
			case "iam-mfa":
				return "arn:aws:iam::000000000000:mfa/" + name
			}
			return "arn:aws:iam::000000000000:policy/" + name
		},
	}
}

func callIAM(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["IAM."+action](context.Background(), iamNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestCreatePolicy_CreatesDefaultV1(t *testing.T) {
	p, arn := setupIAM(t)
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`

	created := callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "test",
		"PolicyDocument": doc,
	})
	pol := created["Policy"].(map[string]any)
	assert.Equal(t, "v1", pol["DefaultVersionId"])

	got := callIAM(t, routes, "GetPolicy", map[string]any{"PolicyArn": arn})
	assert.Equal(t, "v1", got["Policy"].(map[string]any)["DefaultVersionId"])

	version := callIAM(t, routes, "GetPolicyVersion", map[string]any{
		"PolicyArn": arn,
		"VersionId": "v1",
	})
	pv := version["PolicyVersion"].(map[string]any)
	assert.Equal(t, doc, pv["Document"])
	assert.Equal(t, true, pv["IsDefaultVersion"])
}

func TestCreatePolicyVersion_NumberingStartsAtV2(t *testing.T) {
	p, arn := setupIAM(t)
	routes := p.Routes()

	callIAM(t, routes, "CreatePolicy", map[string]any{
		"PolicyName":     "test",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[]}`,
	})
	doc2 := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`

	created := callIAM(t, routes, "CreatePolicyVersion", map[string]any{
		"PolicyArn":      arn,
		"PolicyDocument": doc2,
		"SetAsDefault":   "true",
	})
	pv := created["PolicyVersion"].(map[string]any)
	assert.Equal(t, "v2", pv["VersionId"])

	got := callIAM(t, routes, "GetPolicy", map[string]any{"PolicyArn": arn})
	assert.Equal(t, "v2", got["Policy"].(map[string]any)["DefaultVersionId"])
}

func TestListPolicyVersionsOmitsDocument(t *testing.T) {
	p, arn := setupIAM(t)
	routes := p.Routes()
	doc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
	callIAM(t, routes, "CreatePolicy", map[string]any{"PolicyName": "test", "PolicyDocument": doc})

	got := callIAM(t, routes, "ListPolicyVersions", map[string]any{"PolicyArn": arn})
	versions := got["Versions"].([]map[string]any)
	require.Len(t, versions, 1)
	assert.Equal(t, "v1", versions[0]["VersionId"])
	assert.Equal(t, true, versions[0]["IsDefaultVersion"])
	_, hasDocument := versions[0]["Document"]
	assert.False(t, hasDocument, "ListPolicyVersions must omit Document: %#v", versions[0])

	version := callIAM(t, routes, "GetPolicyVersion", map[string]any{"PolicyArn": arn, "VersionId": "v1"})
	assert.Equal(t, doc, version["PolicyVersion"].(map[string]any)["Document"])

	managedARN := "arn:aws:iam::aws:policy/ReadOnlyAccess"
	managed := callIAM(t, routes, "ListPolicyVersions", map[string]any{"PolicyArn": managedARN})
	managedVersions := managed["Versions"].([]map[string]any)
	require.Len(t, managedVersions, 1)
	_, hasManagedDocument := managedVersions[0]["Document"]
	assert.False(t, hasManagedDocument, "managed ListPolicyVersions must omit Document: %#v", managedVersions[0])
	managedVersion := callIAM(t, routes, "GetPolicyVersion", map[string]any{
		"PolicyArn": managedARN, "VersionId": managedVersions[0]["VersionId"],
	})
	assert.NotEmpty(t, managedVersion["PolicyVersion"].(map[string]any)["Document"])
}
