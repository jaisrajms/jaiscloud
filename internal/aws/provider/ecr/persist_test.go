package ecr_test

import (
	"context"
	"testing"

	"jaiscloud/internal/aws/provider/ecr"
	ecrstore "jaiscloud/internal/aws/store/ecr"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func ecrNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "ecr",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
		ResourceID: func(_, name string) string {
			return "arn:aws:ecr:us-east-1:000000000000:repository/" + name
		},
	}
}

func callECR(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["ECR."+action](context.Background(), ecrNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestRepositoryMetadataPersistsThroughResourceStore(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	first := ecr.New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	routes := first.Routes()

	created := callECR(t, routes, "CreateRepository", map[string]any{
		"repositoryName":     "persist/repo",
		"imageTagMutability": "IMMUTABLE",
		"imageScanningConfiguration": map[string]any{
			"scanOnPush": true,
		},
		"tags": []any{map[string]any{"Key": "env", "Value": "prod"}},
	})
	arn := created["repository"].(map[string]any)["repositoryArn"].(string)
	assert.Equal(t, "IMMUTABLE", created["repository"].(map[string]any)["imageTagMutability"])

	callECR(t, routes, "PutImage", map[string]any{
		"repositoryName": "persist/repo",
		"imageTag":       "v1",
		"imageManifest":  `{"schemaVersion":2,"mediaType":"application/vnd.docker.distribution.manifest.v2+json","config":{"mediaType":"application/vnd.docker.container.image.v1+json","size":0,"digest":"sha256:0000000000000000000000000000000000000000000000000000000000000000"},"layers":[]}`,
	})
	callECR(t, routes, "PutLifecyclePolicy", map[string]any{
		"repositoryName":      "persist/repo",
		"lifecyclePolicyText": `{"rules":[{"rulePriority":1,"selection":{"tagStatus":"any","countType":"imageCountMoreThan","countNumber":10},"action":{"type":"expire"}}]}`,
	})
	callECR(t, routes, "SetRepositoryPolicy", map[string]any{
		"repositoryName": "persist/repo",
		"policyText":     `{"Version":"2012-10-17","Statement":[]}`,
	})

	// A fresh provider over the same ResourceStore simulates a restart.
	second := ecr.New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	routes2 := second.Routes()

	repos := callECR(t, routes2, "DescribeRepositories", map[string]any{})
	list := repos["repositories"].([]any)
	require.Len(t, list, 1)
	repo := list[0].(map[string]any)
	assert.Equal(t, "persist/repo", repo["repositoryName"])
	assert.Equal(t, "IMMUTABLE", repo["imageTagMutability"])

	images := callECR(t, routes2, "ListImages", map[string]any{"repositoryName": "persist/repo"})
	require.Len(t, images["imageIds"].([]any), 1)

	lifecycle := callECR(t, routes2, "GetLifecyclePolicy", map[string]any{"repositoryName": "persist/repo"})
	assert.Contains(t, lifecycle["lifecyclePolicyText"], "expire")
	policy := callECR(t, routes2, "GetRepositoryPolicy", map[string]any{"repositoryName": "persist/repo"})
	assert.Contains(t, policy["policyText"], "2012-10-17")

	tags := callECR(t, routes2, "ListTagsForResource", map[string]any{"resourceArn": arn})
	require.Len(t, tags["tags"].([]any), 1)
	assert.Equal(t, "env", tags["tags"].([]any)[0].(map[string]any)["Key"])

	// Reset clears both the in-memory store and the persisted blob.
	second.Reset(context.Background())
	third := ecr.New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs)
	repos = callECR(t, third.Routes(), "DescribeRepositories", map[string]any{})
	assert.Empty(t, repos["repositories"].([]any))
}
