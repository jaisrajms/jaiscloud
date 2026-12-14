package lambda

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	awsarn "jaiscloud/internal/aws/arn"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func lambdaTagTestNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:    "lambda",
		Region:     "us-west-2",
		AccountID:  "000000000000",
		Cloud:      model.CloudAWS,
		Params:     params,
		ResourceID: awsarn.ResourceID("us-west-2", "000000000000"),
	}
}

func TestLambdaTagsEventSourceMapping(t *testing.T) {
	st := store.NewMemoryResourceStore()
	p := New(st)
	routes := p.Routes()
	ctx := context.Background()
	require.NoError(t, st.Upsert(ctx, "000000000000", "us-west-2", store.ResourceEntry{
		Type: resTypeESM,
		ID:   "11111111-2222-3333-4444-555555555555",
		Data: []byte(`{"UUID":"11111111-2222-3333-4444-555555555555"}`),
	}))

	arn := "arn:aws:lambda:us-west-2:000000000000:event-source-mapping:11111111-2222-3333-4444-555555555555"
	tags := func() map[string]string {
		resp, err := routes["Function.ListTags"](ctx, lambdaTagTestNR(map[string]any{"_resource_arn": arn}))
		require.NoError(t, err)
		return resp.Data["Tags"].(map[string]string)
	}
	assert.Empty(t, tags())

	_, err := routes["Function.TagResource"](ctx, lambdaTagTestNR(map[string]any{
		"_resource_arn": arn,
		"Tags":          map[string]any{"env": "prod"},
	}))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"env": "prod"}, tags())

	_, err = routes["Function.UntagResource"](ctx, lambdaTagTestNR(map[string]any{
		"_resource_arn": arn,
		"tagKeys":       "env",
	}))
	require.NoError(t, err)
	assert.Empty(t, tags())

	missing := "arn:aws:lambda:us-west-2:000000000000:event-source-mapping:99999999-9999-9999-9999-999999999999"
	_, err = routes["Function.ListTags"](ctx, lambdaTagTestNR(map[string]any{"_resource_arn": missing}))
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "ResourceNotFoundException", pe.Code)
	assert.Equal(t, 404, pe.HTTPStatus)
	assert.Contains(t, pe.Message, "99999999-9999-9999-9999-999999999999")
	assert.False(t, strings.Contains(pe.Message, "Function not found"))
}

func TestLambdaTagsCodeSigningAndLayer(t *testing.T) {
	st := store.NewMemoryResourceStore()
	p := New(st)
	routes := p.Routes()
	ctx := context.Background()

	cscARN := "arn:aws:lambda:us-west-2:000000000000:code-signing-config/csc-abc"
	cscData, _ := json.Marshal(codeSigningConfig{CodeSigningConfigID: "csc-abc", CodeSigningConfigArn: cscARN})
	require.NoError(t, st.Upsert(ctx, "000000000000", "us-west-2", store.ResourceEntry{
		Type: resTypeCodeSigning, ID: cscARN, Data: cscData,
	}))
	_, err := routes["Function.TagResource"](ctx, lambdaTagTestNR(map[string]any{
		"_resource_arn": cscARN,
		"Tags":          map[string]any{"team": "sec"},
	}))
	require.NoError(t, err)
	resp, err := routes["Function.ListTags"](ctx, lambdaTagTestNR(map[string]any{"_resource_arn": cscARN}))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "sec"}, resp.Data["Tags"])

	layerARN := "arn:aws:lambda:us-west-2:000000000000:layer:my-layer:3"
	layerData, _ := json.Marshal(layerEntry{LayerName: "my-layer", LayerArn: "arn:aws:lambda:us-west-2:000000000000:layer:my-layer", VersionNumber: 3, VersionArn: layerARN})
	require.NoError(t, st.Upsert(ctx, "000000000000", "us-west-2", store.ResourceEntry{
		Type: resTypeLayers, ID: layerVersionKey("my-layer", 3), Data: layerData,
	}))
	_, err = routes["Function.TagResource"](ctx, lambdaTagTestNR(map[string]any{
		"_resource_arn": layerARN,
		"Tags":          map[string]any{"ver": "3"},
	}))
	require.NoError(t, err)
	resp, err = routes["Function.ListTags"](ctx, lambdaTagTestNR(map[string]any{"_resource_arn": layerARN}))
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"ver": "3"}, resp.Data["Tags"])

	_, err = routes["Function.ListTags"](ctx, lambdaTagTestNR(map[string]any{
		"_resource_arn": "arn:aws:lambda:us-west-2:000000000000:layer:missing:1",
	}))
	require.Error(t, err)
	pe, ok := err.(*model.ProviderError)
	require.True(t, ok)
	assert.Equal(t, "ResourceNotFoundException", pe.Code)
}
