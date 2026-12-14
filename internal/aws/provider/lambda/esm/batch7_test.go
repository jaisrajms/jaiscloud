package esm

import (
	"context"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type noopInvoker struct{}

func (noopInvoker) InvokeInternal(context.Context, string, []byte) ([]byte, error) {
	return nil, nil
}

func esmRequest(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		AccountID: "000000000000",
		Region:    "us-east-1",
		Cloud:     model.CloudAWS,
		Params:    params,
		ResourceID: func(_, name string) string {
			return "arn:aws:lambda:us-east-1:000000000000:function:" + name
		},
	}
}

func TestCreateEventSourceMappingKeepsFunctionARN(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	ctx := context.Background()
	require.NoError(t, rs.Create(ctx, "000000000000", "us-east-1", store.ResourceEntry{
		Type: "lambda_functions",
		ID:   "fn",
		Data: []byte(`{}`),
	}))
	p := New(ctx, rs, noopInvoker{}, nil, nil, nil)

	fullARN := "arn:aws:lambda:us-east-1:000000000000:function:fn"
	cases := []struct {
		name     string
		function string
		wantARN  string
		eventSrc string
	}{
		{"bare name", "fn", fullARN, "arn:aws:sqs:us-east-1:000000000000:q1"},
		{"name with qualifier", "fn:prod", fullARN + ":prod", "arn:aws:sqs:us-east-1:000000000000:q2"},
		{"partial ARN", "000000000000:function:fn", fullARN, "arn:aws:sqs:us-east-1:000000000000:q3"},
		{"full ARN", fullARN, fullARN, "arn:aws:sqs:us-east-1:000000000000:q4"},
		{"qualified full ARN", fullARN + ":stable", fullARN + ":stable", "arn:aws:sqs:us-east-1:000000000000:q5"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, err := p.CreateEventSourceMapping(ctx, esmRequest(map[string]any{
				"FunctionName":   tc.function,
				"EventSourceArn": tc.eventSrc,
				"Enabled":        false,
			}))
			require.NoError(t, err)
			assert.Equal(t, tc.wantARN, resp.Data["FunctionArn"])
		})
	}
}
