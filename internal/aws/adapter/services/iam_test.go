package services_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/aws/adapter/services"
)

func TestIAMCodecDecodesPolicyArnsMemberArn(t *testing.T) {
	codec := &services.IAMCodec{}
	body := []byte("Action=AssumeRole" +
		"&RoleArn=arn%3Aaws%3Aiam%3A%3A000000000000%3Arole%2FTest" +
		"&RoleSessionName=session" +
		"&PolicyArns.member.1.arn=arn%3Aaws%3Aiam%3A%3Aaws%3Apolicy%2FReadOnlyAccess" +
		"&PolicyArns.member.2.arn=arn%3Aaws%3Aiam%3A%3A000000000000%3Apolicy%2FSessionLimit")
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	nr, err := codec.Decode(req, body)
	require.NoError(t, err)
	assert.Equal(t, "sts", nr.Service)
	assert.Equal(t, "AssumeRole", nr.Action)

	arns, ok := nr.Params["PolicyArns"].([]any)
	require.True(t, ok, "PolicyArns should be []any")
	assert.Equal(t, []any{
		"arn:aws:iam::aws:policy/ReadOnlyAccess",
		"arn:aws:iam::000000000000:policy/SessionLimit",
	}, arns)
}
