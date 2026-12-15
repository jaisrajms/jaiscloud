package services_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"jaiscloud/internal/aws/adapter/services"
	"jaiscloud/internal/model"
)

func TestSNSAddPermissionWireParse(t *testing.T) {
	codec := &services.SNSCodec{}
	body := []byte(
		"Action=AddPermission" +
			"&TopicArn=arn:aws:sns:us-east-1:000000000000:test-topic" +
			"&Label=test" +
			"&AWSAccountId.member.1=111111111111" +
			"&AWSAccountId.member.2=222222222222" +
			"&ActionName.member.1=Publish" +
			"&ActionName.member.2=Subscribe",
	)
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	nr, err := codec.Decode(req, body)
	require.NoError(t, err)
	assert.Equal(t, "sns", nr.Service)
	assert.Equal(t, "AddPermission", nr.Action)

	accts, ok := nr.Params["AWSAccountId"].([]string)
	require.True(t, ok, "AWSAccountId should be []string")
	assert.Equal(t, []string{"111111111111", "222222222222"}, accts)

	actions, ok := nr.Params["ActionName"].([]string)
	require.True(t, ok, "ActionName should be []string")
	assert.Equal(t, []string{"Publish", "Subscribe"}, actions)

	assert.Equal(t, "test", nr.Params["Label"])
}

func TestSNSAddPermissionWireParse_Single(t *testing.T) {
	codec := &services.SNSCodec{}
	body := []byte(
		"Action=AddPermission" +
			"&TopicArn=arn:aws:sns:us-east-1:000000000000:test-topic" +
			"&Label=single" +
			"&AWSAccountId.member.1=111111111111" +
			"&ActionName.member.1=Publish",
	)
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	nr, err := codec.Decode(req, body)
	require.NoError(t, err)

	accts, ok := nr.Params["AWSAccountId"].([]string)
	require.True(t, ok)
	assert.Equal(t, []string{"111111111111"}, accts)

	actions, ok := nr.Params["ActionName"].([]string)
	require.True(t, ok)
	assert.Equal(t, []string{"Publish"}, actions)
}

// The mobile-push operations carry their own request members and result shapes;
// without them the wire layer dropped Platform/PlatformApplicationArn and the
// client saw an empty ARN.
func TestSNSPlatformApplicationWireParse(t *testing.T) {
	codec := &services.SNSCodec{}
	body := []byte(
		"Action=CreatePlatformApplication" +
			"&Platform=GCM&Name=push" +
			"&Attributes.entry.1.key=PlatformCredential&Attributes.entry.1.value=cred",
	)
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	nr, err := codec.Decode(req, body)
	require.NoError(t, err)
	assert.Equal(t, "GCM", nr.Params["Platform"])
	assert.Equal(t, "push", nr.Params["Name"])
	assert.Equal(t, map[string]string{"PlatformCredential": "cred"}, nr.Params["Attributes"])

	_, _, encoded := codec.Encode(nr, &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{"PlatformApplicationArn": "arn:aws:sns:us-east-1:000000000000:app/GCM/push"},
	})
	assert.Contains(t, string(encoded), "<PlatformApplicationArn>arn:aws:sns:us-east-1:000000000000:app/GCM/push</PlatformApplicationArn>")
}

func TestSNSPlatformApplicationAttributesEncode(t *testing.T) {
	codec := &services.SNSCodec{}
	body := []byte("Action=GetPlatformApplicationAttributes&PlatformApplicationArn=arn%3Aaws%3Asns")
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	nr, err := codec.Decode(req, body)
	require.NoError(t, err)
	assert.Equal(t, "arn:aws:sns", nr.Params["PlatformApplicationArn"])

	_, _, encoded := codec.Encode(nr, &model.ProviderResponse{
		HTTPStatus: 200,
		Data:       map[string]any{"Attributes": map[string]string{"Enabled": "true"}},
	})
	assert.Contains(t, string(encoded), "<key>Enabled</key><value>true</value>")
}

func TestSNSCreateTopicDataProtectionPolicyWireParse(t *testing.T) {
	codec := &services.SNSCodec{}
	policy := `{"Version":"2021-06-01","Statement":[]}`
	body := []byte("Action=CreateTopic&Name=protected&DataProtectionPolicy=" + url.QueryEscape(policy))
	req := httptest.NewRequest(http.MethodPost, "/", nil)
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	nr, err := codec.Decode(req, body)
	require.NoError(t, err)
	assert.Equal(t, policy, nr.Params["DataProtectionPolicy"])
}
