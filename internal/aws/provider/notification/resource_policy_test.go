package notification_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSNSProvider_ResourcePolicyAndTagsLookup(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	policy := `{"Version":"2008-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"s3.amazonaws.com"},"Action":"sns:Publish","Resource":"*"}]}`
	arn := createTopic(t, routes, map[string]any{
		"Name":       "lookup-topic",
		"Attributes": map[string]string{"Policy": policy},
		"Tags":       []any{map[string]any{"Key": "team", "Value": "data"}},
	})
	got, err := p.ResourcePolicyDocument(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, policy, got)
	tags, err := p.ResourceTagsForARN(context.Background(), arn)
	require.NoError(t, err)
	assert.Equal(t, map[string]string{"team": "data"}, tags)

	// A default topic has the service's default policy attached.
	defaultARN := createTopic(t, routes, map[string]any{"Name": "default-topic"})
	got, err = p.ResourcePolicyDocument(context.Background(), defaultARN)
	require.NoError(t, err)
	assert.Contains(t, got, "__default_statement_ID")
}

func TestCreateTopic_StoresDataProtectionPolicy(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	policy := `{"Version":"2021-06-01","Statement":[]}`
	arn := createTopic(t, routes, map[string]any{
		"Name":                 "protected-topic",
		"DataProtectionPolicy": policy,
	})
	got := callSNS(t, routes, "GetDataProtectionPolicy", map[string]any{"ResourceArn": arn})
	assert.Equal(t, policy, got["DataProtectionPolicy"])
}
