package parameter_test

import (
	"context"
	"os"
	"testing"

	"jaiscloud/internal/aws/parameter"
	awsstore "jaiscloud/internal/aws/store"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestPostgresParameterStoreLabelScopingAndHistoryMetadata exercises
// account-scoped label queries/mutations and historical SecureString metadata
// against a real PostgreSQL instance when JAISCLOUD_DSN is set.
func TestPostgresParameterStoreLabelScopingAndHistoryMetadata(t *testing.T) {
	dsn := os.Getenv("JAISCLOUD_DSN")
	if dsn == "" {
		t.Skip("JAISCLOUD_DSN not set — skipping Postgres SSM parameter store test")
	}
	ctx := context.Background()
	pg, err := store.NewPostgresResourceStore(ctx, dsn, "aws")
	require.NoError(t, err)
	defer pg.Close()
	require.NoError(t, store.RunMigrations(ctx, pg.Pool(), "aws", awsstore.MigrationFS, "aws"))

	s := parameter.NewPostgresParameterStore(pg.Pool())
	s.Reset(ctx)
	defer s.Reset(ctx)

	const (
		accountA = "111111111111"
		accountB = "222222222222"
		region   = "us-east-1"
		name     = "/pg/hist"
	)
	enc := &keyedContextEncryptor{}
	parameterARN := func(account string) string {
		return "arn:aws:ssm:" + region + ":" + account + ":parameter/pg/hist"
	}
	encrypt := func(account, keyID, value string) []byte {
		t.Helper()
		ct, err := enc.Encrypt(ctx, keyID, []byte(value), map[string]string{"PARAMETER_ARN": parameterARN(account)})
		require.NoError(t, err)
		return ct
	}

	e1A := &parameter.ParameterEntry{
		AccountID: accountA, Region: region, Name: name, Type: "SecureString",
		KMSKeyID: "key-old", Value: encrypt(accountA, "key-old", "v1-A"),
	}
	require.NoError(t, s.PutParameter(ctx, e1A, false))
	invalid, err := s.LabelParameterVersion(ctx, accountA, name, 1, []string{"prod"})
	require.NoError(t, err)
	assert.Empty(t, invalid)
	e2A := &parameter.ParameterEntry{
		AccountID: accountA, Region: region, Name: name, Type: "SecureString",
		KMSKeyID: "key-new", Value: encrypt(accountA, "key-new", "v2-A"),
	}
	require.NoError(t, s.PutParameter(ctx, e2A, true))

	e1B := &parameter.ParameterEntry{
		AccountID: accountB, Region: region, Name: name, Type: "SecureString",
		KMSKeyID: "key-old-b", Value: encrypt(accountB, "key-old-b", "v1-B"),
	}
	require.NoError(t, s.PutParameter(ctx, e1B, false))
	// Archive account B's v1 into history too, so the KMS metadata check below
	// exercises both accounts independently.
	e2B := &parameter.ParameterEntry{
		AccountID: accountB, Region: region, Name: name, Type: "SecureString",
		KMSKeyID: "key-new-b", Value: encrypt(accountB, "key-new-b", "v2-B"),
	}
	require.NoError(t, s.PutParameter(ctx, e2B, true))
	_, err = s.LabelParameterVersion(ctx, accountB, name, 1, []string{"beta"})
	require.NoError(t, err)

	// Labels are scoped by account: account A sees only its own label.
	labelsA, err := s.GetLabelsByVersion(ctx, accountA, name, 1)
	require.NoError(t, err)
	assert.Equal(t, []string{"prod"}, labelsA)
	labelsB, err := s.GetLabelsByVersion(ctx, accountB, name, 1)
	require.NoError(t, err)
	assert.Equal(t, []string{"beta"}, labelsB)

	// Cross-account unlabel cannot remove another account's label.
	require.NoError(t, s.UnlabelParameterVersion(ctx, accountB, name, 1, []string{"prod"}))
	labelsA, err = s.GetLabelsByVersion(ctx, accountA, name, 1)
	require.NoError(t, err)
	assert.Equal(t, []string{"prod"}, labelsA)
	require.NoError(t, s.UnlabelParameterVersion(ctx, accountA, name, 1, []string{"prod"}))
	labelsA, err = s.GetLabelsByVersion(ctx, accountA, name, 1)
	require.NoError(t, err)
	assert.Empty(t, labelsA)

	// History preserves the archived version's SSM metadata, including the
	// KMS key ID needed for KeyId filtering and WithDecryption.
	historyA, err := s.GetParameterHistory(ctx, accountA, name)
	require.NoError(t, err)
	require.Len(t, historyA, 1)
	assert.Equal(t, name, historyA[0].Name)
	assert.Equal(t, int64(1), historyA[0].Version)
	assert.Equal(t, "SecureString", historyA[0].Type)
	assert.Equal(t, "key-old", historyA[0].KMSKeyID)
	assert.Equal(t, e1A.Value, historyA[0].Value)
	historyB, err := s.GetParameterHistory(ctx, accountB, name)
	require.NoError(t, err)
	require.Len(t, historyB, 1)
	assert.Equal(t, "key-old-b", historyB[0].KMSKeyID)
	assert.Equal(t, "SecureString", historyB[0].Type)

	// Re-label version 1 in account A and query through the provider with
	// Label + Type + KeyId filters and WithDecryption.
	_, err = s.LabelParameterVersion(ctx, accountA, name, 1, []string{"prod"})
	require.NoError(t, err)
	p := parameter.New(s, enc)
	nr := &model.NormalizedRequest{
		Service: "ssm", AccountID: accountA, Region: region,
		Params: map[string]any{
			"Path": "/pg/", "Recursive": true, "WithDecryption": true,
			"ParameterFilters": []any{
				map[string]any{"Key": "Label", "Option": "Equals", "Values": []any{"prod"}},
				map[string]any{"Key": "Type", "Option": "Equals", "Values": []any{"SecureString"}},
				map[string]any{"Key": "KeyId", "Option": "Equals", "Values": []any{"key-old"}},
			},
		},
		ResourceID: func(_, resource string) string {
			return "arn:aws:ssm:" + region + ":" + accountA + ":parameter/" + resource
		},
	}
	resp, err := p.GetParametersByPath(ctx, nr)
	require.NoError(t, err)
	params := resp.Data["Parameters"].([]map[string]any)
	require.Len(t, params, 1)
	assert.Equal(t, name, params[0]["Name"])
	assert.Equal(t, "v1-A", params[0]["Value"])
	assert.Equal(t, int64(1), params[0]["Version"])
	assert.Equal(t, []string{"key-old"}, enc.decryptKeys)
}
