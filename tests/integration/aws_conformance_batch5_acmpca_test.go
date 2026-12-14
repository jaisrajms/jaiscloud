package integration_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pcaCall(t *testing.T, action string, payload map[string]any) (int, map[string]any) {
	t.Helper()
	body, _ := json.Marshal(payload)
	req, err := http.NewRequest(http.MethodPost, jaiscloudEndpoint+"/", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-amz-json-1.1")
	req.Header.Set("X-Amz-Target", "ACMPrivateCA."+action)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	var out map[string]any
	require.NoError(t, json.Unmarshal(raw, &out), string(raw))
	return resp.StatusCode, out
}

func TestBatch5_ACMPCALifecycle(t *testing.T) {
	resetState(t)

	status, created := pcaCall(t, "CreateCertificateAuthority", map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"KeyAlgorithm":     "RSA_2048",
			"SigningAlgorithm": "SHA256WITHRSA",
			"Subject":          map[string]any{"CommonName": "batch5-ca", "Organization": "JaisCloud"},
		},
		"CertificateAuthorityType":   "ROOT",
		"KeyStorageSecurityStandard": "FIPS_140_2_LEVEL_3_OR_HIGHER",
		"UsageMode":                  "GENERAL_PURPOSE",
		"Tags":                       []map[string]any{{"Key": "env", "Value": "prod"}},
	})
	require.Equal(t, http.StatusOK, status)
	arn, _ := created["CertificateAuthorityArn"].(string)
	require.NotEmpty(t, arn)

	_, desc := pcaCall(t, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	ca := desc["CertificateAuthority"].(map[string]any)
	assert.Equal(t, "PENDING_CERTIFICATE", ca["Status"])
	assert.Equal(t, "ROOT", ca["Type"])
	assert.Equal(t, "GENERAL_PURPOSE", ca["UsageMode"])
	assert.NotEmpty(t, ca["Serial"])
	assert.NotNil(t, ca["CreatedAt"])

	_, csrOut := pcaCall(t, "GetCertificateAuthorityCsr", map[string]any{"CertificateAuthorityArn": arn})
	csr := csrOut["Csr"].(string)
	require.NotEmpty(t, csr)

	_, certOut := pcaCall(t, "GetCertificateAuthorityCertificate", map[string]any{"CertificateAuthorityArn": arn})
	cert := certOut["Certificate"].(string)
	require.NotEmpty(t, cert)

	status, _ = pcaCall(t, "ImportCertificateAuthorityCertificate", map[string]any{
		"CertificateAuthorityArn": arn,
		"Certificate":             cert,
	})
	require.Equal(t, http.StatusOK, status)
	_, desc = pcaCall(t, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	assert.Equal(t, "ACTIVE", desc["CertificateAuthority"].(map[string]any)["Status"])

	_, issued := pcaCall(t, "IssueCertificate", map[string]any{
		"CertificateAuthorityArn": arn,
		"Csr":                     csr,
		"SigningAlgorithm":        "SHA256WITHRSA",
		"Validity":                map[string]any{"Value": 30, "Type": "DAYS"},
	})
	certARN, _ := issued["CertificateArn"].(string)
	require.NotEmpty(t, certARN)
	_, gotCert := pcaCall(t, "GetCertificate", map[string]any{
		"CertificateAuthorityArn": arn, "CertificateArn": certARN,
	})
	assert.NotEmpty(t, gotCert["Certificate"])
	_, _ = pcaCall(t, "RevokeCertificate", map[string]any{
		"CertificateAuthorityArn": arn, "CertificateArn": certARN, "RevocationReason": "KEY_COMPROMISE",
	})

	_, tags := pcaCall(t, "ListTags", map[string]any{"CertificateAuthorityArn": arn})
	require.Len(t, tags["Tags"].([]any), 1)
	_, _ = pcaCall(t, "TagCertificateAuthority", map[string]any{
		"CertificateAuthorityArn": arn,
		"Tags":                    []map[string]any{{"Key": "team", "Value": "security"}},
	})
	_, tags = pcaCall(t, "ListTags", map[string]any{"CertificateAuthorityArn": arn})
	assert.Len(t, tags["Tags"].([]any), 2)
	_, _ = pcaCall(t, "UntagCertificateAuthority", map[string]any{
		"CertificateAuthorityArn": arn,
		"Tags":                    []map[string]any{{"Key": "env"}},
	})
	_, tags = pcaCall(t, "ListTags", map[string]any{"CertificateAuthorityArn": arn})
	assert.Len(t, tags["Tags"].([]any), 1)

	policy := `{"Version":"2012-10-17","Statement":[]}`
	_, _ = pcaCall(t, "PutPolicy", map[string]any{"ResourceArn": arn, "Policy": policy})
	_, gotPolicy := pcaCall(t, "GetPolicy", map[string]any{"ResourceArn": arn})
	assert.Equal(t, policy, gotPolicy["Policy"])

	_, _ = pcaCall(t, "DeleteCertificateAuthority", map[string]any{
		"CertificateAuthorityArn":     arn,
		"PermanentDeletionTimeInDays": 7,
	})
	_, desc = pcaCall(t, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	assert.Equal(t, "DELETED", desc["CertificateAuthority"].(map[string]any)["Status"])
	assert.NotNil(t, desc["CertificateAuthority"].(map[string]any)["RestorableUntil"])

	_, _ = pcaCall(t, "RestoreCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	_, desc = pcaCall(t, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	assert.Equal(t, "ACTIVE", desc["CertificateAuthority"].(map[string]any)["Status"])
}
