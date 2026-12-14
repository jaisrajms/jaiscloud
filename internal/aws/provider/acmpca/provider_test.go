package acmpca

import (
	"context"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func pcaNR(params map[string]any) *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "acm-pca",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    params,
	}
}

func callPCA(t *testing.T, routes map[string]provider.HandlerFunc, action string, params map[string]any) map[string]any {
	t.Helper()
	resp, err := routes["ACMPrivateCA."+action](context.Background(), pcaNR(params))
	require.NoError(t, err)
	return resp.Data
}

func TestCertificateAuthorityLifecycle(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	routes := p.Routes()

	created := callPCA(t, routes, "CreateCertificateAuthority", map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"KeyAlgorithm":     "RSA_2048",
			"SigningAlgorithm": "SHA256WITHRSA",
			"Subject":          map[string]any{"CommonName": "JaisCloud Root", "Organization": "JaisCloud"},
		},
		"CertificateAuthorityType":   "ROOT",
		"KeyStorageSecurityStandard": "FIPS_140_2_LEVEL_3_OR_HIGHER",
		"UsageMode":                  "GENERAL_PURPOSE",
		"RevocationConfiguration":    map[string]any{"CrlConfiguration": map[string]any{"Enabled": false}},
		"Tags":                       []any{map[string]any{"Key": "env", "Value": "prod"}},
	})
	arn := created["CertificateAuthorityArn"].(string)
	require.NotEmpty(t, arn)

	desc := callPCA(t, routes, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	ca := desc["CertificateAuthority"].(map[string]any)
	assert.Equal(t, "PENDING_CERTIFICATE", ca["Status"])
	assert.Equal(t, arn, ca["Arn"])
	assert.Equal(t, "ROOT", ca["Type"])
	assert.Equal(t, "GENERAL_PURPOSE", ca["UsageMode"])
	assert.Equal(t, "JaisCloud Root", ca["CertificateAuthorityConfiguration"].(map[string]any)["Subject"].(map[string]any)["CommonName"])
	assert.NotEmpty(t, ca["Serial"])
	assert.NotNil(t, ca["RevocationConfiguration"])

	csr := callPCA(t, routes, "GetCertificateAuthorityCsr", map[string]any{"CertificateAuthorityArn": arn})
	assert.NotEmpty(t, csr["Csr"])
	cert := callPCA(t, routes, "GetCertificateAuthorityCertificate", map[string]any{"CertificateAuthorityArn": arn})
	assert.NotEmpty(t, cert["Certificate"])

	callPCA(t, routes, "ImportCertificateAuthorityCertificate", map[string]any{
		"CertificateAuthorityArn": arn,
		"Certificate":             cert["Certificate"],
		"CertificateChain":        "",
	})
	desc = callPCA(t, routes, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	assert.Equal(t, "ACTIVE", desc["CertificateAuthority"].(map[string]any)["Status"])

	callPCA(t, routes, "UpdateCertificateAuthority", map[string]any{
		"CertificateAuthorityArn": arn,
		"Status":                  "DISABLED",
		"RevocationConfiguration": map[string]any{"OcspConfiguration": map[string]any{"Enabled": true}},
	})
	desc = callPCA(t, routes, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	ca = desc["CertificateAuthority"].(map[string]any)
	assert.Equal(t, "DISABLED", ca["Status"])
	assert.NotNil(t, ca["RevocationConfiguration"])

	callPCA(t, routes, "UpdateCertificateAuthority", map[string]any{
		"CertificateAuthorityArn": arn,
		"Status":                  "ACTIVE",
	})

	issued := callPCA(t, routes, "IssueCertificate", map[string]any{
		"CertificateAuthorityArn": arn,
		"Csr":                     csr["Csr"],
		"SigningAlgorithm":        "SHA256WITHRSA",
		"Validity":                map[string]any{"Value": float64(30), "Type": "DAYS"},
	})
	certARN := issued["CertificateArn"].(string)
	require.NotEmpty(t, certARN)
	got := callPCA(t, routes, "GetCertificate", map[string]any{
		"CertificateAuthorityArn": arn, "CertificateArn": certARN,
	})
	assert.NotEmpty(t, got["Certificate"])
	callPCA(t, routes, "RevokeCertificate", map[string]any{
		"CertificateAuthorityArn": arn, "CertificateArn": certARN, "RevocationReason": "KEY_COMPROMISE",
	})

	tags := callPCA(t, routes, "ListTags", map[string]any{"CertificateAuthorityArn": arn})
	require.Len(t, tags["Tags"].([]map[string]any), 1)
	callPCA(t, routes, "TagCertificateAuthority", map[string]any{
		"CertificateAuthorityArn": arn,
		"Tags":                    []any{map[string]any{"Key": "team", "Value": "security"}},
	})
	tags = callPCA(t, routes, "ListTags", map[string]any{"CertificateAuthorityArn": arn})
	assert.Len(t, tags["Tags"].([]map[string]any), 2)
	callPCA(t, routes, "UntagCertificateAuthority", map[string]any{
		"CertificateAuthorityArn": arn,
		"Tags":                    []any{map[string]any{"Key": "env"}},
	})
	tags = callPCA(t, routes, "ListTags", map[string]any{"CertificateAuthorityArn": arn})
	assert.Len(t, tags["Tags"].([]map[string]any), 1)

	policy := `{"Version":"2012-10-17","Statement":[]}`
	callPCA(t, routes, "PutPolicy", map[string]any{"ResourceArn": arn, "Policy": policy})
	gotPolicy := callPCA(t, routes, "GetPolicy", map[string]any{"ResourceArn": arn})
	assert.Equal(t, policy, gotPolicy["Policy"])
	callPCA(t, routes, "DeletePolicy", map[string]any{"ResourceArn": arn})
	_, err := routes["ACMPrivateCA.GetPolicy"](context.Background(), pcaNR(map[string]any{"ResourceArn": arn}))
	require.Error(t, err)

	listed := callPCA(t, routes, "ListCertificateAuthorities", map[string]any{})
	assert.Len(t, listed["CertificateAuthorities"].([]map[string]any), 1)

	callPCA(t, routes, "DeleteCertificateAuthority", map[string]any{
		"CertificateAuthorityArn":     arn,
		"PermanentDeletionTimeInDays": float64(7),
	})
	desc = callPCA(t, routes, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	ca = desc["CertificateAuthority"].(map[string]any)
	assert.Equal(t, "DELETED", ca["Status"])
	assert.NotNil(t, ca["RestorableUntil"])

	callPCA(t, routes, "RestoreCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	desc = callPCA(t, routes, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})
	assert.Equal(t, "ACTIVE", desc["CertificateAuthority"].(map[string]any)["Status"])
}

func TestCreateWithoutActiveCertificate(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	routes := p.Routes()
	created := callPCA(t, routes, "CreateCertificateAuthority", map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"Subject": map[string]any{"CommonName": "Pending CA"},
		},
		"CertificateAuthorityType": "SUBORDINATE",
	})
	arn := created["CertificateAuthorityArn"].(string)

	_, err := routes["ACMPrivateCA.IssueCertificate"](context.Background(), pcaNR(map[string]any{
		"CertificateAuthorityArn": arn,
		"Csr":                     "bm90LWEtY3Ny",
	}))
	require.Error(t, err)
	perr := err.(*model.ProviderError)
	assert.Equal(t, "InvalidStateException", perr.Code)

	_, err = routes["ACMPrivateCA.DescribeCertificateAuthority"](context.Background(), pcaNR(map[string]any{
		"CertificateAuthorityArn": "arn:aws:acm-pca:us-east-1:000000000000:certificate-authority/missing",
	}))
	require.Error(t, err)
	assert.Equal(t, "ResourceNotFoundException", err.(*model.ProviderError).Code)
}

// TestCertificateAuthorityARNValidation pins the InvalidArnException contract:
// the field is an ARN for this account/region, not an ID or a foreign ARN.
func TestCertificateAuthorityARNValidation(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	routes := p.Routes()
	created := callPCA(t, routes, "CreateCertificateAuthority", map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"KeyAlgorithm":     "RSA_2048",
			"SigningAlgorithm": "SHA256WITHRSA",
			"Subject":          map[string]any{"CommonName": "Root"},
		},
		"CertificateAuthorityType": "ROOT",
	})
	arn := created["CertificateAuthorityArn"].(string)

	// The returned ARN resolves.
	callPCA(t, routes, "DescribeCertificateAuthority", map[string]any{"CertificateAuthorityArn": arn})

	bad := []string{
		"not-an-arn",
		"arn:aws:acm-pca:us-east-1:111111111111:certificate-authority/abc",
		"arn:aws:acm-pca:eu-west-1:000000000000:certificate-authority/abc",
		"arn:aws:kms:us-east-1:000000000000:key/abc",
	}
	for _, value := range bad {
		t.Run(value, func(t *testing.T) {
			_, err := routes["ACMPrivateCA.DescribeCertificateAuthority"](context.Background(),
				pcaNR(map[string]any{"CertificateAuthorityArn": value}))
			require.Error(t, err)
			var perr *model.ProviderError
			require.ErrorAs(t, err, &perr)
			assert.Equal(t, "InvalidArnException", perr.Code)
		})
	}
}
