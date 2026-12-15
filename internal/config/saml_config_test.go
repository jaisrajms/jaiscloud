package config_test

import (
	"encoding/base64"
	"testing"

	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
)

func TestConfig_SAMLProvidersFromEnv(t *testing.T) {
	metadata := `<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" entityID="https://idp.example.test"></md:EntityDescriptor>`
	encoded := base64.StdEncoding.EncodeToString([]byte(metadata))
	t.Setenv("JAISCLOUD_SAML_PROVIDERS", "arn:aws:iam::123456789012:saml-provider/corp="+encoded+
		",arn:aws:iam::123456789012:saml-provider/other=https://idp2.example.test|Y2VydA==")
	t.Setenv("JAISCLOUD_OIDC_ISSUERS", "")

	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if len(cfg.SAMLProviders) != 2 {
		t.Fatalf("SAMLProviders = %#v", cfg.SAMLProviders)
	}
	first := "arn:aws:iam::123456789012:saml-provider/corp"
	if got := cfg.SAMLProviders[first]; got != encoded {
		t.Errorf("metadata value = %q, want %q", got, encoded)
	}
	second := "arn:aws:iam::123456789012:saml-provider/other"
	if got := cfg.SAMLProviders[second]; got != "https://idp2.example.test|Y2VydA==" {
		t.Errorf("issuer/cert value = %q", got)
	}

	// GCP config load must not populate AWS SAML provider configuration.
	t.Setenv("JAISCLOUD_SAML_PROVIDERS", "arn:aws:iam::123456789012:saml-provider/corp="+encoded)
	gcp, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load(gcp): %v", err)
	}
	if len(gcp.SAMLProviders) != 0 {
		t.Errorf("GCP SAMLProviders = %#v, want empty", gcp.SAMLProviders)
	}
}

func TestConfig_SAMLProvidersRawXMLWithCommasAndMalformed(t *testing.T) {
	rawMetadata := `<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata" entityID="https://idp.example.test/a,b">` +
		`<!-- comma, in, comment --><md:IDPSSODescriptor><md:KeyDescriptor use="signing">` +
		`<ds:KeyInfo xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:X509Data>` +
		`<ds:X509Certificate>Y2VydA==</ds:X509Certificate></ds:X509Data></ds:KeyInfo>` +
		`</md:KeyDescriptor></md:IDPSSODescriptor></md:EntityDescriptor>`
	first := "arn:aws:iam::123456789012:saml-provider/raw"
	second := "arn:aws:iam::123456789012:saml-provider/other"
	t.Setenv("JAISCLOUD_SAML_PROVIDERS", first+"="+rawMetadata+", "+second+"=https://idp2.example.test|Y2VydA==")
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if got := cfg.SAMLProviders[first]; got != rawMetadata {
		t.Fatalf("raw XML value changed:\n got: %q\nwant: %q", got, rawMetadata)
	}
	if got := cfg.SAMLProviders[second]; got != "https://idp2.example.test|Y2VydA==" {
		t.Fatalf("second value = %q", got)
	}

	malformed := []string{
		first,
		"=value",
		first + "=",
		first + "=value,",
		first + "=value,, " + second + "=https://idp2.example.test|Y2VydA==",
		first + "=<md:EntityDescriptor",
		first + "=a," + first + "=b",
	}
	for _, raw := range malformed {
		t.Run("reject "+raw, func(t *testing.T) {
			t.Setenv("JAISCLOUD_SAML_PROVIDERS", raw)
			if _, err := config.Load(model.CloudAWS); err == nil {
				t.Fatalf("Load() accepted malformed saml_providers %q", raw)
			}
		})
	}
}
