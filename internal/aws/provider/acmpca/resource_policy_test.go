package acmpca

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/authz"
	"jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestCACertificateAuthorityPolicyLookupValidationAndFailClosed(t *testing.T) {
	ctx := context.Background()
	rs := store.NewMemoryResourceStore()
	p := New(rs)
	routes := p.Routes()
	created := callPCA(t, routes, "CreateCertificateAuthority", map[string]any{
		"CertificateAuthorityConfiguration": map[string]any{
			"KeyAlgorithm":     "RSA_2048",
			"SigningAlgorithm": "SHA256WITHRSA",
			"Subject":          map[string]any{"CommonName": "Policy CA"},
		},
		"CertificateAuthorityType": "ROOT",
	})
	caARN, _ := created["CertificateAuthorityArn"].(string)
	if caARN == "" {
		t.Fatal("missing certificate authority ARN")
	}
	policyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"222222222222"},"Action":"acm-pca:IssueCertificate","Resource":"` + caARN + `"}]}`
	callPCA(t, routes, "PutPolicy", map[string]any{"ResourceArn": caARN, "Policy": policyDoc})
	got, err := p.ResourcePolicyDocument(ctx, caARN)
	if err != nil || got != policyDoc {
		t.Fatalf("ResourcePolicyDocument = %q, %v", got, err)
	}
	// Malformed write rejected and existing policy preserved.
	if _, err := routes["ACMPrivateCA.PutPolicy"](ctx, pcaNR(map[string]any{"ResourceArn": caARN, "Policy": "not-json"})); err == nil {
		t.Fatal("malformed CA policy accepted")
	} else if pe, ok := err.(*model.ProviderError); !ok || pe.Code != "InvalidPolicyException" || pe.HTTPStatus != 400 {
		t.Fatalf("malformed CA policy error = %v", err)
	}
	got, err = p.ResourcePolicyDocument(ctx, caARN)
	if err != nil || got != policyDoc {
		t.Fatalf("policy after rejected update = %q, %v", got, err)
	}

	// Update and delete visibility.
	denyDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"acm-pca:IssueCertificate","Resource":"` + caARN + `"}]}`
	callPCA(t, routes, "PutPolicy", map[string]any{"ResourceArn": caARN, "Policy": denyDoc})
	got, err = p.ResourcePolicyDocument(ctx, caARN)
	if err != nil || got != denyDoc {
		t.Fatalf("updated policy = %q, %v", got, err)
	}
	callPCA(t, routes, "DeletePolicy", map[string]any{"ResourceArn": caARN})
	got, err = p.ResourcePolicyDocument(ctx, caARN)
	if err != nil || got != "" {
		t.Fatalf("deleted policy = %q, %v", got, err)
	}

	// ARN scope: another account, region or resource type sees no policy.
	callPCA(t, routes, "PutPolicy", map[string]any{"ResourceArn": caARN, "Policy": policyDoc})
	for _, other := range []string{
		"arn:aws:acm-pca:us-east-1:333333333333:certificate-authority/abc",
		"arn:aws:acm-pca:us-west-2:000000000000:certificate-authority/abc",
		"arn:aws:acm:us-east-1:000000000000:certificate/abc",
	} {
		if got, err := p.ResourcePolicyDocument(ctx, other); err != nil || got != "" {
			t.Fatalf("ResourcePolicyDocument(%s) = %q, %v", other, got, err)
		}
	}

	// Malformed stored policy document fails closed through the shared registry.
	reg := authz.NewResourcePolicyRegistry()
	reg.RegisterNamespace("acm-pca", p)
	ca, err := p.loadCA(ctx, pcaNR(map[string]any{}), caARN)
	if err != nil {
		t.Fatal(err)
	}
	ca.Policy = "{broken"
	if err := p.saveCA(ctx, pcaNR(map[string]any{}), ca); err != nil {
		t.Fatal(err)
	}
	if _, err := reg.PoliciesFor(ctx, policy.Request{Action: "acm-pca:IssueCertificate", Resource: caARN}); err == nil {
		t.Fatal("malformed stored CA policy did not fail closed")
	}
	// Corrupt stored entry JSON propagates.
	id := caARN[len("arn:aws:acm-pca:us-east-1:000000000000:certificate-authority/"):]
	if err := rs.Upsert(ctx, "000000000000", "us-east-1", store.ResourceEntry{Type: rtCA, ID: id, Data: []byte("not-json")}); err != nil {
		t.Fatal(err)
	}
	if _, err := p.ResourcePolicyDocument(ctx, caARN); err == nil {
		t.Fatal("corrupt stored CA entry did not fail closed")
	}
}

type failingACMPCAStore struct {
	store.ResourceStore
	err error
}

func (s failingACMPCAStore) Get(context.Context, string, string, string, string) (store.ResourceEntry, error) {
	return store.ResourceEntry{}, s.err
}

func TestCACertificateAuthorityPolicyStoreErrorsFailClosed(t *testing.T) {
	p := New(failingACMPCAStore{ResourceStore: store.NewMemoryResourceStore(), err: errors.New("store offline")})
	if _, err := p.ResourcePolicyDocument(context.Background(), "arn:aws:acm-pca:us-east-1:000000000000:certificate-authority/abc"); err == nil {
		t.Fatal("acm-pca store error did not fail closed")
	}
}
