package iamauth

import (
	"context"
	"testing"

	kmspb "cloud.google.com/go/kms/apiv1/kmspb"
	secretmanagerpb "cloud.google.com/go/secretmanager/apiv1/secretmanagerpb"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestKMSAndSecretRESTGRPCResolution(t *testing.T) {
	ctx := context.Background()
	res := store.NewMemoryResourceStore()
	env := &AdapterEnv{Resources: res, DefaultProject: "proj"}
	reg := NewRegistry()
	RegisterDefaultAdapters(reg, env)
	kmsAdapter, _ := reg.Adapter("kms")
	kmsResolver := kmsAdapter.(RESTResolver)
	nr := &model.NormalizedRequest{Service: "kms", Action: "CryptoKeyEncrypt", AccountID: "proj", Params: map[string]any{
		"project": "proj", "name": "locations/l/keyRings/kr/cryptoKeys/k",
	}}
	r, err := kmsResolver.ResolveREST(ctx, env, nr)
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "cloudkms.cryptoKeyVersions.useToEncrypt" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeCryptoKey || r.Checks[0].Resource.PolicyID != "l/kr/k" {
		t.Fatalf("KMS encrypt resolution = %+v err=%v", r, err)
	}
	// CryptoKeyVersion names resolve to the owning cryptoKey policy.
	nr = &model.NormalizedRequest{Service: "kms", Action: "CryptoKeyVersionGetPublicKey", Params: map[string]any{
		"project": "proj", "name": "locations/l/keyRings/kr/cryptoKeys/k/cryptoKeyVersions/1",
	}}
	r, err = kmsResolver.ResolveREST(ctx, env, nr)
	if err != nil || r.Checks[0].Resource.PolicyID != "l/kr/k" || r.Checks[0].Permission != "cloudkms.cryptoKeyVersions.viewPublicKey" {
		t.Fatalf("KMS public key resolution = %+v err=%v", r, err)
	}
	// KMS gRPC resolution.
	kmsGRPC := kmsAdapter.(GRPCResolver)
	r, err = kmsGRPC.ResolveGRPC(ctx, env, kmspb.KeyManagementService_Decrypt_FullMethodName, &kmspb.DecryptRequest{Name: "projects/proj/locations/l/keyRings/kr/cryptoKeys/k"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "cloudkms.cryptoKeyVersions.useToDecrypt" {
		t.Fatalf("KMS gRPC decrypt resolution = %+v err=%v", r, err)
	}

	// Secret Manager REST + gRPC.
	secretAdapter, _ := reg.Adapter("secretmanager")
	sr := secretAdapter.(RESTResolver)
	nr = &model.NormalizedRequest{Service: "secretmanager", Action: "Access", Params: map[string]any{
		"project": "proj", "name": "secrets/s/versions/1",
	}}
	r, err = sr.ResolveREST(ctx, env, nr)
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Permission != "secretmanager.versions.access" ||
		r.Checks[0].Resource.PolicyType != PolicyTypeSecret || r.Checks[0].Resource.PolicyID != "s" {
		t.Fatalf("Secret access resolution = %+v err=%v", r, err)
	}
	rg := secretAdapter.(GRPCResolver)
	r, err = rg.ResolveGRPC(ctx, env, secretmanagerpb.SecretManagerService_AccessSecretVersion_FullMethodName,
		&secretmanagerpb.AccessSecretVersionRequest{Name: "projects/proj/secrets/s/versions/2"})
	if err != nil || len(r.Checks) != 1 || r.Checks[0].Resource.PolicyID != "s" {
		t.Fatalf("Secret gRPC access resolution = %+v err=%v", r, err)
	}
	// Regional secret keeps its location-qualified policy key.
	r, err = sr.ResolveREST(ctx, env, &model.NormalizedRequest{Service: "secretmanager", Action: "RegionalAccess", Params: map[string]any{
		"project": "proj", "name": "locations/eu/secrets/s/versions/1",
	}})
	if err != nil || r.Checks[0].Resource.PolicyID != "locations/eu/secrets/s" {
		t.Fatalf("regional Secret resolution = %+v err=%v", r, err)
	}
}
