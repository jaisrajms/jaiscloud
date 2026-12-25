package key

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

var errDryRunMutation = errors.New("kms: dry run attempted a state change")

const (
	kmsDryRunCode    = "DryRunOperation"
	kmsDryRunMessage = "Request would have succeeded, but DryRun flag is set."
)

// kmsDryRunOperations are the operations whose AWS API model defines the
// DryRun request parameter.
var kmsDryRunOperations = map[string]bool{
	"CreateGrant":                         true,
	"RevokeGrant":                         true,
	"RetireGrant":                         true,
	"Encrypt":                             true,
	"Decrypt":                             true,
	"ReEncrypt":                           true,
	"GenerateDataKey":                     true,
	"GenerateDataKeyWithoutPlaintext":     true,
	"GenerateDataKeyPair":                 true,
	"GenerateDataKeyPairWithoutPlaintext": true,
	"GenerateMac":                         true,
	"VerifyMac":                           true,
	"Sign":                                true,
	"Verify":                              true,
	"DeriveSharedSecret":                  true,
}

// Routes returns the KMS handlers with a DryRun gate around every operation.
func (p *KeyProvider) Routes() map[string]provider.HandlerFunc {
	routes := p.rawRoutes()
	for key, handler := range routes {
		action := strings.TrimPrefix(key, "Key.")
		routes[key] = p.withDryRun(action, handler)
	}
	return routes
}

func (p *KeyProvider) withDryRun(action string, handler provider.HandlerFunc) provider.HandlerFunc {
	return func(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
		dryRun, present, valid := keyDryRunValue(nr.Params)
		if !valid {
			return nil, model.NewProviderError("ValidationException", "DryRun must be true or false.", http.StatusBadRequest)
		}
		if !present || !dryRun {
			return handler(ctx, nr)
		}
		if !kmsDryRunOperations[action] {
			return nil, model.NewProviderError("ValidationException", "DryRun is not supported for "+action+".", http.StatusBadRequest)
		}

		// KMS operations validate and then write through the KeyStore. Point a
		// shadow provider at a read-only view: validation sees the committed
		// state, while any attempted write is refused before it reaches the
		// real store. The shadow provider also keeps any lazy in-memory caches
		// private to this request.
		shadow := p.withDryRunStore(&keyStoreReadOnly{KeyStore: p.store})
		_, err := shadow.rawRoutes()["Key."+action](ctx, nr)
		if err != nil {
			if errors.Is(err, errDryRunMutation) {
				return nil, dryRunOperationError()
			}
			return nil, err
		}
		// A successful cryptographic/read operation must not return its result
		// when DryRun is set either.
		return nil, dryRunOperationError()
	}
}

func (p *KeyProvider) withDryRunStore(s KeyStore) *KeyProvider {
	dek, kekHex := p.dekState()
	return &KeyProvider{
		store:         s,
		rm:            p.rm,
		serverDEK:     dek,
		kekHex:        kekHex,
		seedAccountID: p.seedAccountID,
		seedRegion:    p.seedRegion,
	}
}

func dryRunOperationError() *model.ProviderError {
	return model.NewProviderError(kmsDryRunCode, kmsDryRunMessage, http.StatusPreconditionFailed)
}

func keyDryRunValue(params map[string]any) (value, present, valid bool) {
	raw, ok := params["DryRun"]
	if !ok {
		return false, false, true
	}
	switch v := raw.(type) {
	case bool:
		return v, true, true
	case string:
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "true":
			return true, true, true
		case "false":
			return false, true, true
		default:
			return false, true, false
		}
	default:
		return false, true, false
	}
}

// keyStoreReadOnly delegates reads to the committed store and refuses every
// mutation. errDryRunMutation is matched through wrapped handler errors.
type keyStoreReadOnly struct {
	KeyStore
}

func (keyStoreReadOnly) CreateKey(context.Context, KeyEntry) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) UpdateKey(context.Context, KeyEntry) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) DeleteKey(context.Context, string) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) CreateAlias(context.Context, AliasEntry) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) DeleteAlias(context.Context, string, string, string) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) CreateGrant(context.Context, GrantEntry) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) RevokeGrant(context.Context, string) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) StoreDEK(context.Context, []byte) error {
	return errDryRunMutation
}

func (keyStoreReadOnly) Reset(context.Context) {}
