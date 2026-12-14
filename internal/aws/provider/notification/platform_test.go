package notification_test

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func requireProviderError(t *testing.T, err error, code string, status int) *model.ProviderError {
	t.Helper()
	require.Error(t, err)
	var perr *model.ProviderError
	require.ErrorAs(t, err, &perr)
	assert.Equal(t, code, perr.Code)
	assert.Equal(t, status, perr.HTTPStatus)
	return perr
}

func createTestApp(t *testing.T, routes map[string]provider.HandlerFunc) string {
	t.Helper()
	return callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "GCM",
		"Name":       "push-app",
		"Attributes": map[string]any{"PlatformCredential": "credential-one"},
	})["PlatformApplicationArn"].(string)
}

// CreatePlatformApplication is idempotent: the ARN is a function of
// (Platform, Name), so a second create addresses the same application. Its held
// attributes are not rewritten — SetPlatformApplicationAttributes is the update
// action — so a repeated create cannot clobber live credentials.
func TestCreatePlatformApplication_IdempotentDoesNotMutate(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	first := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform": "GCM",
		"Name":     "push-app",
		"Attributes": map[string]any{
			"PlatformCredential": "credential-one",
		},
	})
	arn := first["PlatformApplicationArn"].(string)

	again := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform": "GCM",
		"Name":     "push-app",
		"Attributes": map[string]any{
			"PlatformCredential":   "credential-two",
			"EventEndpointCreated": "arn:aws:sns:us-east-1:000000000000:events",
		},
	})
	assert.Equal(t, arn, again["PlatformApplicationArn"], "a re-create must answer the same ARN")

	attrs := callSNS(t, routes, "GetPlatformApplicationAttributes", map[string]any{
		"PlatformApplicationArn": arn,
	})["Attributes"].(map[string]string)
	assert.Equal(t, "credential-one", attrs["PlatformCredential"], "a re-create must not overwrite held attributes")
	assert.Equal(t, "true", attrs["Enabled"], "a registered application carries the delivery flag")
	assert.NotContains(t, attrs, "EventEndpointCreated")

	list := callSNS(t, routes, "ListPlatformApplications", map[string]any{})
	assert.Len(t, list["PlatformApplications"], 1, "one application per (Platform, Name) pair")
}

// The documented name rule, the platform catalog and the required attribute map
// are enforced; a refused create persists nothing.
func TestCreatePlatformApplication_RejectsInvalidInput(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	invalidNames := []string{"", "two words", "push/app", "push!", strings.Repeat("a", 257)}
	for _, name := range invalidNames {
		_, err := routes["Notification.CreatePlatformApplication"](context.Background(), snsNR(map[string]any{
			"Platform":   "GCM",
			"Name":       name,
			"Attributes": map[string]any{"PlatformCredential": "cred"},
		}))
		requireProviderError(t, err, "InvalidParameter", 400)
	}

	for _, platform := range []string{"", "FCM", "NOT_A_REAL_PLATFORM"} {
		_, err := routes["Notification.CreatePlatformApplication"](context.Background(), snsNR(map[string]any{
			"Platform":   platform,
			"Name":       "push-app",
			"Attributes": map[string]any{"PlatformCredential": "cred"},
		}))
		requireProviderError(t, err, "InvalidParameter", 400)
	}

	_, err := routes["Notification.CreatePlatformApplication"](context.Background(), snsNR(map[string]any{
		"Platform": "GCM",
		"Name":     "push-app",
	}))
	requireProviderError(t, err, "InvalidParameter", 400)

	list := callSNS(t, routes, "ListPlatformApplications", map[string]any{})
	assert.Empty(t, list["PlatformApplications"])
}

// CreatePlatformEndpoint is idempotent for a token whose requested attributes
// match: the same ARN comes back and no second endpoint is stored.
func TestCreatePlatformEndpoint_IdempotentWhenAttributesMatch(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	appArn := createTestApp(t, routes)

	first := callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
		"Attributes":             map[string]any{"Enabled": "false"},
	})
	again := callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
		"Attributes":             map[string]any{"Enabled": "false"},
	})
	assert.Equal(t, first["EndpointArn"], again["EndpointArn"])

	eps := callSNS(t, routes, "ListEndpointsByPlatformApplication", map[string]any{
		"PlatformApplicationArn": appArn,
	})["Endpoints"].([]map[string]any)
	assert.Len(t, eps, 1)
}

// Re-registering a disabled endpoint with only its token succeeds and does not
// re-enable it (SNS dev guide, "the create platform endpoint action succeeds
// but does not enable the platform endpoint").
func TestCreatePlatformEndpoint_DisabledReRegistrationSucceedsWithoutEnabling(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	appArn := createTestApp(t, routes)

	created := callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
	})
	endpointArn := created["EndpointArn"].(string)

	callSNS(t, routes, "SetEndpointAttributes", map[string]any{
		"EndpointArn": endpointArn,
		"Attributes":  map[string]any{"Enabled": "false"},
	})

	again := callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
	})
	assert.Equal(t, endpointArn, again["EndpointArn"])

	held := callSNS(t, routes, "GetEndpointAttributes", map[string]any{
		"EndpointArn": endpointArn,
	})["Attributes"].(map[string]string)
	assert.Equal(t, "false", held["Enabled"], "a re-create must not enable a disabled endpoint")
}

// A token already registered with different requested attributes is refused and
// the held endpoint is untouched.
func TestCreatePlatformEndpoint_DifferentAttributesRejected(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	appArn := createTestApp(t, routes)

	created := callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
		"Attributes":             map[string]any{"Enabled": "false"},
	})
	endpointArn := created["EndpointArn"].(string)

	_, err := routes["Notification.CreatePlatformEndpoint"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
		"Attributes":             map[string]any{"Enabled": "true"},
	}))
	perr := requireProviderError(t, err, "InvalidParameter", 400)
	assert.Contains(t, perr.Message, "already exists with the same Token, but different attributes")

	// The same holds for CustomUserData, which AWS stores as an endpoint attribute.
	callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-2",
	})
	_, err = routes["Notification.CreatePlatformEndpoint"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-2",
		"CustomUserData":         "user-7",
	}))
	requireProviderError(t, err, "InvalidParameter", 400)

	held := callSNS(t, routes, "GetEndpointAttributes", map[string]any{
		"EndpointArn": endpointArn,
	})["Attributes"].(map[string]string)
	assert.Equal(t, "false", held["Enabled"], "a refused duplicate must not mutate the endpoint")
	assert.NotContains(t, held, "CustomUserData")
}

func TestCreatePlatformEndpoint_MissingApplicationNotFound(t *testing.T) {
	p, _ := setupSNS(t)

	_, err := p.Routes()["Notification.CreatePlatformEndpoint"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": "arn:aws:sns:us-east-1:000000000000:app/GCM/absent",
		"Token":                  "token-1",
	}))
	perr := requireProviderError(t, err, "NotFound", 404)
	assert.Equal(t, "PlatformApplication does not exist", perr.Message)
}

func TestCreatePlatformEndpoint_MalformedARNRejected(t *testing.T) {
	p, _ := setupSNS(t)

	_, err := p.Routes()["Notification.CreatePlatformEndpoint"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": "not-an-arn",
		"Token":                  "token-1",
	}))
	requireProviderError(t, err, "InvalidParameter", 400)
}

func TestCreatePlatformEndpoint_MissingTokenRejected(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	appArn := createTestApp(t, routes)

	_, err := routes["Notification.CreatePlatformEndpoint"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": appArn,
	}))
	requireProviderError(t, err, "InvalidParameter", 400)
}

// A read of an application that was never created is NotFound/404, the SNS
// NotFoundException shape.
func TestGetPlatformApplicationAttributes_NotFound(t *testing.T) {
	p, _ := setupSNS(t)
	_, err := p.Routes()["Notification.GetPlatformApplicationAttributes"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": "arn:aws:sns:us-east-1:000000000000:app/GCM/absent",
	}))
	requireProviderError(t, err, "NotFound", 404)
}

// Deleting an application deletes the endpoints registered against it, so a
// later read of either is NotFound (the behaviour the AWS push flows rely on).
func TestDeletePlatformApplication_CascadesEndpoints(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()
	appArn := createTestApp(t, routes)

	endpointArn := callSNS(t, routes, "CreatePlatformEndpoint", map[string]any{
		"PlatformApplicationArn": appArn,
		"Token":                  "token-1",
	})["EndpointArn"].(string)

	callSNS(t, routes, "DeletePlatformApplication", map[string]any{"PlatformApplicationArn": appArn})

	_, err := routes["Notification.GetEndpointAttributes"](context.Background(), snsNR(map[string]any{
		"EndpointArn": endpointArn,
	}))
	requireProviderError(t, err, "NotFound", 404)

	_, err = routes["Notification.ListEndpointsByPlatformApplication"](context.Background(), snsNR(map[string]any{
		"PlatformApplicationArn": appArn,
	}))
	requireProviderError(t, err, "NotFound", 404)
}
