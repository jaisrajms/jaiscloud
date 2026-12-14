package notification_test

import (
	"context"
	"strings"
	"testing"

	"jaiscloud/internal/model"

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

// CreatePlatformApplication is idempotent: the ARN is a function of
// (Platform, Name), so a second create addresses the same application and
// applies the attributes it carries instead of replacing or conflicting.
func TestCreatePlatformApplication_IdempotentMergesAttributes(t *testing.T) {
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
			"PlatformCredential":        "credential-two",
			"EventEndpointCreated":      "arn:aws:sns:us-east-1:000000000000:events",
			"SuccessFeedbackSampleRate": "50",
		},
	})
	assert.Equal(t, arn, again["PlatformApplicationArn"], "a re-create must answer the same ARN")

	attrs := callSNS(t, routes, "GetPlatformApplicationAttributes", map[string]any{
		"PlatformApplicationArn": arn,
	})["Attributes"].(map[string]string)
	assert.Equal(t, "credential-two", attrs["PlatformCredential"])
	assert.Equal(t, "true", attrs["Enabled"], "a registered application carries the delivery flag")
	assert.Equal(t, "arn:aws:sns:us-east-1:000000000000:events", attrs["EventEndpointCreated"])

	list := callSNS(t, routes, "ListPlatformApplications", map[string]any{})
	assert.Len(t, list["PlatformApplications"], 1, "one application per (Platform, Name) pair")
}

// A first create's attributes survive a later create that does not repeat them.
func TestCreatePlatformApplication_KeepsEarlierAttributes(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	first := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "APNS",
		"Name":       "ios-app",
		"Attributes": map[string]any{"PlatformCredential": "pem", "EventEndpointCreated": "topic-a"},
	})
	arn := first["PlatformApplicationArn"].(string)

	callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "APNS",
		"Name":       "ios-app",
		"Attributes": map[string]any{"PlatformCredential": "pem"},
	})

	attrs := callSNS(t, routes, "GetPlatformApplicationAttributes", map[string]any{
		"PlatformApplicationArn": arn,
	})["Attributes"].(map[string]string)
	assert.Equal(t, "topic-a", attrs["EventEndpointCreated"])
}

// The documented name rule: 1-256 characters of letters, numbers, underscores,
// hyphens and periods. A refused create persists nothing.
func TestCreatePlatformApplication_RejectsInvalidName(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	for _, name := range []string{"", "two words", "push/app", "push!", strings.Repeat("a", 257)} {
		_, err := routes["Notification.CreatePlatformApplication"](context.Background(), snsNR(map[string]any{
			"Platform":   "GCM",
			"Name":       name,
			"Attributes": map[string]any{"PlatformCredential": "cred"},
		}))
		requireProviderError(t, err, "InvalidParameter", 400)
	}

	list := callSNS(t, routes, "ListPlatformApplications", map[string]any{})
	assert.Empty(t, list["PlatformApplications"])
}

func TestCreatePlatformApplication_MissingPlatformRejected(t *testing.T) {
	p, _ := setupSNS(t)
	_, err := p.Routes()["Notification.CreatePlatformApplication"](context.Background(), snsNR(map[string]any{
		"Name":       "push-app",
		"Attributes": map[string]any{"PlatformCredential": "cred"},
	}))
	requireProviderError(t, err, "InvalidParameter", 400)
}

// CreatePlatformEndpoint is idempotent for a token whose attributes match: the
// same ARN comes back and no second endpoint is stored.
func TestCreatePlatformEndpoint_IdempotentWhenAttributesMatch(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	appArn := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "GCM",
		"Name":       "push-app",
		"Attributes": map[string]any{"PlatformCredential": "cred"},
	})["PlatformApplicationArn"].(string)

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

// A token already registered with different attributes is refused with the
// documented InvalidParameter and leaves the held endpoint untouched.
func TestCreatePlatformEndpoint_DifferentAttributesRejected(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	appArn := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "GCM",
		"Name":       "push-app",
		"Attributes": map[string]any{"PlatformCredential": "cred"},
	})["PlatformApplicationArn"].(string)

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

func TestCreatePlatformEndpoint_MissingTokenRejected(t *testing.T) {
	p, _ := setupSNS(t)
	routes := p.Routes()

	appArn := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "GCM",
		"Name":       "push-app",
		"Attributes": map[string]any{"PlatformCredential": "cred"},
	})["PlatformApplicationArn"].(string)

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

	appArn := callSNS(t, routes, "CreatePlatformApplication", map[string]any{
		"Platform":   "GCM",
		"Name":       "push-app",
		"Attributes": map[string]any{"PlatformCredential": "cred"},
	})["PlatformApplicationArn"].(string)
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
