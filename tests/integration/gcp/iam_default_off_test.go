package gcp_test

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestGCPIAMDefaultOffCompatibility runs against an emulator started with all
// GCP IAM flags off (the CI default): hostile/inert policies do not affect
// access, testIamPermissions keeps echoing, and unauthenticated calls behave as
// before. Enforcement-on behavior lives in the unit conformance suites so this
// test never needs a bespoke server mode.
func TestGCPIAMDefaultOffCompatibility(t *testing.T) {
	resetState(t)
	// Unauthenticated bucket create still succeeds with flags off.
	resp, _ := do(t, "POST", "/storage/v1/b?project=jaiscloud-project", []byte(`{"name":"default-off-iam"}`), map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusOK, resp.StatusCode)

	// A hostile bucket policy naming only an unrelated principal must not block
	// default-off access.
	hostile := `{"bindings":[{"role":"roles/storage.objectAdmin","members":["user:nobody@example.com"]}],"etag":"CAE="}`
	resp, _ = do(t, "PUT", "/storage/v1/b/default-off-iam/iam", []byte(hostile), map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	// Uploading and reading an object must remain allowed despite the policy
	// naming only an unrelated principal.
	resp, body := do(t, "POST", "/upload/storage/v1/b/default-off-iam/o?uploadType=media&name=object.txt", []byte("default-off"), map[string]string{"Content-Type": "text/plain"})
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	resp, body = do(t, "GET", "/storage/v1/b/default-off-iam/o/object.txt?alt=media", nil, nil)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	require.Equal(t, "default-off", string(body))
	// Pub/Sub topic testIamPermissions echoes the requested permissions.
	resp, _ = do(t, "PUT", "/v1/projects/jaiscloud-project/topics/default-off-topic", []byte(`{}`), map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	resp, body = do(t, "POST", "/v1/projects/jaiscloud-project/topics/default-off-topic:testIamPermissions",
		[]byte(`{"permissions":["pubsub.topics.publish","pubsub.topics.delete"]}`),
		map[string]string{"Content-Type": "application/json"})
	require.Equal(t, http.StatusOK, resp.StatusCode)
	var out struct {
		Permissions []string `json:"permissions"`
	}
	require.NoError(t, json.Unmarshal(body, &out))
	require.Equal(t, []string{"pubsub.topics.publish", "pubsub.topics.delete"}, out.Permissions)

	// OAuth token endpoint keeps structural permissive assertion handling:
	// a structurally valid but unsigned assertion is accepted when validation is off.
	hdr := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`))
	claims, _ := json.Marshal(map[string]any{
		"iss": "default-off@example.iam.gserviceaccount.com",
		"exp": time.Now().Add(time.Hour).Unix(),
	})
	payload := base64.RawURLEncoding.EncodeToString(claims)
	assertion := hdr + "." + payload + ".c2ln"
	resp, body = do(t, "POST", "/token", []byte("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer&assertion="+assertion),
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"})
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))

}
