package services

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestLakeFormationCodecPathRouting(t *testing.T) {
	c := &LakeFormationCodec{}
	req, _ := http.NewRequest(http.MethodPost, "http://localhost/PutDataLakeSettings",
		strings.NewReader(`{"DataLakeSettings":{"DataLakeAdmins":[]}}`))
	nr, err := c.Decode(req, []byte(`{"DataLakeSettings":{"DataLakeAdmins":[]}}`))
	require.NoError(t, err)
	assert.Equal(t, "lakeformation", nr.Service)
	assert.Equal(t, "PutDataLakeSettings", nr.Action)
	assert.NotNil(t, nr.Params["DataLakeSettings"])

	// Accept PUT as well as the SDK's POST form.
	req, _ = http.NewRequest(http.MethodPut, "http://localhost/PutDataLakeSettings", strings.NewReader(`{"DataLakeSettings":{}}`))
	nr, err = c.Decode(req, []byte(`{"DataLakeSettings":{}}`))
	require.NoError(t, err)
	assert.Equal(t, "PutDataLakeSettings", nr.Action)

	req, _ = http.NewRequest(http.MethodPost, "http://localhost/GetDataLakeSettings", strings.NewReader(`{"CatalogId":"123"}`))
	nr, err = c.Decode(req, []byte(`{"CatalogId":"123"}`))
	require.NoError(t, err)
	assert.Equal(t, "GetDataLakeSettings", nr.Action)
	assert.Equal(t, "123", nr.Params["CatalogId"])
}
