package services

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
)

// LakeFormationCodec handles the AWS Lake Formation REST-JSON API
// (signing name "lakeformation"). Operations are addressed by path; there is
// no X-Amz-Target header.
type LakeFormationCodec struct{}

var _ adapter.Codec = (*LakeFormationCodec)(nil)

func (c *LakeFormationCodec) ServiceName() string { return "lakeformation" }

func (c *LakeFormationCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	path := strings.Trim(r.URL.Path, "/")
	var action string
	switch path {
	case "PutDataLakeSettings":
		if r.Method != http.MethodPost && r.Method != http.MethodPut {
			return nil, model.NewProviderError("InvalidInputException",
				fmt.Sprintf("unsupported method %s for %s", r.Method, path), http.StatusBadRequest)
		}
		action = "PutDataLakeSettings"
	case "GetDataLakeSettings":
		if r.Method != http.MethodPost && r.Method != http.MethodGet {
			return nil, model.NewProviderError("InvalidInputException",
				fmt.Sprintf("unsupported method %s for %s", r.Method, path), http.StatusBadRequest)
		}
		action = "GetDataLakeSettings"
	default:
		return nil, model.NewProviderError("InvalidInputException",
			fmt.Sprintf("unrecognised Lake Formation request: %s %s", r.Method, r.URL.Path), http.StatusBadRequest)
	}

	params := make(map[string]any)
	if len(body) > 0 {
		var decoded map[string]any
		if err := json.Unmarshal(body, &decoded); err != nil {
			return nil, model.NewProviderError("InvalidInputException",
				fmt.Sprintf("invalid Lake Formation JSON body: %v", err), http.StatusBadRequest)
		}
		for k, v := range decoded {
			params[k] = v
		}
	}
	for k, vs := range r.URL.Query() {
		if len(vs) > 0 {
			params[k] = vs[0]
		}
	}

	return &model.NormalizedRequest{
		Service: "lakeformation",
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func (c *LakeFormationCodec) Encode(_ *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	if resp.Data == nil {
		return resp.HTTPStatus, h, []byte("{}")
	}
	body, _ := json.Marshal(resp.Data)
	return resp.HTTPStatus, h, body
}

func (c *LakeFormationCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("x-amzn-ErrorType", perr.Code)
	body, _ := json.Marshal(map[string]any{
		"__type":  perr.Code,
		"message": perr.Message,
	})
	return perr.HTTPStatus, h, body
}
