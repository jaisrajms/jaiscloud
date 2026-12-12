package services

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
)

// AccountCodec handles the AWS Account service, a REST-JSON API whose
// operations are addressed by path (for example POST /listRegions).
type AccountCodec struct{}

var _ adapter.Codec = (*AccountCodec)(nil)

func (c *AccountCodec) ServiceName() string { return "account" }

func (c *AccountCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	action := ""
	if target := r.Header.Get("X-Amz-Target"); target != "" {
		if i := strings.LastIndexByte(target, '.'); i >= 0 {
			action = target[i+1:]
		}
	}
	if action == "" {
		path := strings.Trim(r.URL.Path, "/")
		switch path {
		case "listRegions":
			action = "ListRegions"
		default:
			return nil, model.NewProviderError("UnknownService",
				fmt.Sprintf("unsupported Account API path %q", r.URL.Path), http.StatusNotFound)
		}
	}
	params := map[string]any{}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &params); err != nil {
			return nil, fmt.Errorf("invalid Account JSON body: %w", err)
		}
	}
	return &model.NormalizedRequest{
		Service: "account",
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func (c *AccountCodec) Encode(_ *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	body, _ := json.Marshal(resp.Data)
	return resp.HTTPStatus, h, body
}

func (c *AccountCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("x-amzn-ErrorType", perr.Code)
	body, _ := json.Marshal(map[string]any{
		"__type":  perr.Code,
		"message": perr.Message,
	})
	return perr.HTTPStatus, h, body
}
