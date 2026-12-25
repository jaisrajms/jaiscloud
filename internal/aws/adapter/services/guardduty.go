package services

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
)

// GuardDutyCodec handles the GuardDuty REST-JSON wire protocol used by the
// malware protection plan and resource tagging APIs.
type GuardDutyCodec struct{}

var _ adapter.Codec = (*GuardDutyCodec)(nil)

func (c *GuardDutyCodec) ServiceName() string { return "guardduty" }

func (c *GuardDutyCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	action, params := guardDutyActionFromRequest(r)
	if action == "" {
		return nil, model.NewProviderError("InvalidRequest",
			fmt.Sprintf("unrecognised GuardDuty request: %s %s", r.Method, r.URL.Path), 400)
	}
	if params == nil {
		params = map[string]any{}
	}
	if len(body) > 0 {
		var bodyParams map[string]any
		if err := json.Unmarshal(body, &bodyParams); err != nil {
			return nil, fmt.Errorf("invalid JSON body: %w", err)
		}
		for k, v := range bodyParams {
			params[k] = v
		}
	}
	for k, vs := range r.URL.Query() {
		if k == "tagKeys" {
			var keys []string
			for _, v := range vs {
				for _, part := range strings.Split(v, ",") {
					if part != "" {
						keys = append(keys, part)
					}
				}
			}
			params[k] = keys
			continue
		}
		if len(vs) > 0 {
			params[k] = vs[0]
		}
	}
	return &model.NormalizedRequest{
		Service: "guardduty",
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func guardDutyActionFromRequest(r *http.Request) (string, map[string]any) {
	path := strings.Trim(r.URL.Path, "/")
	if strings.HasPrefix(path, "tags/") {
		arn := strings.TrimPrefix(path, "tags/")
		params := map[string]any{"resourceArn": arn}
		switch r.Method {
		case http.MethodPost:
			return "TagResource", params
		case http.MethodDelete:
			return "UntagResource", params
		case http.MethodGet:
			return "ListTagsForResource", params
		}
		return "", nil
	}

	segments := strings.Split(path, "/")
	if len(segments) == 0 || segments[0] != "malware-protection-plan" {
		return "", nil
	}
	if len(segments) == 1 {
		switch r.Method {
		case http.MethodPost:
			return "CreateMalwareProtectionPlan", nil
		case http.MethodGet:
			return "ListMalwareProtectionPlans", nil
		}
		return "", nil
	}
	if len(segments) == 2 && segments[1] != "" {
		params := map[string]any{"malwareProtectionPlanId": segments[1]}
		switch r.Method {
		case http.MethodGet:
			return "GetMalwareProtectionPlan", params
		case http.MethodPatch:
			return "UpdateMalwareProtectionPlan", params
		case http.MethodDelete:
			return "DeleteMalwareProtectionPlan", params
		}
	}
	return "", nil
}

func (c *GuardDutyCodec) Encode(_ *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	if resp.Data == nil {
		return resp.HTTPStatus, h, nil
	}
	h.Set("Content-Type", "application/json")
	body, _ := json.Marshal(resp.Data)
	return resp.HTTPStatus, h, body
}

func (c *GuardDutyCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	if perr.Code != "" {
		h.Set("x-amzn-errortype", perr.Code)
	}
	body, _ := json.Marshal(map[string]any{
		"message": perr.Message,
		"type":    perr.Code,
	})
	return perr.HTTPStatus, h, body
}
