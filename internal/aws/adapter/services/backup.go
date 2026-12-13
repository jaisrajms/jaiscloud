package services

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
)

// BackupCodec handles the AWS Backup REST-JSON API (signing name "backup").
// Operations are addressed by path; there is no X-Amz-Target.
type BackupCodec struct{}

var _ adapter.Codec = (*BackupCodec)(nil)

func (c *BackupCodec) ServiceName() string { return "backup" }

func (c *BackupCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	action, pathParams := backupActionFromRequest(r)
	if action == "" {
		return nil, model.NewProviderError("InvalidParameterValueException",
			fmt.Sprintf("unrecognised AWS Backup request: %s %s", r.Method, r.URL.Path), http.StatusBadRequest)
	}

	params := make(map[string]any, len(pathParams)+4)
	for k, v := range pathParams {
		params[k] = v
	}
	if len(body) > 0 {
		var decoded map[string]any
		if err := json.Unmarshal(body, &decoded); err != nil {
			return nil, model.NewProviderError("InvalidParameterValueException",
				fmt.Sprintf("invalid AWS Backup JSON body: %v", err), http.StatusBadRequest)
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
		Service: "backup",
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func (c *BackupCodec) Encode(_ *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	if resp.Data == nil {
		return resp.HTTPStatus, h, []byte("{}")
	}
	body, _ := json.Marshal(resp.Data)
	return resp.HTTPStatus, h, body
}

func (c *BackupCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "application/json")
	h.Set("x-amzn-ErrorType", perr.Code)
	body, _ := json.Marshal(map[string]any{
		"__type":  perr.Code,
		"message": perr.Message,
	})
	return perr.HTTPStatus, h, body
}

func backupPathPart(s string) string {
	if decoded, err := url.PathUnescape(s); err == nil {
		return decoded
	}
	return s
}

// backupActionFromRequest maps an AWS Backup REST method+path to an action and
// its path parameters.
func backupActionFromRequest(r *http.Request) (string, map[string]string) {
	trimmed := strings.Trim(r.URL.Path, "/")
	if strings.HasPrefix(trimmed, "tags/") {
		arn := backupPathPart(strings.TrimPrefix(trimmed, "tags/"))
		switch r.Method {
		case http.MethodPost:
			return "TagResource", map[string]string{"ResourceArn": arn}
		case http.MethodGet:
			return "ListTags", map[string]string{"ResourceArn": arn}
		}
	}
	if strings.HasPrefix(trimmed, "untag/") && r.Method == http.MethodPost {
		return "UntagResource", map[string]string{"ResourceArn": backupPathPart(strings.TrimPrefix(trimmed, "untag/"))}
	}

	parts := []string{}
	for _, p := range strings.Split(trimmed, "/") {
		if p != "" {
			parts = append(parts, backupPathPart(p))
		}
	}
	m := r.Method

	switch {
	case len(parts) == 1 && parts[0] == "backup-vaults":
		if m == http.MethodGet {
			return "ListBackupVaults", nil
		}
	case len(parts) >= 2 && parts[0] == "backup-vaults":
		name := parts[1]
		if len(parts) == 2 {
			switch m {
			case http.MethodPut:
				return "CreateBackupVault", map[string]string{"BackupVaultName": name}
			case http.MethodGet:
				return "DescribeBackupVault", map[string]string{"BackupVaultName": name}
			case http.MethodDelete:
				return "DeleteBackupVault", map[string]string{"BackupVaultName": name}
			}
		}
		if len(parts) == 3 {
			switch parts[2] {
			case "access-policy":
				switch m {
				case http.MethodPut:
					return "PutBackupVaultAccessPolicy", map[string]string{"BackupVaultName": name}
				case http.MethodGet:
					return "GetBackupVaultAccessPolicy", map[string]string{"BackupVaultName": name}
				case http.MethodDelete:
					return "DeleteBackupVaultAccessPolicy", map[string]string{"BackupVaultName": name}
				}
			case "notification-configuration":
				switch m {
				case http.MethodPut:
					return "PutBackupVaultNotifications", map[string]string{"BackupVaultName": name}
				case http.MethodGet:
					return "GetBackupVaultNotifications", map[string]string{"BackupVaultName": name}
				case http.MethodDelete:
					return "DeleteBackupVaultNotifications", map[string]string{"BackupVaultName": name}
				}
			case "vault-lock":
				switch m {
				case http.MethodPut:
					return "PutBackupVaultLockConfiguration", map[string]string{"BackupVaultName": name}
				case http.MethodDelete:
					return "DeleteBackupVaultLockConfiguration", map[string]string{"BackupVaultName": name}
				}
			}
		}
	case len(parts) >= 2 && parts[0] == "backup" && parts[1] == "plans":
		if len(parts) == 2 {
			switch m {
			case http.MethodPut:
				return "CreateBackupPlan", nil
			case http.MethodGet:
				return "ListBackupPlans", nil
			}
		}
		if len(parts) == 3 {
			id := parts[2]
			switch m {
			case http.MethodGet:
				return "GetBackupPlan", map[string]string{"BackupPlanId": id}
			case http.MethodPost:
				return "UpdateBackupPlan", map[string]string{"BackupPlanId": id}
			case http.MethodDelete:
				return "DeleteBackupPlan", map[string]string{"BackupPlanId": id}
			}
		}
		if len(parts) == 4 && parts[3] == "selections" {
			id := parts[2]
			switch m {
			case http.MethodPut:
				return "CreateBackupSelection", map[string]string{"BackupPlanId": id}
			case http.MethodGet:
				return "ListBackupSelections", map[string]string{"BackupPlanId": id}
			}
		}
		if len(parts) == 5 && parts[3] == "selections" {
			switch m {
			case http.MethodGet:
				return "GetBackupSelection", map[string]string{"BackupPlanId": parts[2], "SelectionId": parts[4]}
			case http.MethodDelete:
				return "DeleteBackupSelection", map[string]string{"BackupPlanId": parts[2], "SelectionId": parts[4]}
			}
		}
	case len(parts) == 2 && parts[0] == "tags":
		switch m {
		case http.MethodPost:
			return "TagResource", map[string]string{"ResourceArn": parts[1]}
		case http.MethodGet:
			return "ListTags", map[string]string{"ResourceArn": parts[1]}
		}
	case len(parts) == 2 && parts[0] == "untag" && m == http.MethodPost:
		return "UntagResource", map[string]string{"ResourceArn": parts[1]}
	case len(parts) == 1 && parts[0] == "account-settings":
		switch m {
		case http.MethodPut:
			return "UpdateRegionSettings", nil
		case http.MethodGet:
			return "DescribeRegionSettings", nil
		}
	case len(parts) == 1 && parts[0] == "global-settings":
		switch m {
		case http.MethodPut:
			return "UpdateGlobalSettings", nil
		case http.MethodGet:
			return "DescribeGlobalSettings", nil
		}
	}
	return "", nil
}
