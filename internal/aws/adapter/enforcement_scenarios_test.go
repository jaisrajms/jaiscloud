package aws

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/aws/arn"
	"jaiscloud/internal/aws/sts"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
)

func iamFormBody(action string, params map[string]string) []byte {
	values := url.Values{}
	values.Set("Action", action)
	if _, ok := params["Version"]; !ok {
		values.Set("Version", "2010-05-08")
	}
	for k, v := range params {
		values.Set(k, v)
	}
	return []byte(values.Encode())
}

func executeIAMForm(t *testing.T, h *enforcementHarness, key, secret string, action string, params map[string]string) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
	t.Helper()
	body := iamFormBody(action, params)
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	nr, codec, pe := h.execute(t, req, body)
	return nr, codec, pe
}

func deniedFor(t *testing.T, pe *model.ProviderError, action string) {
	t.Helper()
	if pe == nil {
		t.Fatalf("expected denial naming %s, got allow", action)
	}
	if pe.Message != "" && !strings.Contains(pe.Message, action) {
		t.Fatalf("denial message %q does not name %s", pe.Message, action)
	}
}

func runIAMAction(t *testing.T, h *enforcementHarness, nr *model.NormalizedRequest, action string, params map[string]any) *model.ProviderResponse {
	t.Helper()
	if nr == nil {
		t.Fatalf("nil normalized request for %s", action)
	}
	if params != nil {
		nr.Params = params
	}
	if nr.AccountID == "" {
		nr.AccountID = "000000000000"
	}
	if nr.Region == "" {
		nr.Region = "us-east-1"
	}
	if nr.ResourceID == nil {
		nr.ResourceID = arn.ResourceID("us-east-1", nr.AccountID)
	}
	resp, err := h.iam.Routes()["IAM."+action](context.Background(), nr)
	if err != nil {
		t.Fatalf("IAM.%s: %v", action, err)
	}
	return resp
}

func TestEnforcementPermissionsBoundaryConditionScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)

	createBoundary := func(name string) string {
		created := h.iamCall(t, "CreatePolicy", map[string]any{
			"PolicyName":     name,
			"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`,
		})
		return created["Policy"].(map[string]any)["Arn"].(string)
	}
	boundary := createBoundary("boundary-main")
	other := createBoundary("boundary-other")
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

	_, key, secret := h.createUser(t, "delegated-admin")
	h.putUserPolicy(t, "delegated-admin", "bounded-actions", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[
		"iam:CreateRole","iam:CreateUser","iam:PutRolePermissionsBoundary","iam:PutUserPermissionsBoundary",
		"iam:AttachRolePolicy","iam:PutUserPolicy"],"Resource":"*",
		"Condition":{"StringEquals":{"iam:PermissionsBoundary":"`+boundary+`"}}}]}`)

	// CreateRole with no boundary, a different boundary, and the named boundary.
	if _, _, pe := executeIAMForm(t, h, key, secret, "CreateRole", map[string]string{
		"RoleName": "role-missing", "AssumeRolePolicyDocument": trust,
	}); pe == nil {
		t.Fatal("CreateRole without PermissionsBoundary should be denied")
	} else {
		deniedFor(t, pe, "iam:CreateRole")
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "CreateRole", map[string]string{
		"RoleName": "role-other", "AssumeRolePolicyDocument": trust, "PermissionsBoundary": other,
	}); pe == nil {
		t.Fatal("CreateRole with wrong PermissionsBoundary should be denied")
	} else {
		deniedFor(t, pe, "iam:CreateRole")
	}
	nr, _, pe := executeIAMForm(t, h, key, secret, "CreateRole", map[string]string{
		"RoleName": "role-bounded", "AssumeRolePolicyDocument": trust, "PermissionsBoundary": boundary,
	})
	if pe != nil {
		t.Fatalf("CreateRole with matching boundary denied: %+v", pe)
	}
	runIAMAction(t, h, nr, "CreateRole", nil)

	// CreateUser and PutUserPermissionsBoundary use the request member.
	if _, _, pe := executeIAMForm(t, h, key, secret, "CreateUser", map[string]string{"UserName": "user-missing"}); pe == nil {
		t.Fatal("CreateUser without boundary should be denied")
	} else {
		deniedFor(t, pe, "iam:CreateUser")
	}
	nr, _, pe = executeIAMForm(t, h, key, secret, "CreateUser", map[string]string{
		"UserName": "user-bounded", "PermissionsBoundary": boundary,
	})
	if pe != nil {
		t.Fatalf("CreateUser with matching boundary denied: %+v", pe)
	}
	runIAMAction(t, h, nr, "CreateUser", nil)
	if _, _, pe := executeIAMForm(t, h, key, secret, "PutUserPermissionsBoundary", map[string]string{
		"UserName": "user-bounded", "PermissionsBoundary": other,
	}); pe == nil {
		t.Fatal("PutUserPermissionsBoundary with wrong boundary should be denied")
	} else {
		deniedFor(t, pe, "iam:PutUserPermissionsBoundary")
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "PutUserPermissionsBoundary", map[string]string{
		"UserName": "user-bounded", "PermissionsBoundary": boundary,
	}); pe != nil {
		t.Fatalf("PutUserPermissionsBoundary with matching boundary denied: %+v", pe)
	}

	// Actions on an existing bounded role or user read the stored boundary.
	h.iamCall(t, "CreateRole", map[string]any{
		"RoleName": "role-open", "AssumeRolePolicyDocument": trust,
	})
	targetPolicy := h.iamCall(t, "CreatePolicy", map[string]any{
		"PolicyName":     "attach-target",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`,
	})["Policy"].(map[string]any)["Arn"].(string)
	if _, _, pe := executeIAMForm(t, h, key, secret, "AttachRolePolicy", map[string]string{
		"RoleName": "role-open", "PolicyArn": targetPolicy,
	}); pe == nil {
		t.Fatal("AttachRolePolicy on role without boundary should be denied")
	} else {
		deniedFor(t, pe, "iam:AttachRolePolicy")
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "AttachRolePolicy", map[string]string{
		"RoleName": "role-bounded", "PolicyArn": targetPolicy,
	}); pe != nil {
		t.Fatalf("AttachRolePolicy on bounded role denied: %+v", pe)
	}

	h.iamCall(t, "CreateUser", map[string]any{"UserName": "user-open"})
	inlineDoc := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	if _, _, pe := executeIAMForm(t, h, key, secret, "PutUserPolicy", map[string]string{
		"UserName": "user-open", "PolicyName": "inline", "PolicyDocument": inlineDoc,
	}); pe == nil {
		t.Fatal("PutUserPolicy on user without boundary should be denied")
	} else {
		deniedFor(t, pe, "iam:PutUserPolicy")
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "PutUserPolicy", map[string]string{
		"UserName": "user-bounded", "PolicyName": "inline", "PolicyDocument": inlineDoc,
	}); pe != nil {
		t.Fatalf("PutUserPolicy on bounded user denied: %+v", pe)
	}
}

func TestEnforcementIAMTagConditionsAndTagOnCreate(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ecs-tasks.amazonaws.com"},"Action":"sts:AssumeRole"}]}`

	_, key, secret := h.createUser(t, "tag-author")

	// Bare, non-contiguous tag indices are read by both the handler and the
	// request condition context.
	h.putUserPolicy(t, "tag-author", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:CreateRole","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/team":"blue"}}},
		{"Effect":"Allow","Action":"iam:TagRole","Resource":"*"}]}`)
	var roleTags string
	{
		body := []byte(url.Values{
			"Action":                   {"CreateRole"},
			"Version":                  {"2010-05-08"},
			"RoleName":                 {"tag-gap-role"},
			"AssumeRolePolicyDocument": {trust},
			"Tags.2.Key":               {"team"},
			"Tags.2.Value":             {"blue"},
		}.Encode())
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "iam",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
		nr, _, pe := h.execute(t, req, body)
		if pe != nil {
			t.Fatalf("CreateRole with bare gap tag denied: %+v", pe)
		}
		runIAMAction(t, h, nr, "CreateRole", nil)
		tags := h.iamCall(t, "ListRoleTags", map[string]any{"RoleName": "tag-gap-role"})
		raw, _ := json.Marshal(tags["Tags"])
		roleTags = string(raw)
		if !strings.Contains(roleTags, `"team"`) || !strings.Contains(roleTags, `"blue"`) {
			t.Fatalf("bare gap tag not stored by handler: %s", roleTags)
		}
	}

	// Missing TagRole permission is refused when tags are supplied.
	h.putUserPolicy(t, "tag-author", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"iam:CreateRole","Resource":"*"}]}`)
	if _, _, pe := executeIAMForm(t, h, key, secret, "CreateRole", map[string]string{
		"RoleName": "tag-needs-tagrole", "AssumeRolePolicyDocument": trust,
		"Tags.member.1.Key": "team", "Tags.member.1.Value": "blue",
	}); pe == nil {
		t.Fatal("CreateRole with tags without TagRole should be denied")
	} else {
		deniedFor(t, pe, "iam:TagRole")
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "CreateRole", map[string]string{
		"RoleName": "plain-role", "AssumeRolePolicyDocument": trust,
	}); pe != nil {
		t.Fatalf("CreateRole without tags denied without TagRole: %+v", pe)
	}

	// Tags split across the two query spellings are one request tag set.
	h.putUserPolicy(t, "tag-author", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["iam:CreateRole","iam:TagRole"],"Resource":"*"},
		{"Effect":"Deny","Action":"iam:CreateRole","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/team":"blue","aws:RequestTag/env":"prod"}}}]}`)
	body := []byte(url.Values{
		"Action":                   {"CreateRole"},
		"Version":                  {"2010-05-08"},
		"RoleName":                 {"split-tag-role"},
		"AssumeRolePolicyDocument": {trust},
		"Tags.member.1.Key":        {"team"},
		"Tags.member.1.Value":      {"blue"},
		"Tags.2.Key":               {"env"},
		"Tags.2.Value":             {"prod"},
	}.Encode())
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, body); pe == nil {
		t.Fatal("split-spelling tags did not meet the deny condition")
	} else {
		deniedFor(t, pe, "iam:CreateRole")
	}
	if _, err := h.iam.Routes()["IAM.GetRole"](context.Background(), iamTestNR("000000000000", "GetRole", map[string]any{"RoleName": "split-tag-role"})); err == nil {
		t.Fatal("denied split-tag role was created")
	}

	// A whitespace tag key is a real key and is checked by the policy.
	h.putUserPolicy(t, "tag-author", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["iam:CreateRole","iam:TagRole"],"Resource":"*"},
		{"Effect":"Deny","Action":"iam:CreateRole","Resource":"*","Condition":{"StringEquals":{"aws:RequestTag/ ":"blue"}}}]}`)
	body = []byte(url.Values{
		"Action":                   {"CreateRole"},
		"Version":                  {"2010-05-08"},
		"RoleName":                 {"blank-tag-role"},
		"AssumeRolePolicyDocument": {trust},
		"Tags.member.1.Key":        {" "},
		"Tags.member.1.Value":      {"blue"},
	}.Encode())
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "iam",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, body); pe == nil {
		t.Fatal("whitespace tag key did not meet the deny condition")
	} else {
		deniedFor(t, pe, "iam:CreateRole")
	}
}

func TestEnforcementS3ConditionalAndTagSemantics(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	h.s3CreateBucket(t, "000000000000", "s3cond")
	h.s3PutObjectDirect(t, "000000000000", "s3cond", "etag.txt", map[string]any{"_tagging": "env=a"})
	h.s3PutObjectDirect(t, "000000000000", "s3cond", "tagged", map[string]any{"_tagging": "env=a"})

	_, deleteKey, deleteSecret := h.newS3User(t, "s3-delete-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::s3cond/*"}]}`)
	doS3 := func(method, target string, body []byte, key, secret string, headers map[string]string) *model.ProviderError {
		req := h.signedRequest(t, method, target, body, key, secret, "s3", headers, nil)
		_, _, pe := h.execute(t, req, body)
		return pe
	}

	// Conditional delete with an ETag requires GetObject; "*" and abort do not.
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/etag.txt", nil, deleteKey, deleteSecret,
		map[string]string{"If-Match": `"etag-1"`}); pe == nil {
		t.Fatal("ETag conditioned delete without GetObject allowed")
	} else {
		deniedFor(t, pe, "s3:GetObject")
	}
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/etag.txt?x-id=DeleteObject", nil, deleteKey, deleteSecret,
		map[string]string{"If-Match": `"etag-1"`}); pe == nil {
		t.Fatal("ETag conditioned delete with x-id query allowed")
	} else {
		deniedFor(t, pe, "s3:GetObject")
	}
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/etag.txt", nil, deleteKey, deleteSecret,
		map[string]string{"If-Match": "*"}); pe != nil {
		t.Fatalf("If-Match * delete denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-delete-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:DeleteObject","s3:AbortMultipartUpload"],"Resource":"arn:aws:s3:::s3cond/*"}]}`)
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/mpu?uploadId=u1", nil, deleteKey, deleteSecret,
		map[string]string{"If-Match": `"etag-1"`}); pe != nil {
		t.Fatalf("AbortMultipartUpload with If-Match should not require GetObject: %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-delete-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:DeleteObject","s3:GetObject"],"Resource":"arn:aws:s3:::s3cond/*"}]}`)
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/etag.txt", nil, deleteKey, deleteSecret,
		map[string]string{"If-Match": `"etag-1"`}); pe != nil {
		t.Fatalf("ETag conditioned delete with GetObject denied: %+v", pe)
	}

	// Conditional write needs GetObject evaluated without the existing tags.
	_, writeKey, writeSecret := h.newS3User(t, "s3-conditional-writer", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::s3cond/*"},
		{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::s3cond/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"a"}}}]}`)
	if pe := doS3(http.MethodPut, "http://localhost:4566/s3cond/tagged", []byte("new"), writeKey, writeSecret,
		map[string]string{"If-Match": `"etag-1"`, "X-Amz-Tagging": "env=a"}); pe == nil {
		t.Fatal("conditional write satisfied by tag-conditioned GetObject allow")
	} else {
		deniedFor(t, pe, "s3:GetObject")
	}
	h.setS3UserPolicy(t, "s3-conditional-writer", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging","s3:GetObject"],"Resource":"arn:aws:s3:::s3cond/*"}]}`)
	if pe := doS3(http.MethodPut, "http://localhost:4566/s3cond/tagged", []byte("new"), writeKey, writeSecret,
		map[string]string{"If-Match": `"etag-1"`, "X-Amz-Tagging": "env=a"}); pe != nil {
		t.Fatalf("conditional write with prefix-scoped GetObject denied: %+v", pe)
	}
	if pe := doS3(http.MethodPut, "http://localhost:4566/s3cond/new", []byte("new"), writeKey, writeSecret,
		map[string]string{"If-None-Match": "*", "X-Amz-Tagging": "env=a"}); pe != nil {
		t.Fatalf("If-None-Match write required GetObject: %+v", pe)
	}

	// DeleteObject is not given existing object tags.
	_, tagKey, tagSecret := h.newS3User(t, "s3-tag-delete", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::s3cond/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"a"}}}]}`)
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/tagged", nil, tagKey, tagSecret, nil); pe == nil {
		t.Fatal("tag-conditioned delete of matching object allowed")
	} else {
		deniedFor(t, pe, "s3:DeleteObject")
	}
	h.setS3UserPolicy(t, "s3-tag-delete", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::s3cond/*"},
		{"Effect":"Deny","Action":"s3:DeleteObject","Resource":"arn:aws:s3:::s3cond/*","Condition":{"StringNotEquals":{"s3:ExistingObjectTag/env":"a"},"Null":{"s3:ExistingObjectTag/env":"false"}}}]}`)
	if pe := doS3(http.MethodDelete, "http://localhost:4566/s3cond/tagged", nil, tagKey, tagSecret, nil); pe != nil {
		t.Fatalf("delete with foreign-tag deny condition was denied: %+v", pe)
	}

	// PutObject cannot be gated on the existing object's tags.
	_, putTagKey, putTagSecret := h.newS3User(t, "s3-tag-put", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::s3cond/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"a"}}}]}`)
	if pe := doS3(http.MethodPut, "http://localhost:4566/s3cond/tagged", []byte("new"), putTagKey, putTagSecret,
		map[string]string{"X-Amz-Tagging": "env=a"}); pe == nil {
		t.Fatal("ExistingObjectTag condition granted PutObject")
	} else {
		deniedFor(t, pe, "s3:PutObject")
	}

	// Query-string tags are checked with the header taking precedence.
	_, tagKeysKey, tagKeysSecret := h.newS3User(t, "s3-tag-keys", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:PutObjectTagging"],"Resource":"arn:aws:s3:::s3cond/*","Condition":{"ForAllValues:StringEquals":{"s3:RequestObjectTagKeys":["Team"]}}}]}`)
	queryTagging := func(query string, headers map[string]string) *model.ProviderError {
		target := "http://localhost:4566/s3cond/tag-input"
		if query != "" {
			target += "?x-amz-tagging=" + url.QueryEscape(query)
		}
		return doS3(http.MethodPut, target, []byte("body"), tagKeysKey, tagKeysSecret, headers)
	}
	if pe := queryTagging("Team=payments", map[string]string{"X-Amz-Tagging": "Team=payments"}); pe != nil {
		t.Fatalf("allowed header tag denied: %+v", pe)
	}
	if pe := queryTagging("Team=payments", map[string]string{"X-Amz-Tagging": "Admin=true"}); pe == nil {
		t.Fatal("header tag override did not decide request tags")
	}
	if pe := queryTagging("Admin=true", nil); pe == nil {
		t.Fatal("forbidden query tag key allowed")
	}
	if pe := queryTagging("Team=payments", nil); pe != nil {
		t.Fatalf("allowed query tag denied: %+v", pe)
	}

	// Bucket tag conditions gate bucket operations.
	ctx := context.Background()
	if _, err := h.objectP.PutBucketTagging(ctx, &model.NormalizedRequest{
		Service: "s3", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "s3cond", "_body": []byte(`<Tagging><TagSet><Tag><Key>owner</Key><Value>platform</Value></Tag></TagSet></Tagging>`)},
	}); err != nil {
		t.Fatal(err)
	}
	_, listKey, listSecret := h.newS3User(t, "s3-bucket-tag", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::s3cond","Condition":{"StringEquals":{"s3:BucketTag/owner":"platform"}}}]}`)
	if pe := doS3(http.MethodGet, "http://localhost:4566/s3cond?list-type=2", nil, listKey, listSecret, nil); pe != nil {
		t.Fatalf("matching BucketTag list denied: %+v", pe)
	}
	h.setS3UserPolicy(t, "s3-bucket-tag", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::s3cond","Condition":{"StringEquals":{"s3:BucketTag/owner":"other"}}}]}`)
	if pe := doS3(http.MethodGet, "http://localhost:4566/s3cond?list-type=2", nil, listKey, listSecret, nil); pe == nil {
		t.Fatal("mismatched BucketTag list allowed")
	}
}

func TestEnforcementS3VersionedObjectTagSemantics(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	h.s3CreateBucket(t, "000000000000", "s3ver")
	if _, err := h.objectP.PutBucketVersioning(ctx, &model.NormalizedRequest{
		Service: "s3", AccountID: "000000000000", Region: "us-east-1",
		Params: map[string]any{"_bucket": "s3ver", "_body": []byte(`<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>`)},
	}); err != nil {
		t.Fatal(err)
	}
	putVersion := func(tagging string) string {
		resp, err := h.objectP.PutObject(ctx, &model.NormalizedRequest{
			Service: "s3", AccountID: "000000000000", Region: "us-east-1",
			Params: map[string]any{"_bucket": "s3ver", "_key": "k", "_body": []byte("x"), "_tagging": tagging},
		})
		if err != nil {
			t.Fatal(err)
		}
		return resp.Data["_version_id"].(string)
	}
	oldVersion := putVersion("env=b")
	newVersion := putVersion("env=a")

	_, key, secret := h.newS3User(t, "s3-version-reader", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject","s3:GetObjectVersion"],"Resource":"arn:aws:s3:::s3ver/*","Condition":{"StringEquals":{"s3:ExistingObjectTag/env":"a"}}}]}`)
	get := func(target string) *model.ProviderError {
		req := h.signedRequest(t, http.MethodGet, target, nil, key, secret, "s3", nil, nil)
		_, _, pe := h.execute(t, req, nil)
		return pe
	}
	if pe := get("http://localhost:4566/s3ver/k"); pe != nil {
		t.Fatalf("current allowed version denied: %+v", pe)
	}
	if pe := get("http://localhost:4566/s3ver/k?versionId=" + url.QueryEscape(newVersion)); pe != nil {
		t.Fatalf("named allowed version denied: %+v", pe)
	}
	if pe := get("http://localhost:4566/s3ver/k?versionId=" + url.QueryEscape(oldVersion)); pe == nil {
		t.Fatal("older version with foreign tag allowed")
	}
}

func TestEnforcementSTSResourceSessionAndTagScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"sts:AssumeRole"}]}`

	role1 := h.iamCall(t, "CreateRole", map[string]any{"RoleName": "assume-one", "AssumeRolePolicyDocument": trust})["Role"].(map[string]any)["Arn"].(string)
	role2 := h.iamCall(t, "CreateRole", map[string]any{"RoleName": "assume-two", "AssumeRolePolicyDocument": trust})["Role"].(map[string]any)["Arn"].(string)

	_, key, secret := h.createUser(t, "sts-caller")
	h.putUserPolicy(t, "sts-caller", "assume-one", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"`+role1+`"}]}`)
	stsForm := func(serviceAction string, params map[string]string) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
		body := iamFormBody(serviceAction, params)
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "sts",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
		return h.execute(t, req, body)
	}
	if _, _, pe := stsForm("AssumeRole", map[string]string{"RoleArn": role1, "RoleSessionName": "ok"}); pe != nil {
		t.Fatalf("allowed AssumeRole role denied: %+v", pe)
	}
	if _, _, pe := stsForm("AssumeRole", map[string]string{"RoleArn": role2, "RoleSessionName": "no"}); pe == nil {
		t.Fatal("AssumeRole on unnamed role allowed")
	} else {
		deniedFor(t, pe, "sts:AssumeRole")
	}
	h.putUserPolicy(t, "sts-caller", "federation", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:GetFederationToken","Resource":"arn:aws:sts::000000000000:federated-user/fed-a"}]}`)
	if _, _, pe := stsForm("GetFederationToken", map[string]string{"Name": "fed-a"}); pe != nil {
		t.Fatalf("named GetFederationToken denied: %+v", pe)
	}
	if _, _, pe := stsForm("GetFederationToken", map[string]string{"Name": "fed-b"}); pe == nil {
		t.Fatal("unlisted GetFederationToken name allowed")
	} else {
		deniedFor(t, pe, "sts:GetFederationToken")
	}

	// Role tags are iam:ResourceTag keys on the AssumeRole target.
	if _, err := h.iam.Routes()["IAM.TagRole"](context.Background(), iamTestNR("000000000000", "TagRole", map[string]any{
		"RoleName": "assume-one", "Tags": []any{map[string]any{"Key": "Project", "Value": "Alpha"}},
	})); err != nil {
		t.Fatal(err)
	}
	_, taggedKey, taggedSecret := h.createUser(t, "sts-tag-caller")
	h.putUserPolicy(t, "sts-tag-caller", "tagged-assume", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"*","Condition":{"StringEquals":{"iam:ResourceTag/Project":"Alpha"}}}]}`)
	body := iamFormBody("AssumeRole", map[string]string{"RoleArn": role1, "RoleSessionName": "tagged"})
	req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, taggedKey, taggedSecret, "sts",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, body); pe != nil {
		t.Fatalf("AssumeRole on role with matching tag denied: %+v", pe)
	}
	body = iamFormBody("AssumeRole", map[string]string{"RoleArn": role2, "RoleSessionName": "tagged"})
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, taggedKey, taggedSecret, "sts",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, req, body); pe == nil {
		t.Fatal("AssumeRole on untagged role met tag condition")
	} else {
		deniedFor(t, pe, "sts:AssumeRole")
	}

	// Role session aws:PrincipalArn is the role ARN with its path.
	role := h.iamCall(t, "CreateRole", map[string]any{
		"RoleName": "path-role", "Path": "/team/", "AssumeRolePolicyDocument": trust,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)
	sessionARN := "arn:aws:sts::000000000000:assumed-role/path-role/deploy"
	h.iamCall(t, "PutRolePolicy", map[string]any{
		"RoleName": "path-role", "PolicyName": "principal-arn",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":"iam:ListUsers","Resource":"*","Condition":{"ArnEquals":{"aws:PrincipalArn":"` + roleARN + `"}}},
			{"Effect":"Allow","Action":"iam:ListGroups","Resource":"*"},
			{"Effect":"Deny","Action":"iam:ListGroups","Resource":"*","Condition":{"ArnEquals":{"aws:PrincipalArn":"` + roleARN + `"}}},
			{"Effect":"Allow","Action":"iam:ListRoles","Resource":"*","Condition":{"ArnEquals":{"aws:PrincipalArn":"` + sessionARN + `"}}}]}`,
	})
	const roleSessKey = "ASIAROLESESSION00001"
	const roleSessToken = "role-session-token"
	const roleSessSecret = "role-session-secret"
	if err := h.sessions.StoreSession(roleSessKey, sts.SessionConfig{
		Account: "000000000000", RoleName: "path-role", RoleSessionName: "deploy",
		RoleArn: roleARN, SecretAccessKey: roleSessSecret, SessionToken: roleSessToken,
		Expiration: h.now.Add(time.Hour), SessionKind: "assumed-role",
	}); err != nil {
		t.Fatal(err)
	}
	roleSessIAM := func(action string) *model.ProviderError {
		body := iamFormBody(action, nil)
		headers := map[string]string{"Content-Type": "application/x-www-form-urlencoded", "X-Amz-Security-Token": roleSessToken}
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, roleSessKey, roleSessSecret, "iam",
			headers, []string{"content-length", "content-type", "x-amz-security-token"})
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	if pe := roleSessIAM("ListUsers"); pe != nil {
		t.Fatalf("role session PrincipalArn role condition denied: %+v", pe)
	}
	if pe := roleSessIAM("ListGroups"); pe == nil || !strings.Contains(pe.Message, "iam:ListGroups") {
		t.Fatalf("role session deny on role ARN did not fire: %+v", pe)
	}
	if pe := roleSessIAM("ListRoles"); pe == nil {
		t.Fatal("role session matched session ARN as aws:PrincipalArn")
	}

	// STS session policy intersects role permissions on S3 operations.
	h.s3CreateBucket(t, "000000000000", "sess-bucket")
	_, rolePolicyResp := h.iam.Routes()["IAM.PutRolePolicy"](context.Background(), iamTestNR("000000000000", "PutRolePolicy", map[string]any{
		"RoleName": "path-role", "PolicyName": "s3-broad",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`,
	}))
	if rolePolicyResp == nil {
		// PutRolePolicy returns an empty provider response on success.
	}
	const sessKey = "ASIASESSIONPOLICY0001"
	const sessToken = "session-policy-token"
	const sessSecret = "session-policy-secret"
	if err := h.sessions.StoreSession(sessKey, sts.SessionConfig{
		Account: "000000000000", RoleName: "path-role", RoleSessionName: "policy",
		RoleArn: roleARN, SecretAccessKey: sessSecret, SessionToken: sessToken,
		Expiration: h.now.Add(time.Hour), SessionKind: "assumed-role",
		Policy: `{"Version":"2012-10-17","Statement":[
			{"Effect":"Allow","Action":["s3:PutObject","s3:ListBucket"],"Resource":["arn:aws:s3:::sess-bucket","arn:aws:s3:::sess-bucket/*"]},
			{"Effect":"Deny","Action":"s3:*","Resource":"arn:aws:s3:::sess-bucket/blocked/*"}]}`,
	}); err != nil {
		t.Fatal(err)
	}
	sessionS3 := func(method, target string, body []byte) *model.ProviderError {
		headers := map[string]string{"X-Amz-Security-Token": sessToken}
		req := h.signedRequest(t, method, target, body, sessKey, sessSecret, "s3", headers, []string{"x-amz-security-token"})
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	if pe := sessionS3(http.MethodPut, "http://localhost:4566/sess-bucket/allowed/obj.txt", []byte("x")); pe != nil {
		t.Fatalf("session policy allowed path denied: %+v", pe)
	}
	if pe := sessionS3(http.MethodPut, "http://localhost:4566/sess-bucket/blocked/obj.txt", []byte("x")); pe == nil {
		t.Fatal("session policy explicit deny on blocked prefix did not fire")
	} else {
		deniedFor(t, pe, "s3:PutObject")
	}

	// GetSessionToken uses the issuing IAM user's current tags.
	_, tokenKey, _ := h.createUser(t, "tagged-token-user")
	h.putUserPolicy(t, "tagged-token-user", "tag-list", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:ListUsers","Resource":"*","Condition":{"StringEquals":{"aws:PrincipalTag/Team":"platform"}}}]}`)
	if _, err := h.iam.Routes()["IAM.TagUser"](context.Background(), iamTestNR("000000000000", "TagUser", map[string]any{
		"UserName": "tagged-token-user", "Tags": []any{map[string]any{"Key": "Team", "Value": "platform"}},
	})); err != nil {
		t.Fatal(err)
	}
	stsP := sts.New(h.sessions)
	stsP.SetCallerResolver(h.resolver)
	tokenResp, err := stsP.Routes()["STS.GetSessionToken"](context.Background(), &model.NormalizedRequest{
		Service: "sts", AccountID: "000000000000", Region: "us-east-1", AccessKey: tokenKey,
		Params: map[string]any{"DurationSeconds": float64(900)},
	})
	if err != nil {
		t.Fatalf("GetSessionToken: %v", err)
	}
	creds := tokenResp.Data["Credentials"].(map[string]any)
	sessKeyID := creds["AccessKeyId"].(string)
	sessSecretKey := creds["SecretAccessKey"].(string)
	sessTokenValue := creds["SessionToken"].(string)
	listWithSession := func() *model.ProviderError {
		body := iamFormBody("ListUsers", nil)
		headers := map[string]string{"Content-Type": "application/x-www-form-urlencoded", "X-Amz-Security-Token": sessTokenValue}
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, sessKeyID, sessSecretKey, "iam",
			headers, []string{"content-length", "content-type", "x-amz-security-token"})
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	if pe := listWithSession(); pe != nil {
		t.Fatalf("session token did not inherit user principal tag: %+v", pe)
	}
	if _, err := h.iam.Routes()["IAM.UntagUser"](context.Background(), iamTestNR("000000000000", "UntagUser", map[string]any{
		"UserName": "tagged-token-user", "TagKeys": []any{"Team"},
	})); err != nil {
		t.Fatal(err)
	}
	if pe := listWithSession(); pe == nil {
		t.Fatal("session token kept a removed user tag")
	}

	// AssumeRole inherits target role tags as session principal tags.
	_, roleTagCallerKey, _ := h.createUser(t, "role-tag-caller")
	h.putUserPolicy(t, "role-tag-caller", "assume", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["sts:AssumeRole","iam:ListUsers"],"Resource":"*"}]}`)
	roleTagRole := h.iamCall(t, "CreateRole", map[string]any{
		"RoleName": "tagged-role", "AssumeRolePolicyDocument": trust,
	})["Role"].(map[string]any)
	roleTagRoleARN := roleTagRole["Arn"].(string)
	h.iamCall(t, "PutRolePolicy", map[string]any{
		"RoleName": "tagged-role", "PolicyName": "tag-list",
		"PolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:ListUsers","Resource":"*","Condition":{"StringEquals":{"aws:PrincipalTag/Team":"platform"}}}]}`,
	})
	if _, err := h.iam.Routes()["IAM.TagRole"](context.Background(), iamTestNR("000000000000", "TagRole", map[string]any{
		"RoleName": "tagged-role", "Tags": []any{map[string]any{"Key": "Team", "Value": "platform"}},
	})); err != nil {
		t.Fatal(err)
	}
	stsP.SetTrustPolicyResolver(h.iam)
	stsP.SetEnforceTrustPolicies(true)
	assumeResp, err := stsP.Routes()["STS.AssumeRole"](context.Background(), &model.NormalizedRequest{
		Service: "sts", AccountID: "000000000000", Region: "us-east-1", AccessKey: roleTagCallerKey,
		Params: map[string]any{"RoleArn": roleTagRoleARN, "RoleSessionName": "tagged"},
	})
	if err != nil {
		t.Fatalf("AssumeRole tagged role: %v", err)
	}
	assumed := assumeResp.Data["Credentials"].(map[string]any)
	assumedBody := iamFormBody("ListUsers", nil)
	assumedHeaders := map[string]string{"Content-Type": "application/x-www-form-urlencoded", "X-Amz-Security-Token": assumed["SessionToken"].(string)}
	req = h.signedRequest(t, http.MethodPost, "http://localhost:4566/", assumedBody, assumed["AccessKeyId"].(string), assumed["SecretAccessKey"].(string), "iam",
		assumedHeaders, []string{"content-length", "content-type", "x-amz-security-token"})
	if _, _, pe := h.execute(t, req, assumedBody); pe != nil {
		t.Fatalf("assumed role did not inherit role principal tag: %+v", pe)
	}
}

func TestEnforcementSTSAssumeRoleTrustRoleTagScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	_, key, _ := h.createUser(t, "trust-caller")
	h.putUserPolicy(t, "trust-caller", "assume", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sts:AssumeRole","Resource":"*"}]}`)

	create := func(name, tagTeam string) string {
		role := h.iamCall(t, "CreateRole", map[string]any{
			"RoleName":                 name,
			"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":"000000000000"},"Action":"sts:AssumeRole","Condition":{"StringEquals":{"aws:ResourceTag/Team":"Blue"}}}]}`,
		})["Role"].(map[string]any)
		if _, err := h.iam.Routes()["IAM.TagRole"](context.Background(), iamTestNR("000000000000", "TagRole", map[string]any{
			"RoleName": name, "Tags": []any{map[string]any{"Key": "Team", "Value": tagTeam}},
		})); err != nil {
			t.Fatal(err)
		}
		return role["Arn"].(string)
	}
	blue := create("blue-role", "Blue")
	red := create("red-role", "Red")

	stsP := sts.New(h.sessions)
	stsP.SetCallerResolver(h.resolver)
	stsP.SetTrustPolicyResolver(h.iam)
	stsP.SetEnforceTrustPolicies(true)
	routes := stsP.Routes()
	assume := func(roleARN string) error {
		_, err := routes["STS.AssumeRole"](context.Background(), &model.NormalizedRequest{
			Service: "sts", AccountID: "000000000000", Region: "us-east-1", AccessKey: key,
			Params: map[string]any{"RoleArn": roleARN, "RoleSessionName": "sess"},
		})
		return err
	}
	if err := assume(blue); err != nil {
		t.Fatalf("trust role tag Blue denied: %v", err)
	}
	if err := assume(red); err == nil {
		t.Fatal("trust role tag Red unexpectedly assumed under Blue condition")
	}
}

func TestEnforcementSecretsBatchTagAndRequiredPermissionsScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	createSecret := func(name, value string, tags map[string]string) string {
		params := map[string]any{"Name": name, "SecretString": value}
		if len(tags) > 0 {
			var list []any
			for k, v := range tags {
				list = append(list, map[string]any{"Key": k, "Value": v})
			}
			params["Tags"] = list
		}
		resp, err := h.secretP.Routes()["Secret.CreateSecret"](ctx, &model.NormalizedRequest{
			Service: "secretsmanager", AccountID: "000000000000", Region: "us-east-1",
			Params: params, ResourceID: arn.ResourceID("us-east-1", "000000000000"),
		})
		if err != nil {
			t.Fatalf("CreateSecret %s: %v", name, err)
		}
		return resp.Data["ARN"].(string)
	}
	prod := createSecret("batch-prod", "p", map[string]string{"Environment": "prod"})
	dev := createSecret("batch-dev", "d", map[string]string{"Environment": "dev"})

	secretJSON := func(key, secret, target string, payload any) (*model.NormalizedRequest, adapter.Codec, *model.ProviderError) {
		body, _ := json.Marshal(payload)
		headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": target}
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "secretsmanager",
			headers, []string{"content-length", "content-type", "x-amz-target"})
		return h.execute(t, req, body)
	}
	runSecret := func(nr *model.NormalizedRequest, action string) map[string]any {
		if nr.AccountID == "" {
			nr.AccountID = "000000000000"
		}
		if nr.Region == "" {
			nr.Region = "us-east-1"
		}
		if nr.ResourceID == nil {
			nr.ResourceID = arn.ResourceID("us-east-1", nr.AccountID)
		}
		if nr.Clock == nil {
			nr.Clock = clock.FixedClock{T: h.now}
		}
		resp, err := h.secretP.Routes()["Secret."+action](ctx, nr)
		if err != nil {
			t.Fatalf("Secret.%s: %v", action, err)
		}
		return resp.Data
	}

	// Batch read checks each secret with its own tags and returns partial results.
	_, tagReaderKey, tagReaderSecret := h.createUser(t, "secret-tag-reader")
	h.putUserPolicy(t, "secret-tag-reader", "tagged-batch", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":["secretsmanager:BatchGetSecretValue","secretsmanager:ListSecrets"],"Resource":"*"},
		{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/Environment":"prod"}}}]}`)
	nr, _, pe := secretJSON(tagReaderKey, tagReaderSecret, "secretsmanager.BatchGetSecretValue", map[string]any{
		"SecretIdList": []string{prod, dev},
	})
	if pe != nil {
		t.Fatalf("BatchGetSecretValue by ids denied: %+v", pe)
	}
	data := runSecret(nr, "BatchGetSecretValue")
	values := data["SecretValues"].([]map[string]any)
	errs := data["Errors"].([]map[string]any)
	if len(values) != 1 || values[0]["ARN"] != prod {
		t.Fatalf("SecretValues = %#v", values)
	}
	if len(errs) != 1 || errs[0]["SecretId"] != dev || errs[0]["ErrorCode"] != "AccessDeniedException" {
		t.Fatalf("Errors = %#v", errs)
	}
	if msg, _ := errs[0]["Message"].(string); !strings.Contains(msg, "secretsmanager:GetSecretValue") {
		t.Fatalf("per-entry denial message = %q", msg)
	}

	nr, _, pe = secretJSON(tagReaderKey, tagReaderSecret, "secretsmanager.BatchGetSecretValue", map[string]any{
		"Filters": []any{map[string]any{"Key": "name", "Values": []string{"batch-"}}},
	})
	if pe != nil {
		t.Fatalf("filtered BatchGetSecretValue denied: %+v", pe)
	}
	filtered := runSecret(nr, "BatchGetSecretValue")
	fvalues := filtered["SecretValues"].([]map[string]any)
	ferrs := filtered["Errors"].([]map[string]any)
	if len(fvalues) != 1 || fvalues[0]["ARN"] != prod || len(ferrs) != 1 || ferrs[0]["SecretId"] != dev {
		t.Fatalf("filtered batch values=%#v errors=%#v", fvalues, ferrs)
	}

	// ValidateResourcePolicy requires ValidateResourcePolicy and PutResourcePolicy.
	_, validateKey, validateSecret := h.createUser(t, "secret-validator")
	h.putUserPolicy(t, "secret-validator", "validate-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"secretsmanager:ValidateResourcePolicy","Resource":"*"}]}`)
	policyDoc := `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"*","Resource":"*"}}`
	if _, _, pe := secretJSON(validateKey, validateSecret, "secretsmanager.ValidateResourcePolicy", map[string]any{
		"SecretId": "batch-prod", "ResourcePolicy": policyDoc,
	}); pe == nil {
		t.Fatal("ValidateResourcePolicy without PutResourcePolicy allowed")
	} else {
		deniedFor(t, pe, "secretsmanager:PutResourcePolicy")
	}
	if _, _, pe := secretJSON(validateKey, validateSecret, "secretsmanager.ValidateResourcePolicy", map[string]any{
		"ResourcePolicy": policyDoc,
	}); pe == nil {
		t.Fatal("ValidateResourcePolicy without secret and PutResourcePolicy allowed")
	} else {
		deniedFor(t, pe, "secretsmanager:PutResourcePolicy")
	}
	h.putUserPolicy(t, "secret-validator", "validate-and-put", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["secretsmanager:ValidateResourcePolicy","secretsmanager:PutResourcePolicy"],"Resource":"*"}]}`)
	if _, _, pe := secretJSON(validateKey, validateSecret, "secretsmanager.ValidateResourcePolicy", map[string]any{
		"SecretId": "batch-prod", "ResourcePolicy": policyDoc,
	}); pe != nil {
		t.Fatalf("ValidateResourcePolicy with both actions denied: %+v", pe)
	}

	// CreateSecret with replica regions requires ReplicateSecretToRegions.
	_, replicaKey, replicaSecret := h.createUser(t, "secret-replicator")
	h.putUserPolicy(t, "secret-replicator", "create-only", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"secretsmanager:CreateSecret","Resource":"*"}]}`)
	if _, _, pe := secretJSON(replicaKey, replicaSecret, "secretsmanager.CreateSecret", map[string]any{
		"Name": "replica-secret", "SecretString": "x",
		"AddReplicaRegions": []any{map[string]any{"Region": "eu-west-1"}},
	}); pe == nil {
		t.Fatal("CreateSecret with replicas without ReplicateSecretToRegions allowed")
	} else {
		deniedFor(t, pe, "secretsmanager:ReplicateSecretToRegions")
	}
	if _, _, pe := secretJSON(replicaKey, replicaSecret, "secretsmanager.CreateSecret", map[string]any{
		"Name": "plain-secret", "SecretString": "x",
	}); pe != nil {
		t.Fatalf("plain CreateSecret required replica permission: %+v", pe)
	}
}

func TestEnforcementSQSMessageMoveTaskAndBatchCompanions(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	dlq := "arn:aws:sqs:us-east-1:000000000000:orders-dlq"
	dest := "arn:aws:sqs:us-east-1:000000000000:orders-dest"

	_, key, secret := h.createUser(t, "move-caller")
	allow := func(statements ...string) {
		doc := `{"Version":"2012-10-17","Statement":[` + strings.Join(statements, ",") + `]}`
		h.putUserPolicy(t, "move-caller", "policy", doc)
	}
	stmt := func(action, resource string) string {
		return `{"Effect":"Allow","Action":"` + action + `","Resource":"` + resource + `"}`
	}
	sqsJSON := func(key, secret, target string, payload any) *model.ProviderError {
		body, _ := json.Marshal(payload)
		headers := map[string]string{"Content-Type": "application/x-amz-json-1.0", "X-Amz-Target": target}
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "sqs",
			headers, []string{"content-length", "content-type", "x-amz-target"})
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	movePayload := map[string]any{"SourceArn": dlq, "DestinationArn": dest}

	allow(stmt("sqs:StartMessageMoveTask", dlq))
	if pe := sqsJSON(key, secret, "AmazonSQS.StartMessageMoveTask", movePayload); pe == nil {
		t.Fatal("StartMessageMoveTask without ReceiveMessage allowed")
	} else {
		deniedFor(t, pe, "sqs:ReceiveMessage")
	}
	allow(
		stmt("sqs:StartMessageMoveTask", dlq),
		stmt("sqs:ReceiveMessage", dlq),
		stmt("sqs:DeleteMessage", dlq),
		stmt("sqs:GetQueueAttributes", dlq),
		stmt("sqs:SendMessage", dest),
	)
	if pe := sqsJSON(key, secret, "AmazonSQS.StartMessageMoveTask", movePayload); pe != nil {
		t.Fatalf("composite message move grant denied: %+v", pe)
	}
	allow(
		stmt("sqs:StartMessageMoveTask", dlq),
		stmt("sqs:ReceiveMessage", dlq),
		stmt("sqs:DeleteMessage", dlq),
		stmt("sqs:GetQueueAttributes", dlq),
		stmt("sqs:StartMessageMoveTask", dest),
	)
	if pe := sqsJSON(key, secret, "AmazonSQS.StartMessageMoveTask", movePayload); pe == nil {
		t.Fatal("destination checked as StartMessageMoveTask instead of SendMessage")
	} else {
		deniedFor(t, pe, "sqs:SendMessage")
	}

	allow(stmt("sqs:ListMessageMoveTasks", dlq))
	if pe := sqsJSON(key, secret, "AmazonSQS.ListMessageMoveTasks", map[string]any{"SourceArn": dlq}); pe == nil {
		t.Fatal("ListMessageMoveTasks without GetQueueAttributes allowed")
	} else {
		deniedFor(t, pe, "sqs:GetQueueAttributes")
	}
	allow(stmt("sqs:ListMessageMoveTasks", dlq), stmt("sqs:GetQueueAttributes", dlq))
	if pe := sqsJSON(key, secret, "AmazonSQS.ListMessageMoveTasks", map[string]any{"SourceArn": dlq}); pe != nil {
		t.Fatalf("ListMessageMoveTasks with attributes denied: %+v", pe)
	}

	// Batch operations authorize as their single-item action.
	_, batchKey, batchSecret := h.createUser(t, "batch-caller")
	h.putUserPolicy(t, "batch-caller", "send", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:SendMessage","Resource":"*"}]}`)
	if pe := sqsJSON(batchKey, batchSecret, "AmazonSQS.SendMessageBatch", map[string]any{
		"QueueUrl": "http://localhost:4566/000000000000/jobs",
		"Entries":  []any{map[string]any{"Id": "one", "MessageBody": "hello"}},
	}); pe != nil {
		t.Fatalf("SendMessageBatch with SendMessage denied: %+v", pe)
	}
	_, batchOnlyKey, batchOnlySecret := h.createUser(t, "batch-only-caller")
	h.putUserPolicy(t, "batch-only-caller", "batch", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sqs:SendMessageBatch","Resource":"*"}]}`)
	if pe := sqsJSON(batchOnlyKey, batchOnlySecret, "AmazonSQS.SendMessageBatch", map[string]any{
		"QueueUrl": "http://localhost:4566/000000000000/jobs",
		"Entries":  []any{map[string]any{"Id": "one", "MessageBody": "hello"}},
	}); pe == nil {
		t.Fatal("policy naming SendMessageBatch granted the operation")
	} else {
		deniedFor(t, pe, "sqs:SendMessage")
	}

	// SNS PublishBatch authorizes as Publish and refuses with AuthorizationError.
	topic := "arn:aws:sns:us-east-1:000000000000:alerts"
	snsQuery := func(key, secret string) *model.ProviderError {
		body := iamFormBody("PublishBatch", map[string]string{
			"Version": "2010-03-31", "TopicArn": topic,
			"PublishBatchRequestEntries.member.1.Id":      "one",
			"PublishBatchRequestEntries.member.1.Message": "hello",
		})
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", body, key, secret, "sns",
			map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	_, pubKey, pubSecret := h.createUser(t, "publish-caller")
	h.putUserPolicy(t, "publish-caller", "publish", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sns:Publish","Resource":"*"}]}`)
	if pe := snsQuery(pubKey, pubSecret); pe != nil {
		t.Fatalf("PublishBatch with Publish denied: %+v", pe)
	}
	_, pubOnlyKey, pubOnlySecret := h.createUser(t, "publish-batch-only")
	h.putUserPolicy(t, "publish-batch-only", "publish-batch", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"sns:PublishBatch","Resource":"*"}]}`)
	if pe := snsQuery(pubOnlyKey, pubOnlySecret); pe == nil {
		t.Fatal("policy naming PublishBatch granted the operation")
	} else {
		deniedFor(t, pe, "sns:Publish")
	}
}

func TestEnforcementCredentialLifecycleScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	_, key, secret := h.createUser(t, "cred-lifecycle")
	h.putUserPolicy(t, "cred-lifecycle", "allow", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"iam:ListUsers","Resource":"*"}]}`)

	if _, _, pe := executeIAMForm(t, h, key, secret, "ListUsers", nil); pe != nil {
		t.Fatalf("active key denied: %+v", pe)
	}
	if _, err := h.iam.Routes()["IAM.UpdateAccessKey"](context.Background(), iamTestNR("000000000000", "UpdateAccessKey", map[string]any{
		"UserName": "cred-lifecycle", "AccessKeyId": key, "Status": "Inactive",
	})); err != nil {
		t.Fatal(err)
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "ListUsers", nil); pe == nil || pe.Code != "InvalidClientTokenId" {
		t.Fatalf("inactive key IAM error = %+v", pe)
	}
	callerBody := iamFormBody("GetCallerIdentity", map[string]string{"Version": "2011-06-15"})
	callerReq := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", callerBody, key, secret, "sts",
		map[string]string{"Content-Type": "application/x-www-form-urlencoded"}, []string{"content-length", "content-type"})
	if _, _, pe := h.execute(t, callerReq, callerBody); pe == nil || pe.Code != "InvalidClientTokenId" {
		t.Fatalf("inactive key GetCallerIdentity error = %+v", pe)
	}
	if _, _, pe := h.execute(t, h.signedRequest(t, http.MethodGet, "http://localhost:4566/", nil, key, secret, "s3", nil, nil), nil); pe == nil || pe.Code != "InvalidAccessKeyId" {
		t.Fatalf("inactive key S3 error = %+v", pe)
	}
	if _, _, pe := h.execute(t, h.signedRequest(t, http.MethodGet, "http://localhost:4566/2015-03-31/functions", nil, key, secret, "lambda",
		map[string]string{"Content-Type": "application/json"}, nil), nil); pe == nil || pe.Code != "UnrecognizedClientException" {
		t.Fatalf("inactive key REST-JSON error = %+v", pe)
	}
	if _, err := h.iam.Routes()["IAM.UpdateAccessKey"](context.Background(), iamTestNR("000000000000", "UpdateAccessKey", map[string]any{
		"UserName": "cred-lifecycle", "AccessKeyId": key, "Status": "Active",
	})); err != nil {
		t.Fatal(err)
	}
	if _, _, pe := executeIAMForm(t, h, key, secret, "ListUsers", nil); pe != nil {
		t.Fatalf("reactivated key denied: %+v", pe)
	}

	// An expired STS session is refused with each protocol's expired-token shape.
	if err := h.sessions.StoreSession("ASIAEXPIREDSCENARIO1", sts.SessionConfig{
		Account: "000000000000", RoleName: "Role", RoleSessionName: "old",
		SecretAccessKey: "expired-secret", SessionToken: "expired-token",
		Expiration: h.now.Add(-time.Minute), SessionKind: "assumed-role",
	}); err != nil {
		t.Fatal(err)
	}
	expiredHeaders := map[string]string{"X-Amz-Security-Token": "expired-token"}
	expiredReq := h.signedRequest(t, http.MethodGet, "http://localhost:4566/", nil, "ASIAEXPIREDSCENARIO1", "expired-secret", "s3",
		expiredHeaders, []string{"x-amz-security-token"})
	if _, _, pe := h.execute(t, expiredReq, nil); pe == nil || pe.Code != "ExpiredToken" || pe.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("expired S3 session error = %+v", pe)
	}

	// An unreadable signature header is an incomplete signature, not an unsigned request.
	body := []byte("Action=ListUsers&Version=2010-05-08")
	unreadable := httptest.NewRequest(http.MethodPost, "http://localhost:4566/", strings.NewReader(string(body)))
	unreadable.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	unreadable.Header.Set("Authorization", "AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc")
	if _, _, pe := h.execute(t, unreadable, body); pe == nil || pe.Code != "IncompleteSignature" || pe.HTTPStatus != http.StatusBadRequest {
		t.Fatalf("unreadable credential error = %+v", pe)
	}
}

func TestEnforcementSecretsSecretIDResolutionScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	ctx := context.Background()
	create := func(region, name string) string {
		resp, err := h.secretP.Routes()["Secret.CreateSecret"](ctx, &model.NormalizedRequest{
			Service: "secretsmanager", AccountID: "000000000000", Region: region,
			Params:     map[string]any{"Name": name, "SecretString": "x"},
			ResourceID: arn.ResourceID(region, "000000000000"),
		})
		if err != nil {
			t.Fatalf("CreateSecret %s: %v", name, err)
		}
		return resp.Data["ARN"].(string)
	}
	eastARN := create("us-east-1", "app/db")
	create("us-east-1", "app/other")
	westARN := create("us-west-2", "west/db")
	partialEast := eastARN[:strings.LastIndex(eastARN, "-")]

	_, key, secret := h.createUser(t, "secret-id-reader")
	h.putUserPolicy(t, "secret-id-reader", "read", `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"secretsmanager:GetSecretValue","Resource":["`+eastARN+`","`+westARN+`"]}]}`)
	get := func(secretID string) *model.ProviderError {
		payload, _ := json.Marshal(map[string]any{"SecretId": secretID})
		headers := map[string]string{"Content-Type": "application/x-amz-json-1.1", "X-Amz-Target": "secretsmanager.GetSecretValue"}
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/", payload, key, secret, "secretsmanager",
			headers, []string{"content-length", "content-type", "x-amz-target"})
		_, _, pe := h.execute(t, req, payload)
		return pe
	}
	for _, id := range []string{"app/db", partialEast, eastARN, westARN} {
		if pe := get(id); pe != nil {
			t.Fatalf("GetSecretValue(%s) denied: %+v", id, pe)
		}
	}
	if pe := get("app/other"); pe == nil {
		t.Fatal("GetSecretValue on unlisted secret allowed")
	} else {
		deniedFor(t, pe, "secretsmanager:GetSecretValue")
	}
}

func TestEnforcementPassRoleScenarios(t *testing.T) {
	h := newEnforcementHarness(t, true, false)
	captureEnforcementLogs(t)
	role := h.iamCall(t, "CreateRole", map[string]any{
		"RoleName":                 "lambda-exec-role",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)
	roleARN := role["Arn"].(string)
	otherRole := h.iamCall(t, "CreateRole", map[string]any{
		"RoleName":                 "other-exec-role",
		"AssumeRolePolicyDocument": `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"lambda.amazonaws.com"},"Action":"sts:AssumeRole"}]}`,
	})["Role"].(map[string]any)["Arn"].(string)

	_, key, secret := h.createUser(t, "passrole-caller")
	createFunction := func(key, secret, roleARN string) *model.ProviderError {
		body, _ := json.Marshal(map[string]any{
			"FunctionName": "passrole-fn", "Runtime": "nodejs20.x", "Handler": "index.handler", "Role": roleARN,
		})
		req := h.signedRequest(t, http.MethodPost, "http://localhost:4566/2015-03-31/functions", body, key, secret, "lambda",
			map[string]string{"Content-Type": "application/json"}, []string{"content-length", "content-type"})
		_, _, pe := h.execute(t, req, body)
		return pe
	}
	h.putUserPolicy(t, "passrole-caller", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"lambda:CreateFunction","Resource":"*"},
		{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"lambda.amazonaws.com"}}}]}`)
	if pe := createFunction(key, secret, roleARN); pe != nil {
		t.Fatalf("PassRole with matching role and passed-to service denied: %+v", pe)
	}
	if pe := createFunction(key, secret, otherRole); pe == nil {
		t.Fatal("PassRole on a different role allowed")
	} else {
		deniedFor(t, pe, "iam:PassRole")
	}
	h.putUserPolicy(t, "passrole-caller", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"lambda:CreateFunction","Resource":"*"},
		{"Effect":"Allow","Action":"iam:PassRole","Resource":"`+roleARN+`","Condition":{"StringEquals":{"iam:PassedToService":"ec2.amazonaws.com"}}}]}`)
	if pe := createFunction(key, secret, roleARN); pe == nil {
		t.Fatal("PassRole with mismatched PassedToService allowed")
	} else {
		deniedFor(t, pe, "iam:PassRole")
	}

	// A role carrying a tag does not satisfy a PassRole grant keyed on that tag.
	if _, err := h.iam.Routes()["IAM.TagRole"](context.Background(), iamTestNR("000000000000", "TagRole", map[string]any{
		"RoleName": "lambda-exec-role", "Tags": []any{map[string]any{"Key": "Project", "Value": "Alpha"}},
	})); err != nil {
		t.Fatal(err)
	}
	h.putUserPolicy(t, "passrole-caller", "policy", `{"Version":"2012-10-17","Statement":[
		{"Effect":"Allow","Action":"lambda:CreateFunction","Resource":"*"},
		{"Effect":"Allow","Action":"iam:PassRole","Resource":"*","Condition":{"StringEquals":{"iam:ResourceTag/Project":"Alpha"}}}]}`)
	if pe := createFunction(key, secret, roleARN); pe == nil {
		t.Fatal("PassRole grant keyed on a role tag was satisfied by the tag")
	} else {
		deniedFor(t, pe, "iam:PassRole")
	}
}
