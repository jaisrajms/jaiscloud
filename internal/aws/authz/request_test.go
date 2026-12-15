package authz

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/data"
	"jaiscloud/internal/model"
)

func TestMemberExtractionAcrossLocations(t *testing.T) {
	ix := newMemberIndex(Request{
		Service: "sqs",
		Method:  "POST",
		Path:    "/123456789012/from-path",
		Query:   map[string][]string{"QueueName": {"q-from-query"}, "MaxKeys": {"7"}},
		Headers: http.Header{"X-Amz-Target": {"AmazonSQS.SendMessage"}, "If-Match": {"etag"}, "X-Custom-Header": {"h1"}},
		Params:  map[string]any{"Nested": map[string]any{"Value": "nv"}, "List": []any{"a", "b"}},
	})
	if got := ix.valuesFor("QueueName", &data.MemberLocation{In: "querystring", Name: "QueueName"}); len(got) != 1 || got[0] != "q-from-query" {
		t.Errorf("querystring lookup = %v", got)
	}
	if got := ix.valuesFor("IfMatch", &data.MemberLocation{In: "header", Name: "IfMatch"}); len(got) != 1 || got[0] != "etag" {
		t.Errorf("header lookup = %v", got)
	}
	if got := ix.valuesFor("Nested.Value", &data.MemberLocation{In: "body", Name: "Value"}); len(got) != 1 || got[0] != "nv" {
		t.Errorf("nested body lookup = %v", got)
	}
	if got := ix.valuesFor("List[]", &data.MemberLocation{In: "body", Name: "List"}); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Errorf("list body lookup = %v", got)
	}
}

func TestResolveFromRawHTTPRequestJSONAndFormAndPath(t *testing.T) {
	r := testResolver(t)

	// JSON target request decoded through RequestFromNormalized.
	jsonBody := []byte(`{"QueueUrl":"https://sqs.us-east-1.amazonaws.com/123456789012/raw-queue","MessageBody":"hi","Tags":[{"Key":"env","Value":"prod"}]}`)
	raw := httptest.NewRequest("POST", "http://localhost:4566/", strings.NewReader(string(jsonBody)))
	raw.Header.Set("X-Amz-Target", "AmazonSQS.SendMessage")
	raw.Header.Set("Content-Type", "application/x-amz-json-1.0")
	raw.RemoteAddr = "203.0.113.4:1234"
	nr := &model.NormalizedRequest{
		Service: "sqs", Action: "SendMessage", Region: "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"QueueUrl": "https://sqs.us-east-1.amazonaws.com/123456789012/raw-queue"},
		Raw:    raw,
	}
	req := RequestFromNormalized(nr, jsonBody)
	res := r.Resolve(req)
	if !hasPair(res, "sqs:SendMessage", "arn:aws:sqs:us-east-1:123456789012:raw-queue") {
		t.Fatalf("JSON request resolution = %v", actionResourceStrings(res))
	}
	ctx, err := BuildConditionContext(req, ConditionOptions{Action: "sqs:SendMessage"})
	if err != nil {
		t.Fatal(err)
	}
	if got := mustGet(t, ctx, "aws:SourceIp"); got[0] != "203.0.113.4" {
		t.Errorf("source ip = %v", got)
	}

	// Query form body without decoded params: action inferred from body.
	form := []byte("Action=SendMessage&QueueUrl=https%3A%2F%2Fsqs.us-east-1.amazonaws.com%2F123456789012%2Fform-queue&MessageBody=hello")
	rawForm := httptest.NewRequest("POST", "http://localhost:4566/", strings.NewReader(string(form)))
	rawForm.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	reqForm := Request{
		Service: "sqs", Method: "POST", Path: "/", Headers: rawForm.Header, Body: form,
		Region: "us-east-1", AccountID: "123456789012",
	}
	res = r.Resolve(reqForm)
	if res.Operation != "SendMessage" || !hasPair(res, "sqs:SendMessage", "arn:aws:sqs:us-east-1:123456789012:form-queue") {
		t.Fatalf("form request resolution = %+v %v", res.Operation, actionResourceStrings(res))
	}

	// XML body: S3 PutBucketReplication passes ReplicationConfiguration.Role.
	xmlBody := []byte(`<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/repl</Role><Rule><Status>Enabled</Status></Rule></ReplicationConfiguration>`)
	reqXML := Request{
		Service: "s3", Action: "PutBucketReplication", Method: "PUT", Path: "/bucket",
		Query:   map[string][]string{"replication": {""}},
		Headers: http.Header{"Content-Type": {"application/xml"}},
		Body:    xmlBody,
		Region:  "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"_bucket": "bucket"},
	}
	res = r.Resolve(reqXML)
	if !hasPair(res, "s3:PutReplicationConfiguration", "arn:aws:s3:::bucket") {
		t.Fatalf("S3 XML resolution = %v", actionResourceStrings(res))
	}
	members := newMembers(reqXML)
	vals := members.ValuesAny("ReplicationConfiguration.Role")
	if len(vals) != 1 || vals[0] != "arn:aws:iam::123456789012:role/repl" {
		t.Fatalf("XML member values = %v", vals)
	}

	// REST path-only Lambda invoke (no decoded params).
	reqLambda := Request{
		Service: "lambda", Action: "InvokeFunction", Method: "POST",
		Path: "/2015-03-31/functions/path-fn/invocations", Headers: http.Header{},
		Region: "us-east-1", AccountID: "123456789012",
	}
	res = r.Resolve(reqLambda)
	if !hasPair(res, "lambda:InvokeFunction", "arn:aws:lambda:us-east-1:123456789012:function:path-fn") {
		t.Fatalf("lambda path-only resolution = %v", actionResourceStrings(res))
	}

	// Path parameters from REST route matching are exposed to callers.
	if res.MatchedRoute == nil || res.Members.PathParams()["functionname"] != "path-fn" {
		t.Fatalf("matched route/path params = %+v %v", res.MatchedRoute, res.Members.PathParams())
	}
}

func TestPassRoleXMLMemberExtraction(t *testing.T) {
	r := testResolver(t)
	req := Request{
		Service: "s3", Action: "PutBucketReplication", Method: "PUT", Path: "/bucket",
		Query:   map[string][]string{"replication": {""}},
		Headers: http.Header{"Content-Type": {"application/xml"}},
		Body:    []byte(`<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/repl</Role></ReplicationConfiguration>`),
		Region:  "us-east-1", AccountID: "123456789012",
		Params: map[string]any{"_bucket": "bucket"},
	}
	identities := allowPassRoleDocs(t, []string{"arn:aws:iam::123456789012:role/repl"}, "s3.amazonaws.com")
	decision := NewPassRoleAuthorizer(r).Check(context.Background(), PassRoleInput{
		Request:          req,
		Principal:        Principal{Kind: PrincipalUser, AccountID: "123456789012", ARN: "arn:aws:iam::123456789012:user/alice"},
		IdentityPolicies: &identities,
	})
	if !decision.Allowed || len(decision.Checks) != 1 {
		t.Fatalf("S3 XML replication PassRole = %+v", decision)
	}
}

func TestXMLBoundsAndScalarCollection(t *testing.T) {
	// Deeply nested XML is rejected rather than recursed without bound.
	var b strings.Builder
	for i := 0; i < maxXMLDepth+20; i++ {
		b.WriteString("<a>")
	}
	b.WriteString("x")
	for i := 0; i < maxXMLDepth+20; i++ {
		b.WriteString("</a>")
	}
	if v, ok := parseXMLValue([]byte(b.String())); ok || v != nil {
		t.Fatalf("deep XML should be rejected, got ok=%v", ok)
	}

	// Too many nodes are rejected.
	var many strings.Builder
	many.WriteString("<r>")
	for i := 0; i < maxXMLNodes+10; i++ {
		many.WriteString("<a>x</a>")
	}
	many.WriteString("</r>")
	if v, ok := parseXMLValue([]byte(many.String())); ok || v != nil {
		t.Fatalf("huge XML should be rejected, got ok=%v", ok)
	}

	// collectScalars recurses maps/slices and skips unsupported structs instead
	// of rendering fmt.Sprint map/slice syntax.
	vals := collectScalars(nil, map[string]any{
		"a": []any{"x", 2},
		"b": map[string]string{"c": "y"},
		"z": struct{ X int }{1},
	})
	got := strings.Join(vals, ",")
	if strings.Contains(got, "map[") || strings.Contains(got, "[") || strings.Contains(got, "{") {
		t.Fatalf("collectScalars rendered composite value: %q", got)
	}
	for _, want := range []string{"x", "2", "y"} {
		found := false
		for _, v := range vals {
			if v == want {
				found = true
			}
		}
		if !found {
			t.Errorf("collectScalars missing scalar %q in %v", want, vals)
		}
	}
}
