package policy

import (
	"strings"
	"testing"
)

func TestParseDocumentValidShapes(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{
			name: "single statement object",
			raw:  `{"Version":"2012-10-17","Statement":{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}}`,
		},
		{
			name: "statement array with arrays and condition",
			raw: `{"Version":"2012-10-17","Id":"p1","Statement":[{
				"Sid":"AllowRead",
				"Effect":"Allow",
				"Action":["s3:GetObject","s3:ListBucket"],
				"Resource":["arn:aws:s3:::bucket","arn:aws:s3:::bucket/*"],
				"Condition":{"StringEquals":{"aws:PrincipalAccount":["123456789012"]},
					"Bool":{"aws:SecureTransport":true},
					"NumericLessThan":{"s3:max-keys":10}}
			}]}`,
		},
		{
			name: "NotAction NotResource and principal",
			raw: `{"Version":"2012-10-17","Statement":{
				"Sid":"DenyExcept",
				"Effect":"Deny",
				"NotAction":"iam:*",
				"NotResource":"arn:aws:s3:::keep/*",
				"Principal":{"AWS":["123456789012","arn:aws:iam::123456789012:root"],"Service":"s3.amazonaws.com"},
				"Condition":{"Null":{"aws:TokenIssueTime":"true"}}
			}}`,
		},
		{
			name: "NotPrincipal",
			raw: `{"Version":"2012-10-17","Statement":{
				"Sid":"DenyOthers",
				"Effect":"Deny",
				"Action":"s3:*",
				"Resource":"*",
				"NotPrincipal":{"Federated":"cognito-identity.amazonaws.com"}
			}}`,
		},
		{
			name: "wildcard principal and canonical user",
			raw:  `{"Version":"2008-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"*","Resource":"*"},{"Effect":"Allow","Principal":{"CanonicalUser":"79a59df900b949e55d96a1e698fbacedfd6e09d98eacf8f8d5218e7cd47ef2be"},"Action":"s3:GetObject","Resource":"*"}]}`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			doc, err := ParseDocument(tc.raw)
			if err != nil {
				t.Fatalf("ParseDocument: %v", err)
			}
			if len(doc.Statement) == 0 {
				t.Fatalf("expected statements")
			}
		})
	}
}

func TestParseDocumentMalformed(t *testing.T) {
	cases := []struct {
		name    string
		raw     string
		wantSub string
	}{
		{"empty", "   ", "empty"},
		{"invalid json", "{", "policy document"},
		{"trailing data", `{"Statement":[]} {}`, "trailing data"},
		{"top-level array", `[]`, "expected a JSON object"},
		{"unknown top field", `{"Statement":[],"Bogus":1}`, "unknown field"},
		{"bad version", `{"Version":"2020-01-01","Statement":[]}`, "Version"},
		{"version wrong type", `{"Version":2012,"Statement":[]}`, "Version"},
		{"missing statement", `{"Version":"2012-10-17"}`, "missing Statement"},
		{"statement wrong type", `{"Statement":"x"}`, "Statement must be an object or array"},
		{"statement null", `{"Statement":null}`, "Statement"},
		{"unknown statement field", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Foo":"bar"}]}`, "unknown field"},
		{"missing effect", `{"Statement":[{"Action":"*","Resource":"*"}]}`, "missing Effect"},
		{"bad effect", `{"Statement":[{"Effect":"Maybe","Action":"*","Resource":"*"}]}`, "Effect must be"},
		{"neither action", `{"Statement":[{"Effect":"Allow","Resource":"*"}]}`, "must specify Action"},
		{"both action notaction", `{"Statement":[{"Effect":"Allow","Action":"*","NotAction":"s3:*","Resource":"*"}]}`, "both Action and NotAction"},
		{"empty action", `{"Statement":[{"Effect":"Allow","Action":[],"Resource":"*"}]}`, "cannot be empty"},
		{"action non-string", `{"Statement":[{"Effect":"Allow","Action":5,"Resource":"*"}]}`, "string or array"},
		{"action blank", `{"Statement":[{"Effect":"Allow","Action":" ","Resource":"*"}]}`, "cannot be empty"},
		{"both resource notresource", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","NotResource":"arn:aws:s3:::x"}]}`, "both Resource and NotResource"},
		{"resource null", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":null}]}`, "string or array"},
		{"principal empty object", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{}}]}`, "cannot be empty"},
		{"principal null", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":null}]}`, "Principal"},
		{"principal unknown type", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":{"Bogus":"x"}}]}`, "unknown principal type"},
		{"both principal notprincipal", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Principal":"*","NotPrincipal":"*"}]}`, "both Principal and NotPrincipal"},
		{"condition not object", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":"x"}]}`, "Condition must be an object"},
		{"condition empty", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{}}]}`, "Condition cannot be empty"},
		{"condition empty op", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{}}}]}`, "cannot be empty"},
		{"condition null value", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:username":null}}}]}`, "cannot be null"},
		{"condition object value", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:username":{"x":1}}}}]}`, "must be a string, number or boolean"},
		{"condition empty array", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:username":[]}}}]}`, "array cannot be empty"},
		{"condition array object", `{"Statement":[{"Effect":"Allow","Action":"*","Resource":"*","Condition":{"StringEquals":{"aws:username":[{}]}}}]}`, "must be a string, number or boolean"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := ParseDocument(tc.raw)
			if err == nil {
				t.Fatalf("expected error containing %q", tc.wantSub)
			}
			if !strings.Contains(err.Error(), tc.wantSub) {
				t.Fatalf("error %q does not contain %q", err.Error(), tc.wantSub)
			}
		})
	}
}

func TestParsePolicyIdentity(t *testing.T) {
	managed, err := ParsePolicy(
		`{"Version":"2012-10-17","Statement":[]}`,
		PolicyIdentity{Kind: PolicyKindManaged, ARN: "arn:aws:iam::123456789012:policy/read", Name: "read"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if managed.Identity.ID() != "arn:aws:iam::123456789012:policy/read" {
		t.Fatalf("managed ID = %q", managed.Identity.ID())
	}
	inline, err := ParsePolicy(
		`{"Version":"2012-10-17","Statement":[]}`,
		PolicyIdentity{Kind: PolicyKindInline, Name: "inline-1", OwnerType: "role", OwnerName: "app"},
	)
	if err != nil {
		t.Fatal(err)
	}
	if inline.Identity.ID() != "role/app:inline-1" {
		t.Fatalf("inline ID = %q", inline.Identity.ID())
	}
	if !strings.Contains(inline.Identity.Describe(), "inline") {
		t.Fatalf("describe = %q", inline.Identity.Describe())
	}
	if (PolicyIdentity{}).ID() != "" {
		t.Fatalf("empty identity ID = %q", (PolicyIdentity{}).ID())
	}
	if managed.Document.SupportsVariables() != true {
		t.Fatalf("2012-10-17 should support variables")
	}
	if inline.Document.SupportsVariables() != true {
		t.Fatalf("2012-10-17 should support variables")
	}
	old, err := ParseDocument(`{"Version":"2008-10-17","Statement":[]}`)
	if err != nil {
		t.Fatal(err)
	}
	if old.SupportsVariables() {
		t.Fatalf("2008-10-17 should not support variables")
	}
}

func TestParsePolicyKindValidation(t *testing.T) {
	identityWithPrincipal := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"*"}]}`
	identityNoResource := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject"}]}`
	validIdentity := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}`
	trust := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"Service":"ec2.amazonaws.com"},"Action":"sts:AssumeRole"}]}`
	resource := `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}`

	identityKinds := []PolicyKind{PolicyKindManaged, PolicyKindInline, PolicyKindSession, PolicyKindPermissionsBoundary, PolicyKindSCP}
	for _, kind := range identityKinds {
		if _, err := ParsePolicy(identityWithPrincipal, PolicyIdentity{Kind: kind, Name: "p"}); err == nil || !strings.Contains(err.Error(), "cannot specify Principal") {
			t.Fatalf("kind %s with Principal: err=%v", kind, err)
		}
		if _, err := ParsePolicy(identityNoResource, PolicyIdentity{Kind: kind, Name: "p"}); err == nil || !strings.Contains(err.Error(), "require Resource") {
			t.Fatalf("kind %s without Resource: err=%v", kind, err)
		}
		if _, err := ParsePolicy(validIdentity, PolicyIdentity{Kind: kind, Name: "p"}); err != nil {
			t.Fatalf("kind %s valid identity: %v", kind, err)
		}
		if _, err := ParsePolicy(`{"Version":"2012-10-17","Statement":[]}`, PolicyIdentity{Kind: kind, Name: "p"}); err != nil {
			t.Fatalf("kind %s empty statement list: %v", kind, err)
		}
	}
	if _, err := ParsePolicy(trust, PolicyIdentity{Kind: PolicyKindTrust, Name: "trust"}); err != nil {
		t.Fatalf("trust policy must allow Principal without Resource: %v", err)
	}
	if _, err := ParsePolicy(resource, PolicyIdentity{Kind: PolicyKindResource, Name: "resource"}); err != nil {
		t.Fatalf("resource policy must allow Principal: %v", err)
	}
	if _, err := ParsePolicy(identityWithPrincipal, PolicyIdentity{Name: "generic"}); err != nil {
		t.Fatalf("empty kind should keep generic parsing: %v", err)
	}
}
