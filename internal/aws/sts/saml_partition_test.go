package sts

import "testing"

func TestSAMLPartitionAudienceAndRecipientMatrix(t *testing.T) {
	const account = "123456789012"
	provider := func(partition string) string {
		return "arn:" + partition + ":iam::" + account + ":saml-provider/corp"
	}
	type partCase struct {
		partition      string
		audiences      []string
		rejectedAud    []string
		recipients     []string
		rejectedRecips []string
	}
	awsRegion := "us-east-1"
	cases := []partCase{
		{
			partition: "aws",
			audiences: []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices"},
			rejectedAud: []string{"urn:amazon:webservices:govcloud", "https://signin.amazonaws-us-gov.com/saml",
				"https://signin.amazonaws.cn/saml", "https://signin.c2shome.ic.gov/saml", "https://signin.sc2shome.sgov.gov/saml"},
			recipients: []string{
				"https://signin.aws.amazon.com/saml",
				"https://" + awsRegion + ".signin.aws.amazon.com/saml",
				"https://" + awsRegion + ".signin.aws.amazon.com/saml/acs/SAMLSP4SHN3UIS2D558H46",
			},
			rejectedRecips: []string{
				"https://signin.amazonaws-us-gov.com/saml",
				"https://signin.amazonaws.cn/saml",
				"https://signin.c2shome.ic.gov/saml",
				"https://" + awsRegion + ".signin.amazonaws.cn/saml",
			},
		},
		{
			partition: "aws-us-gov",
			audiences: []string{"https://signin.amazonaws-us-gov.com/saml", "urn:amazon:webservices:govcloud"},
			rejectedAud: []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices",
				"https://signin.amazonaws.cn/saml"},
			recipients:     []string{"https://signin.amazonaws-us-gov.com/saml"},
			rejectedRecips: []string{"https://signin.aws.amazon.com/saml", "https://signin.amazonaws.cn/saml"},
		},
		{
			partition:      "aws-cn",
			audiences:      []string{"https://signin.amazonaws.cn/saml"},
			rejectedAud:    []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices", "urn:amazon:webservices:govcloud"},
			recipients:     []string{"https://signin.amazonaws.cn/saml"},
			rejectedRecips: []string{"https://signin.aws.amazon.com/saml", "https://signin.amazonaws-us-gov.com/saml", "https://cn-north-1.signin.amazonaws.cn/saml"},
		},
		{
			partition:      "aws-iso",
			audiences:      []string{"https://signin.c2shome.ic.gov/saml"},
			rejectedAud:    []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices", "https://signin.sc2shome.sgov.gov/saml"},
			recipients:     []string{"https://signin.c2shome.ic.gov/saml"},
			rejectedRecips: []string{"https://signin.aws.amazon.com/saml", "https://signin.sc2shome.sgov.gov/saml"},
		},
		{
			partition:      "aws-iso-b",
			audiences:      []string{"https://signin.sc2shome.sgov.gov/saml"},
			rejectedAud:    []string{"https://signin.c2shome.ic.gov/saml", "https://signin.aws.amazon.com/saml"},
			recipients:     []string{"https://signin.sc2shome.sgov.gov/saml"},
			rejectedRecips: []string{"https://signin.c2shome.ic.gov/saml", "https://signin.aws.amazon.com/saml"},
		},
		{
			partition:      "aws-iso-e",
			audiences:      []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices"},
			rejectedAud:    []string{"https://signin.c2shome.ic.gov/saml", "urn:amazon:webservices:govcloud"},
			recipients:     []string{"https://signin.aws.amazon.com/saml"},
			rejectedRecips: []string{"https://signin.c2shome.ic.gov/saml", "https://signin.amazonaws.cn/saml"},
		},
		{
			partition:      "aws-iso-f",
			audiences:      []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices"},
			rejectedAud:    []string{"https://signin.c2shome.ic.gov/saml", "urn:amazon:webservices:govcloud"},
			recipients:     []string{"https://signin.aws.amazon.com/saml"},
			rejectedRecips: []string{"https://signin.c2shome.ic.gov/saml", "https://signin.amazonaws-us-gov.com/saml"},
		},
		{
			partition:      "aws-eusc",
			audiences:      []string{"urn:amazon:webservices"},
			rejectedAud:    []string{"https://signin.aws.amazon.com/saml", "https://signin.amazonaws-us-gov.com/saml"},
			recipients:     []string{"https://eusc-de-east-1.signin.amazonaws-eusc.eu/saml", "https://eusc-de-east-1.signin.amazonaws-eusc.eu/saml/acs/SAMLSP4SHN3UIS2D558H46"},
			rejectedRecips: []string{"https://signin.aws.amazon.com/saml", "https://us-east-1.signin.amazonaws-eusc.eu/saml", "https://eusc-de-east-1.signin.example.test/saml"},
		},
		{
			partition:      "aws-unknown",
			rejectedAud:    []string{"https://signin.aws.amazon.com/saml", "urn:amazon:webservices", "urn:amazon:webservices:govcloud"},
			rejectedRecips: []string{"https://signin.aws.amazon.com/saml", "https://signin.amazonaws.cn/saml"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.partition, func(t *testing.T) {
			arn := provider(tc.partition)
			for _, a := range tc.audiences {
				if !acceptsSAMLAudience(arn, a) {
					t.Errorf("acceptsSAMLAudience(%s, %q) = false, want true", tc.partition, a)
				}
			}
			for _, a := range tc.rejectedAud {
				if acceptsSAMLAudience(arn, a) {
					t.Errorf("acceptsSAMLAudience(%s, %q) = true, want false", tc.partition, a)
				}
			}
			for _, r := range tc.recipients {
				if !acceptsSAMLRecipient(arn, r) {
					t.Errorf("acceptsSAMLRecipient(%s, %q) = false, want true", tc.partition, r)
				}
			}
			for _, r := range tc.rejectedRecips {
				if acceptsSAMLRecipient(arn, r) {
					t.Errorf("acceptsSAMLRecipient(%s, %q) = true, want false", tc.partition, r)
				}
			}
		})
	}
	if acceptsSAMLAudience("not-an-arn", "urn:amazon:webservices") {
		t.Error("malformed provider ARN must fail closed for audience")
	}
	if acceptsSAMLRecipient("not-an-arn", "https://signin.aws.amazon.com/saml") {
		t.Error("malformed provider ARN must fail closed for recipient")
	}
}
