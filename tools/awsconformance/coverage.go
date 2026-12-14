package main

import (
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
)

// tfResource maps a Terraform AWS resource type to a SigV4 service name.
// Types that share a provider are grouped deliberately (aws_vpc_security_group_*
// is EC2, aws_db_* and aws_rds_* are RDS, aws_cloudwatch_log_* is Logs).
var tfPrefixes = []struct {
	prefix  string
	service string
}{
	{"aws_sqs_", "sqs"},
	{"aws_sns_", "sns"},
	{"aws_iam_", "iam"},
	{"aws_s3_", "s3"},
	{"aws_dynamodb_", "dynamodb"},
	{"aws_kms_", "kms"},
	{"aws_cloudwatch_log_", "logs"},
	{"aws_cloudwatch_", "monitoring"},
	{"aws_sfn_", "states"},
	{"aws_kinesis_", "kinesis"},
	{"aws_db_", "rds"},
	{"aws_rds_", "rds"},
	{"aws_route53_", "route53"},
	{"aws_acmpca_", "acm-pca"},
	{"aws_acm_", "acm"},
	{"aws_athena_", "athena"},
	{"aws_backup_", "backup"},
	{"aws_redshiftdata_", "redshift-data"},
	{"aws_redshiftserverless_", "redshift-serverless"},
	{"aws_redshift_", "redshift"},
	{"aws_vpc_", "ec2"},
	{"aws_subnet", "ec2"},
	{"aws_security_group", "ec2"},
	{"aws_route_table", "ec2"},
	{"aws_ebs_", "ec2"},
	{"aws_region", "ec2"},
	{"aws_ami", "ec2"},
	{"aws_instance", "ec2"},
	{"aws_elasticache_", "elasticache"},
	{"aws_lambda_", "lambda"},
	{"aws_ecs_", "ecs"},
	{"aws_eks_", "eks"},
	{"aws_lb", "elasticloadbalancing"},
	{"aws_alb", "elasticloadbalancing"},
	{"aws_elb", "elasticloadbalancing"},
	{"aws_cloudfront_", "cloudfront"},
	{"aws_firehose_", "firehose"},
	{"aws_glue_", "glue"},
	{"aws_emr_", "emr"},
	{"aws_emrcontainers_", "emr-containers"},
	{"aws_ses_", "email"},
	{"aws_cognito_", "cognito-idp"},
	{"aws_config_", "config"},
	{"aws_resourcegroups_", "resource-groups"},
	{"aws_secretsmanager_", "secretsmanager"},
	{"aws_ssm_", "ssm"},
	{"aws_api_gateway_", "apigateway"},
	{"aws_apigateway_", "apigateway"},
	{"aws_cloudformation_", "cloudformation"},
	{"aws_sts_", "sts"},
	{"aws_account_", "account"},
	{"aws_ecr_", "ecr"},
}

func tfService(resourceType string) string {
	for _, p := range tfPrefixes {
		if strings.HasPrefix(resourceType, p.prefix) {
			return p.service
		}
	}
	return ""
}

var tfResourceRe = regexp.MustCompile(`(?m)^\s*resource\s+"([^"]+)"\s+"([^"]+)"`)

// applyCoverage fills the per-operation test and Terraform coverage columns.
func (r *Repo) applyCoverage() {
	unit := map[string]map[string]bool{} // package dir → identifiers
	for _, pkg := range r.pkgs {
		var b strings.Builder
		for _, rel := range r.testFilesIn(pkg.Dir) {
			data, err := os.ReadFile(rel)
			if err == nil {
				b.Write(data)
				b.WriteByte('\n')
			}
		}
		unit[pkg.Rel] = identifierSet(b.String())
	}

	integration := r.integrationCoverage()

	tf, _ := r.terraformCases()
	for _, op := range r.Operations {
		if set := unit[op.PkgDir]; set != nil && set[op.Action] {
			op.UnitTest = true
		}
		if set := integration[op.Service]; set != nil && set[op.Action] {
			op.IntegrationTest = true
		}
		if types := tf[op.Service]; len(types) > 0 && terraformMatches(op.Action, types) {
			op.Terraform = true
			op.TerraformTypes = types
		}
	}
}

// tfVerbs are the operation prefixes Terraform's resource lifecycle calls.
var tfVerbs = []string{"Create", "Get", "Describe", "List", "Update", "Modify", "Put", "Delete", "Tag", "Untag", "Associate", "Disassociate", "Attach", "Detach", "Authorize", "Revoke", "Enable", "Disable", "Register", "Deregister", "Set"}

// tfGenericWords are structural words in a Terraform resource type that do not
// identify the provider resource itself. They are excluded so
// aws_s3_bucket_lifecycle_configuration matches the bucket operations, not
// every operation whose action happens to contain "configuration".
var tfGenericWords = map[string]bool{
	"configuration": true, "config": true, "policy": true, "attachment": true,
	"association": true, "mapping": true, "rule": true, "rules": true,
	"default": true, "setting": true, "settings": true, "version": true,
	"versioning": true, "lifecycle": true, "encryption": true, "public": true,
	"access": true, "block": true, "logging": true, "notification": true,
	"cors": true, "website": true, "ownership": true, "controls": true,
	"inventory": true, "metrics": true, "analytics": true, "intelligent": true,
	"tiering": true, "object": true, "lock": true, "replication": true,
	"request": true, "payment": true, "accelerate": true, "acl": true,
	"location": true, "id": true, "ids": true, "name": true, "arn": true,
	"service": true, "linked": true, "selection": true, "plan": true,
	"vault": true, "statement": true, "region": true, "resource": true,
}

// terraformMatches reports whether an operation plausibly belongs to one of the
// service's Terraform resource types. It matches the resource-type noun (so
// SNS's aws_sns_topic matches CreateTopic but not CreatePlatformApplication)
// and treats tag/lifecycle operations as covered.
func terraformMatches(action string, types []string) bool {
	na := normalize(action)
	// Terraform's redshiftdata resource is exercised through ExecuteStatement.
	if na == "executestatement" {
		for _, typ := range types {
			if strings.HasSuffix(typ, "_statement") {
				return true
			}
		}
	}
	for _, typ := range types {
		if strings.Contains(typ, "resource_policy") && strings.Contains(na, "resourcepolicy") {
			return true
		}
		if (typ == "aws_region" || typ == "aws_regions") && strings.Contains(na, "region") {
			return true
		}
	}
	verb := false
	for _, p := range tfVerbs {
		if strings.HasPrefix(action, p) {
			verb = true
			break
		}
	}
	if !verb {
		return false
	}
	if strings.Contains(action, "Tag") {
		return true
	}
	for _, typ := range types {
		suffix := strings.TrimPrefix(typ, "aws_")
		for _, word := range strings.Split(suffix, "_") {
			if len(word) < 3 || tfGenericWords[word] {
				continue
			}
			if word == "subscription" {
				if strings.Contains(na, "subscri") {
					return true
				}
				continue
			}
			if strings.Contains(na, word) {
				return true
			}
		}
	}
	return false
}

// testFilesIn returns the *_test.go files in one directory.
func (r *Repo) testFilesIn(dir string) []string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	var out []string
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		out = append(out, filepath.Join(dir, e.Name()))
	}
	return out
}

// sdkService maps the AWS SDK Go v2 service package to a SigV4 service name.
// Using the import list keeps coverage honest: a test that mentions
// "GetObject" but imports the SQS SDK does not count for S3.
var sdkService = map[string]string{
	"sqs":                      "sqs",
	"sns":                      "sns",
	"iam":                      "iam",
	"s3":                       "s3",
	"dynamodb":                 "dynamodb",
	"dynamodbstreams":          "dynamodbstreams",
	"lambda":                   "lambda",
	"kms":                      "kms",
	"ssm":                      "ssm",
	"secretsmanager":           "secretsmanager",
	"eventbridge":              "events",
	"sfn":                      "states",
	"cloudwatchlogs":           "logs",
	"cloudwatch":               "monitoring",
	"ecr":                      "ecr",
	"kinesis":                  "kinesis",
	"ec2":                      "ec2",
	"route53":                  "route53",
	"rds":                      "rds",
	"elasticache":              "elasticache",
	"ecs":                      "ecs",
	"eks":                      "eks",
	"elbv2":                    "elasticloadbalancing",
	"cloudformation":           "cloudformation",
	"emr":                      "emr",
	"emrcontainers":            "emr-containers",
	"glue":                     "glue",
	"athena":                   "athena",
	"backup":                   "backup",
	"acm":                      "acm",
	"acmpca":                   "acm-pca",
	"cognitoidentityprovider":  "cognito-idp",
	"cognitoidentity":          "cognito-identity",
	"cloudfront":               "cloudfront",
	"firehose":                 "firehose",
	"ses":                      "email",
	"sesv2":                    "email",
	"redshift":                 "redshift",
	"redshiftserverless":       "redshift-serverless",
	"redshiftdata":             "redshift-data",
	"config":                   "config",
	"configservice":            "config",
	"elasticloadbalancingv2":   "elasticloadbalancing",
	"apigatewayv2":             "apigateway",
	"resourcegroupstaggingapi": "tagging",
	"resourcegroups":           "resource-groups",
	"sts":                      "sts",
	"apigateway":               "apigateway",
	"account":                  "account",
}

// integrationCoverage returns service → identifiers that appear in a test
// package that imports that service's official SDK package. Imports are
// collected per directory so a shared client helper in one file covers the
// sibling test files that call it.
func (r *Repo) integrationCoverage() map[string]map[string]bool {
	type testFile struct {
		path     string
		data     []byte
		services map[string]bool
	}
	dirs := map[string][]*testFile{}
	_ = filepath.WalkDir(filepath.Join(r.Root, "tests"), func(path string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, "_test.go") {
			return nil
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, path, data, parser.ImportsOnly)
		if err != nil {
			return nil
		}
		services := map[string]bool{}
		for _, imp := range f.Imports {
			p, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				continue
			}
			const prefix = "github.com/aws/aws-sdk-go-v2/service/"
			if !strings.HasPrefix(p, prefix) {
				continue
			}
			pkg := strings.Split(strings.TrimPrefix(p, prefix), "/")[0]
			if svc, ok := sdkService[pkg]; ok {
				services[svc] = true
			}
		}
		// Raw JSON-protocol tests set X-Amz-Target instead of importing an SDK.
		for _, m := range targetPrefixRe.FindAllStringSubmatch(string(data), -1) {
			if svc := r.serviceForTargetPrefix(m[1]); svc != "" {
				services[svc] = true
			}
		}
		dir := filepath.Dir(path)
		dirs[dir] = append(dirs[dir], &testFile{path: path, data: data, services: services})
		return nil
	})
	out := map[string]map[string]bool{}
	for _, files := range dirs {
		services := map[string]bool{}
		for _, f := range files {
			for svc := range f.services {
				services[svc] = true
			}
		}
		if len(services) == 0 {
			continue
		}
		for _, f := range files {
			ids := identifierSet(string(f.data))
			for svc := range services {
				if out[svc] == nil {
					out[svc] = map[string]bool{}
				}
				for id := range ids {
					out[svc][id] = true
				}
			}
		}
	}
	return out
}

var identRe = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)

// targetPrefixRe matches req.Header.Set("X-Amz-Target", "ACMPrivateCA."+action).
var targetPrefixRe = regexp.MustCompile(`X-Amz-Target"[^)]*"([A-Za-z0-9_]+)\.`)

func (r *Repo) serviceForTargetPrefix(prefix string) string {
	for _, s := range r.Services {
		if strings.TrimSuffix(s.TargetPrefix, ".") == prefix {
			return s.SigV4Name
		}
	}
	return ""
}

func identifierSet(s string) map[string]bool {
	out := map[string]bool{}
	for _, m := range identRe.FindAllString(s, -1) {
		out[m] = true
	}
	return out
}

// terraformCases returns service → sorted unique resource types and the total
// number of resource blocks (for the summary).
func (r *Repo) terraformCases() (map[string][]string, int) {
	dir := filepath.Join(r.Root, "tests", "integration", "aws", "terraform")
	byService := map[string]map[string]bool{}
	blocks := 0
	entries, err := os.ReadDir(dir)
	if err != nil {
		return map[string][]string{}, 0
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".tf") {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, e.Name()))
		if err != nil {
			continue
		}
		for _, m := range tfResourceRe.FindAllStringSubmatch(string(data), -1) {
			blocks++
			svc := tfService(m[1])
			if svc == "" {
				continue
			}
			if byService[svc] == nil {
				byService[svc] = map[string]bool{}
			}
			byService[svc][m[1]] = true
		}
	}
	out := map[string][]string{}
	for svc, set := range byService {
		var list []string
		for t := range set {
			list = append(list, t)
		}
		sort.Strings(list)
		out[svc] = list
	}
	return out, blocks
}
