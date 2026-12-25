package authz

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"os"
	"regexp"
	"strings"
	"testing"

	"jaiscloud/internal/aws/authz/policy"
)

func TestRegisteredAWSServicesHaveAuthzCoverage(t *testing.T) {
	r := testResolver(t)
	raw, err := os.ReadFile("../adapter/services.go")
	if err != nil {
		t.Fatalf("read services.go: %v", err)
	}
	re := regexp.MustCompile(`SigV4Name:\s*"([^"]+)"`)
	matches := re.FindAllStringSubmatch(string(raw), -1)
	if len(matches) < 40 {
		t.Fatalf("parsed only %d registered services from services.go", len(matches))
	}
	checked := 0
	for _, m := range matches {
		svc := m[1]
		ns, ok := r.Data.NamespaceForService(svc)
		if !ok && svc == "lakeformation" {
			ns, ok = "lakeformation", true
			// The two served Lake Formation operations have an explicit
			// built-in mapping and catalog resource.
			for _, op := range []string{"PutDataLakeSettings", "GetDataLakeSettings"} {
				res := r.ResolveAction(svc, op)
				if res.Unmapped {
					t.Errorf("registered service %s op %s is unmapped: %s", svc, op, res.UnmappedReason)
					continue
				}
				if len(res.Actions) != 1 || res.Actions[0].Action != "lakeformation:"+op ||
					!strings.HasPrefix(res.Actions[0].Resource, "arn:aws:lakeformation:") ||
					!strings.HasSuffix(res.Actions[0].Resource, ":catalog") {
					t.Errorf("registered service %s op %s actions = %v", svc, op, actionResourceStrings(res))
				}
			}
		}
		if !ok && svc == "guardduty" {
			ns, ok = "guardduty", true
			for _, op := range []string{
				"CreateMalwareProtectionPlan", "GetMalwareProtectionPlan",
				"UpdateMalwareProtectionPlan", "DeleteMalwareProtectionPlan",
				"ListMalwareProtectionPlans", "TagResource", "UntagResource",
				"ListTagsForResource",
			} {
				res := r.ResolveAction(svc, op)
				if res.Unmapped {
					t.Errorf("registered service %s op %s is unmapped: %s", svc, op, res.UnmappedReason)
					continue
				}
				if len(res.Actions) != 1 || res.Actions[0].Action != "guardduty:"+op {
					t.Errorf("registered service %s op %s actions = %v", svc, op, actionResourceStrings(res))
				}
			}
		}
		if !ok {
			t.Errorf("registered service %s has no authz namespace or explicit unmapped mapping", svc)
			continue
		}
		if ns == "lakeformation" || ns == "guardduty" {
			checked++
			continue
		}
		// Every registered service namespace must expose operations in the
		// generated table (or be explicitly known-unmapped), otherwise the
		// service would silently authorize every request as unmapped.
		hasOps := false
		for key := range r.Data.RequestResources.Operations {
			if strings.HasPrefix(key, ns+":") {
				hasOps = true
				break
			}
		}
		if !hasOps {
			for key := range r.Data.KnownUnmappedOperations() {
				if strings.HasPrefix(key, ns+":") {
					hasOps = true
					break
				}
			}
		}
		if !hasOps {
			t.Errorf("registered service %s (namespace %s) has no mapped or known-unmapped operations", svc, ns)
		}
		checked++
	}
	if checked < 40 {
		t.Fatalf("checked only %d registered services", checked)
	}
}

func TestInventoryOperationsResolveActionPairs(t *testing.T) {
	r := testResolver(t)
	f, err := os.Open("../../../docs/aws/conformance/inventory.csv")
	if err != nil {
		t.Fatalf("open inventory: %v", err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read inventory: %v", err)
	}
	header := rows[0]
	svcIdx, opIdx := -1, -1
	for i, h := range header {
		switch h {
		case "service":
			svcIdx = i
		case "operation":
			opIdx = i
		}
	}
	checked := 0
	for _, row := range rows[1:] {
		if len(row) <= svcIdx || len(row) <= opIdx {
			continue
		}
		service, operation := row[svcIdx], row[opIdx]
		res := r.ResolveAction(service, operation)
		if res.Unmapped && !res.KnownUnmapped {
			t.Errorf("%s:%s unmapped without explicit known-unmapped reason: %s", service, operation, res.UnmappedReason)
			continue
		}
		if res.Unmapped || res.NoAuth || res.Permissionless {
			checked++
			continue
		}
		if len(res.Actions) == 0 {
			t.Errorf("%s:%s resolved no action pairs", service, operation)
		}
		if res.Mapping != nil {
			found := false
			for _, pair := range res.Actions {
				if pair.Action == res.Mapping.Action && pair.Resource != "" {
					found = true
					break
				}
			}
			if !found {
				t.Errorf("%s:%s missing primary action %s in %v", service, operation, res.Mapping.Action, actionResourceStrings(res))
			}
		}
		checked++
	}
	if checked == 0 {
		t.Fatal("checked zero inventory operations")
	}
}

func TestServiceSweepResourceResolution(t *testing.T) {
	r := testResolver(t)
	const (
		region = "us-east-1"
		acct   = "123456789012"
	)
	cases := []struct {
		name    string
		req     Request
		want    []string
		notWant []string
	}{
		// EC2
		{
			name: "ec2 run instances",
			req: Request{Service: "ec2", Action: "RunInstances", Region: region, AccountID: acct,
				Params: map[string]any{
					"ImageId": "ami-12345678", "KeyName": "my-key", "SubnetId": "subnet-abc",
					"SecurityGroupId.1": "sg-111", "InstanceType": "t3.micro",
				}},
			want: []string{
				"ec2:RunInstances -> arn:aws:ec2:us-east-1:123456789012:instance/*",
				"ec2:RunInstances -> arn:aws:ec2:us-east-1::image/ami-12345678",
				"ec2:RunInstances -> arn:aws:ec2:us-east-1:123456789012:key-pair/my-key",
				"ec2:RunInstances -> arn:aws:ec2:us-east-1:123456789012:subnet/subnet-abc",
				"ec2:RunInstances -> arn:aws:ec2:us-east-1:123456789012:security-group/sg-111",
			},
		},
		{
			name: "ec2 create tags resolves resource ids",
			req: Request{Service: "ec2", Action: "CreateTags", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceId.1": "i-1234", "ResourceId.2": "vpc-5678", "Tag.1.Key": "env", "Tag.1.Value": "prod"}},
			want: []string{
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:instance/i-1234",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:vpc/vpc-5678",
			},
		},
		{
			name: "ec2 create security group",
			req: Request{Service: "ec2", Action: "CreateSecurityGroup", Region: region, AccountID: acct,
				Params: map[string]any{"GroupName": "web", "VpcId": "vpc-1"}},
			want: []string{
				"ec2:CreateSecurityGroup -> arn:aws:ec2:us-east-1:123456789012:security-group/*",
				"ec2:CreateSecurityGroup -> arn:aws:ec2:us-east-1:123456789012:vpc/vpc-1",
			},
		},
		// ECS
		{
			name: "ecs create cluster with tags",
			req: Request{Service: "ecs", Action: "CreateCluster", Region: region, AccountID: acct,
				Params: map[string]any{"clusterName": "prod", "tags": []any{map[string]any{"key": "env", "value": "prod"}}}},
			want: []string{
				"ecs:CreateCluster -> arn:aws:ecs:us-east-1:123456789012:cluster/prod",
				"ecs:TagResource -> arn:aws:ecs:us-east-1:123456789012:cluster/prod",
			},
		},
		{
			name: "ecs create service",
			req: Request{Service: "ecs", Action: "CreateService", Region: region, AccountID: acct,
				Params: map[string]any{"cluster": "prod", "serviceName": "web"}},
			want: []string{"ecs:CreateService -> arn:aws:ecs:us-east-1:123456789012:service/prod/web"},
		},
		{
			name: "ecs run task task definition",
			req: Request{Service: "ecs", Action: "RunTask", Region: region, AccountID: acct,
				Params: map[string]any{"cluster": "prod", "taskDefinition": "web:3"}},
			want: []string{"ecs:RunTask -> arn:aws:ecs:us-east-1:123456789012:task-definition/web:3"},
		},
		{
			name: "ecs tag resource arn",
			req: Request{Service: "ecs", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"resourceArn": "arn:aws:ecs:us-east-1:123456789012:service/prod/web", "tags": []any{}}},
			want: []string{"ecs:TagResource -> arn:aws:ecs:us-east-1:123456789012:service/prod/web"},
		},
		{
			name: "ecs stop task",
			req: Request{Service: "ecs", Action: "StopTask", Region: region, AccountID: acct,
				Params: map[string]any{"cluster": "prod", "task": "abc123"}},
			want: []string{"ecs:StopTask -> arn:aws:ecs:us-east-1:123456789012:task/prod/abc123"},
		},
		// EKS
		{
			name: "eks describe cluster",
			req: Request{Service: "eks", Action: "DescribeCluster", Region: region, AccountID: acct,
				Params: map[string]any{"name": "prod"}},
			want: []string{"eks:DescribeCluster -> arn:aws:eks:us-east-1:123456789012:cluster/prod"},
		},
		{
			name: "eks describe nodegroup",
			req: Request{Service: "eks", Action: "DescribeNodegroup", Region: region, AccountID: acct,
				Params: map[string]any{"clusterName": "prod", "nodegroupName": "ng-1"}},
			want: []string{"eks:DescribeNodegroup -> arn:aws:eks:us-east-1:123456789012:nodegroup/prod/ng-1/*"},
		},
		{
			name: "eks describe addon",
			req: Request{Service: "eks", Action: "DescribeAddon", Region: region, AccountID: acct,
				Params: map[string]any{"clusterName": "prod", "addonName": "vpc-cni"}},
			want: []string{"eks:DescribeAddon -> arn:aws:eks:us-east-1:123456789012:addon/prod/vpc-cni/*"},
		},
		// Glue
		{
			name: "glue create table cross account",
			req: Request{Service: "glue", Action: "CreateTable", Region: region, AccountID: acct,
				Params: map[string]any{"CatalogId": "222222222222", "DatabaseName": "analytics", "TableInput": map[string]any{"Name": "events"}}},
			want: []string{
				"glue:CreateTable -> arn:aws:glue:us-east-1:222222222222:catalog",
				"glue:CreateTable -> arn:aws:glue:us-east-1:222222222222:database/analytics",
				"glue:CreateTable -> arn:aws:glue:us-east-1:222222222222:table/analytics/events",
			},
		},
		{
			name: "glue create job",
			req: Request{Service: "glue", Action: "CreateJob", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "etl"}},
			want: []string{"glue:CreateJob -> arn:aws:glue:us-east-1:123456789012:job/etl"},
		},
		{
			name: "glue create crawler wildcard",
			req: Request{Service: "glue", Action: "CreateCrawler", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "crawl"}},
			want: []string{"glue:CreateCrawler -> *"},
		},
		{
			name: "glue get crawler",
			req: Request{Service: "glue", Action: "GetCrawler", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "crawl"}},
			want: []string{"glue:GetCrawler -> arn:aws:glue:us-east-1:123456789012:crawler/crawl"},
		},
		{
			name: "glue tag resource arn",
			req: Request{Service: "glue", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceArn": "arn:aws:glue:us-east-1:123456789012:table/db/t"}},
			want: []string{"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:table/db/t"},
		},
		{
			name: "glue create database with tags",
			req: Request{Service: "glue", Action: "CreateDatabase", Region: region, AccountID: acct,
				Params: map[string]any{"DatabaseInput": map[string]any{"Name": "analytics"}, "Tags": map[string]any{"env": "prod"}}},
			want: []string{
				"glue:CreateDatabase -> arn:aws:glue:us-east-1:123456789012:database/analytics",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:database/analytics",
			},
		},
		// RDS
		{
			name: "rds create instance references",
			req: Request{Service: "rds", Action: "CreateDBInstance", Region: region, AccountID: acct,
				Params: map[string]any{
					"DBInstanceIdentifier": "my-db", "DBClusterIdentifier": "my-cluster",
					"OptionGroupName": "og1", "DBParameterGroupName": "pg1", "DBSubnetGroupName": "sg1",
				}},
			want: []string{
				"rds:CreateDBInstance -> arn:aws:rds:us-east-1:123456789012:db:my-db",
				"rds:CreateDBInstance -> arn:aws:rds:us-east-1:123456789012:cluster:my-cluster",
				"rds:CreateDBInstance -> arn:aws:rds:us-east-1:123456789012:og:og1",
				"rds:CreateDBInstance -> arn:aws:rds:us-east-1:123456789012:pg:pg1",
				"rds:CreateDBInstance -> arn:aws:rds:us-east-1:123456789012:subgrp:sg1",
			},
		},
		{
			name: "rds describe snapshots does not fabricate from filters",
			req: Request{Service: "rds", Action: "DescribeDBSnapshots", Region: region, AccountID: acct,
				Params: map[string]any{"Filters.member.1.Name": "db-instance-id", "Filters.member.1.Values.member.1": "my-db"}},
			want:    []string{"rds:DescribeDBSnapshots -> *"},
			notWant: []string{"rds:DescribeDBSnapshots -> arn:aws:rds:us-east-1:123456789012:snapshot/db-instance-id"},
		},
		{
			name: "rds tag resource arn",
			req: Request{Service: "rds", Action: "ListTagsForResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceName": "arn:aws:rds:us-east-1:123456789012:snapshot:snap1"}},
			want: []string{"rds:ListTagsForResource -> arn:aws:rds:us-east-1:123456789012:snapshot:snap1"},
		},
		{
			name: "rds delete instance final snapshot",
			req: Request{Service: "rds", Action: "DeleteDBInstance", Region: region, AccountID: acct,
				Params: map[string]any{"DBInstanceIdentifier": "my-db", "DBSnapshotIdentifier": "final-snap"}},
			want: []string{
				"rds:DeleteDBInstance -> arn:aws:rds:us-east-1:123456789012:db:my-db",
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:snapshot:final-snap",
			},
		},
		// Redshift / data / serverless
		{
			name: "redshift create cluster",
			req: Request{Service: "redshift", Action: "CreateCluster", Region: region, AccountID: acct,
				Params: map[string]any{"ClusterIdentifier": "rs1"}},
			want: []string{"redshift:CreateCluster -> arn:aws:redshift:us-east-1:123456789012:cluster:rs1"},
		},
		{
			name: "redshift delete cluster final snapshot",
			req: Request{Service: "redshift", Action: "DeleteCluster", Region: region, AccountID: acct,
				Params: map[string]any{"ClusterIdentifier": "rs1", "FinalClusterSnapshotIdentifier": "snap1"}},
			want: []string{
				"redshift:DeleteCluster -> arn:aws:redshift:us-east-1:123456789012:cluster:rs1",
				"redshift:CreateClusterSnapshot -> arn:aws:redshift:us-east-1:123456789012:snapshot:rs1/snap1",
			},
		},
		{
			name: "redshift tags arn",
			req: Request{Service: "redshift", Action: "CreateTags", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceName": "arn:aws:redshift:us-east-1:123456789012:cluster:rs1", "Tag.1.Key": "env", "Tag.1.Value": "prod"}},
			want: []string{"redshift:CreateTags -> arn:aws:redshift:us-east-1:123456789012:cluster:rs1"},
		},
		{
			name: "redshift data execute statement cluster",
			req: Request{Service: "redshift-data", Action: "ExecuteStatement", Region: region, AccountID: acct,
				Params: map[string]any{"ClusterIdentifier": "rs1", "Database": "db", "Sql": "select 1"}},
			want: []string{"redshift-data:ExecuteStatement -> arn:aws:redshift:us-east-1:123456789012:cluster:rs1"},
		},
		{
			name: "redshift data execute statement workgroup",
			req: Request{Service: "redshift-data", Action: "ExecuteStatement", Region: region, AccountID: acct,
				Params: map[string]any{"WorkgroupName": "wg1", "Database": "db", "Sql": "select 1"}},
			want: []string{"redshift-data:ExecuteStatement -> arn:aws:redshift-serverless:us-east-1:123456789012:workgroup/wg1"},
		},
		{
			name: "redshift serverless workgroup",
			req: Request{Service: "redshift-serverless", Action: "CreateWorkgroup", Region: region, AccountID: acct,
				Params: map[string]any{"workgroupName": "wg1", "namespaceName": "ns1"}},
			want: []string{"redshift-serverless:CreateWorkgroup -> arn:aws:redshift-serverless:us-east-1:123456789012:workgroup/wg1"},
		},
		{
			name: "redshift serverless tag arn",
			req: Request{Service: "redshift-serverless", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"resourceArn": "arn:aws:redshift-serverless:us-east-1:123456789012:workgroup/wg1"}},
			want: []string{"redshift-serverless:TagResource -> arn:aws:redshift-serverless:us-east-1:123456789012:workgroup/wg1"},
		},
		// Route53
		{
			name: "route53 get hosted zone",
			req: Request{Service: "route53", Action: "GetHostedZone", Region: region, AccountID: acct,
				Params: map[string]any{"Id": "/hostedzone/Z123"}},
			want: []string{"route53:GetHostedZone -> arn:aws:route53:::hostedzone/Z123"},
		},
		{
			name: "route53 change record sets",
			req: Request{Service: "route53", Action: "ChangeResourceRecordSets", Region: region, AccountID: acct,
				Params: map[string]any{"HostedZoneId": "Z123", "Changes": []any{map[string]any{"Action": "CREATE", "Name": "a.example.com.", "Type": "A"}}}},
			want: []string{"route53:ChangeResourceRecordSets -> arn:aws:route53:::hostedzone/Z123"},
		},
		{
			name: "route53 change tags health check",
			req: Request{Service: "route53", Action: "ChangeTagsForResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceType": "healthcheck", "ResourceId": "hc1"}},
			want: []string{"route53:ChangeTagsForResource -> arn:aws:route53:::healthcheck/hc1"},
		},
		{
			name: "route53 get change",
			req: Request{Service: "route53", Action: "GetChange", Region: region, AccountID: acct,
				Params: map[string]any{"Id": "/change/C123"}},
			want: []string{"route53:GetChange -> arn:aws:route53:::change/C123"},
		},
		// CloudFront
		{
			name: "cloudfront get distribution",
			req: Request{Service: "cloudfront", Action: "GetDistribution", Region: region, AccountID: acct,
				Params: map[string]any{"Id": "E123"}},
			want: []string{"cloudfront:GetDistribution -> arn:aws:cloudfront::123456789012:distribution/E123"},
		},
		{
			name: "cloudfront tag resource",
			req: Request{Service: "cloudfront", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"Resource": "arn:aws:cloudfront::123456789012:distribution/E123"}},
			want: []string{"cloudfront:TagResource -> arn:aws:cloudfront::123456789012:distribution/E123"},
		},
		// API Gateway / execute-api
		{
			name: "apigateway create rest api with tags",
			req: Request{Service: "apigateway", Action: "CreateRestApi", Region: region, AccountID: acct,
				Params: map[string]any{"name": "api", "tags": map[string]any{"env": "prod"}}},
			want: []string{
				"apigateway:POST -> arn:aws:apigateway:us-east-1::/restapis",
				"apigateway:PUT -> arn:aws:apigateway:us-east-1::/restapis",
			},
		},
		{
			name: "apigateway put method",
			req: Request{Service: "apigateway", Action: "PutMethod", Region: region, AccountID: acct,
				Params: map[string]any{"restApiId": "abc", "resourceId": "r1", "httpMethod": "POST"}},
			want: []string{"apigateway:PUT -> arn:aws:apigateway:us-east-1::/restapis/abc/resources/r1/methods/POST"},
		},
		{
			name: "apigateway tag resource method actions use target arn",
			req: Request{Service: "apigateway", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"resourceArn": "arn:aws:apigateway:us-east-1::/restapis/abc"}},
			want: []string{
				"apigateway:PUT -> arn:aws:apigateway:us-east-1::/restapis/abc",
				"apigateway:POST -> arn:aws:apigateway:us-east-1::/restapis/abc",
				"apigateway:PATCH -> arn:aws:apigateway:us-east-1::/restapis/abc",
			},
			notWant: []string{
				"apigateway:PUT -> arn:aws:apigateway:us-east-1::/tags/arn%3Aaws%3Aapigateway%3Aus-east-1%3A%3A%2Frestapis%2Fabc",
			},
		},
		{
			name: "apigateway untag resource method actions use target arn",
			req: Request{Service: "apigateway", Action: "UntagResource", Region: region, AccountID: acct,
				Params: map[string]any{"resourceArn": "arn:aws:apigateway:us-east-1::/restapis/abc", "tagKeys": "env"}},
			want: []string{
				"apigateway:DELETE -> arn:aws:apigateway:us-east-1::/restapis/abc",
				"apigateway:PATCH -> arn:aws:apigateway:us-east-1::/restapis/abc",
			},
		},
		{
			name: "apigateway create stage with tags",
			req: Request{Service: "apigateway", Action: "CreateStage", Region: region, AccountID: acct,
				Params: map[string]any{"restApiId": "abc", "stageName": "prod", "tags": map[string]any{"env": "prod"}}},
			want: []string{
				"apigateway:POST -> arn:aws:apigateway:us-east-1::/restapis/abc/stages",
				"apigateway:PUT -> arn:aws:apigateway:us-east-1::/restapis/abc/stages",
			},
		},
		{
			name: "execute api invoke",
			req: Request{Service: "execute-api", Action: "Invoke", Region: region, AccountID: acct,
				Params: map[string]any{"_apiId": "abc123", "_stageName": "prod", "_httpMethod": "GET", "_resourcePath": "/items"}},
			want: []string{"execute-api:Invoke -> arn:aws:execute-api:us-east-1:123456789012:abc123/prod/GET/items"},
		},
		// Cognito
		{
			name: "cognito idp describe user pool",
			req: Request{Service: "cognito-idp", Action: "DescribeUserPool", Region: region, AccountID: acct,
				Params: map[string]any{"UserPoolId": "us-east-1_abc"}},
			want: []string{"cognito-idp:DescribeUserPool -> arn:aws:cognito-idp:us-east-1:123456789012:userpool/us-east-1_abc"},
		},
		{
			name: "cognito identity describe pool",
			req: Request{Service: "cognito-identity", Action: "DescribeIdentityPool", Region: region, AccountID: acct,
				Params: map[string]any{"IdentityPoolId": "us-east-1:1111-2222"}},
			want: []string{"cognito-identity:DescribeIdentityPool -> arn:aws:cognito-identity:us-east-1:123456789012:identitypool/us-east-1:1111-2222"},
		},
		// SES
		{
			name: "ses send email",
			req: Request{Service: "email", Action: "SendEmail", Region: region, AccountID: acct,
				Params: map[string]any{"Source": "sender@example.com", "ConfigurationSetName": "cs1"}},
			want: []string{
				"ses:SendEmail -> arn:aws:ses:us-east-1:123456789012:identity/sender@example.com",
				"ses:SendEmail -> arn:aws:ses:us-east-1:123456789012:configuration-set/cs1",
			},
		},
		// ECR
		{
			name: "ecr create repository with tags",
			req: Request{Service: "ecr", Action: "CreateRepository", Region: region, AccountID: acct,
				Params: map[string]any{"repositoryName": "app", "tags": []any{map[string]any{"Key": "env", "Value": "prod"}}}},
			want: []string{
				"ecr:CreateRepository -> arn:aws:ecr:us-east-1:123456789012:repository/app",
				"ecr:TagResource -> arn:aws:ecr:us-east-1:123456789012:repository/app",
			},
		},
		{
			name: "ecr get authorization token wildcard",
			req: Request{Service: "ecr", Action: "GetAuthorizationToken", Region: region, AccountID: acct,
				Params: map[string]any{}},
			want: []string{"ecr:GetAuthorizationToken -> *"},
		},
		{
			name: "ecr tag repository arn",
			req: Request{Service: "ecr", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"resourceArn": "arn:aws:ecr:us-east-1:123456789012:repository/app", "tags": []any{}}},
			want: []string{"ecr:TagResource -> arn:aws:ecr:us-east-1:123456789012:repository/app"},
		},
		// ElastiCache
		{
			name: "elasticache create cache cluster",
			req: Request{Service: "elasticache", Action: "CreateCacheCluster", Region: region, AccountID: acct,
				Params: map[string]any{"CacheClusterId": "cc1", "CacheSubnetGroupName": "sg1", "CacheParameterGroupName": "pg1"}},
			want: []string{
				"elasticache:CreateCacheCluster -> arn:aws:elasticache:us-east-1:123456789012:cluster:cc1",
				"elasticache:CreateCacheCluster -> arn:aws:elasticache:us-east-1:123456789012:subnetgroup:sg1",
				"elasticache:CreateCacheCluster -> arn:aws:elasticache:us-east-1:123456789012:parametergroup:pg1",
			},
		},
		{
			name: "elasticache tags arn",
			req: Request{Service: "elasticache", Action: "AddTagsToResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceName": "arn:aws:elasticache:us-east-1:123456789012:cluster:cc1"}},
			want: []string{"elasticache:AddTagsToResource -> arn:aws:elasticache:us-east-1:123456789012:cluster:cc1"},
		},
		// EMR / EMR Containers
		{
			name: "emr describe cluster",
			req: Request{Service: "emr", Action: "DescribeCluster", Region: region, AccountID: acct,
				Params: map[string]any{"ClusterId": "j-1"}},
			want: []string{"elasticmapreduce:DescribeCluster -> arn:aws:elasticmapreduce:us-east-1:123456789012:cluster/j-1"},
		},
		{
			name: "emr terminate job flows",
			req: Request{Service: "emr", Action: "TerminateJobFlows", Region: region, AccountID: acct,
				Params: map[string]any{"JobFlowIds.1": "j-2"}},
			want: []string{"elasticmapreduce:TerminateJobFlows -> arn:aws:elasticmapreduce:us-east-1:123456789012:cluster/j-2"},
		},
		{
			name: "emr containers describe virtual cluster",
			req: Request{Service: "emr-containers", Action: "DescribeVirtualCluster", Region: region, AccountID: acct,
				Params: map[string]any{"id": "vc1"}},
			want: []string{"emr-containers:DescribeVirtualCluster -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1"},
		},
		{
			name: "emr containers start job run targets template and job run",
			req: Request{Service: "emr-containers", Action: "StartJobRun", Region: region, AccountID: acct,
				Params: map[string]any{"virtualClusterId": "vc1", "jobTemplateId": "jt1", "tags": map[string]any{"env": "prod"}}},
			want: []string{
				"emr-containers:StartJobRun -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1",
				"emr-containers:DescribeJobTemplate -> arn:aws:emr-containers:us-east-1:123456789012:/jobtemplates/jt1",
				"emr-containers:TagResource -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1/jobruns/*",
			},
			notWant: []string{
				"emr-containers:StartJobRun -> arn:aws:emr-containers:us-east-1:123456789012:/jobtemplates/jt1",
				"emr-containers:DescribeJobTemplate -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1",
				"emr-containers:TagResource -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1",
			},
		},
		{
			name: "emr containers create managed endpoint tags endpoint",
			req: Request{Service: "emr-containers", Action: "CreateManagedEndpoint", Region: region, AccountID: acct,
				Params: map[string]any{"virtualClusterId": "vc1", "name": "ep", "tags": map[string]any{"env": "prod"}}},
			want: []string{
				"emr-containers:CreateManagedEndpoint -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1",
				"emr-containers:TagResource -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1/endpoints/*",
			},
			notWant: []string{
				"emr-containers:TagResource -> arn:aws:emr-containers:us-east-1:123456789012:/virtualclusters/vc1",
			},
		},
		// Firehose
		{
			name: "firehose put record",
			req: Request{Service: "firehose", Action: "PutRecord", Region: region, AccountID: acct,
				Params: map[string]any{"DeliveryStreamName": "stream1"}},
			want: []string{"firehose:PutRecord -> arn:aws:firehose:us-east-1:123456789012:deliverystream/stream1"},
		},
		{
			name: "firehose create with tags",
			req: Request{Service: "firehose", Action: "CreateDeliveryStream", Region: region, AccountID: acct,
				Params: map[string]any{"DeliveryStreamName": "stream1", "Tags": []any{map[string]any{"Key": "env", "Value": "prod"}}}},
			want: []string{
				"firehose:CreateDeliveryStream -> arn:aws:firehose:us-east-1:123456789012:deliverystream/stream1",
				"firehose:TagDeliveryStream -> arn:aws:firehose:us-east-1:123456789012:deliverystream/stream1",
			},
		},
		// Athena
		{
			name: "athena start query",
			req: Request{Service: "athena", Action: "StartQueryExecution", Region: region, AccountID: acct,
				Params: map[string]any{"QueryString": "select 1", "WorkGroup": "wg1"}},
			want: []string{"athena:StartQueryExecution -> arn:aws:athena:us-east-1:123456789012:workgroup/wg1"},
		},
		{
			name: "athena data catalog",
			req: Request{Service: "athena", Action: "GetDataCatalog", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "dp"}},
			want: []string{"athena:GetDataCatalog -> arn:aws:athena:us-east-1:123456789012:datacatalog/dp"},
		},
		{
			name: "athena tag workgroup",
			req: Request{Service: "athena", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceARN": "arn:aws:athena:us-east-1:123456789012:workgroup/wg1"}},
			want: []string{"athena:TagResource -> arn:aws:athena:us-east-1:123456789012:workgroup/wg1"},
		},
		// Backup
		{
			name: "backup describe vault",
			req: Request{Service: "backup", Action: "DescribeBackupVault", Region: region, AccountID: acct,
				Params: map[string]any{"BackupVaultName": "vault1"}},
			want: []string{"backup:DescribeBackupVault -> arn:aws:backup:us-east-1:123456789012:backup-vault:vault1"},
		},
		{
			name: "backup create plan",
			req: Request{Service: "backup", Action: "CreateBackupPlan", Region: region, AccountID: acct,
				Params: map[string]any{"BackupPlan": map[string]any{"BackupPlanName": "plan1"}, "BackupPlanTags": map[string]any{"env": "prod"}}},
			want: []string{
				"backup:CreateBackupPlan -> arn:aws:backup:us-east-1:123456789012:backup-plan:*",
				"backup:TagResource -> arn:aws:backup:us-east-1:123456789012:backup-plan:*",
			},
		},
		{
			name: "backup tag resource arn",
			req: Request{Service: "backup", Action: "TagResource", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceArn": "arn:aws:backup:us-east-1:123456789012:backup-vault:vault1"}},
			want: []string{"backup:TagResource -> arn:aws:backup:us-east-1:123456789012:backup-vault:vault1"},
		},
		// Config
		{
			name: "config put rule",
			req: Request{Service: "config", Action: "PutConfigRule", Region: region, AccountID: acct,
				Params: map[string]any{"ConfigRule": map[string]any{"ConfigRuleName": "rule1"}}},
			want: []string{"config:PutConfigRule -> arn:aws:config:us-east-1:123456789012:config-rule/config-rule-rule1"},
		},
		{
			name: "config delete rule",
			req: Request{Service: "config", Action: "DeleteConfigRule", Region: region, AccountID: acct,
				Params: map[string]any{"ConfigRuleName": "rule1"}},
			want: []string{"config:DeleteConfigRule -> arn:aws:config:us-east-1:123456789012:config-rule/config-rule-rule1"},
		},
		// Resource Groups / Tagging
		{
			name: "resource groups create wildcard",
			req: Request{Service: "resource-groups", Action: "CreateGroup", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "grp1"}},
			want: []string{"resource-groups:CreateGroup -> *"},
		},
		{
			name: "resource groups get",
			req: Request{Service: "resource-groups", Action: "GetGroup", Region: region, AccountID: acct,
				Params: map[string]any{"Group": "grp1"}},
			want: []string{"resource-groups:GetGroup -> arn:aws:resource-groups:us-east-1:123456789012:group/grp1"},
		},
		{
			name: "resource groups tag arn",
			req: Request{Service: "resource-groups", Action: "Tag", Region: region, AccountID: acct,
				Params: map[string]any{"Arn": "arn:aws:resource-groups:us-east-1:123456789012:group/grp1"}},
			want: []string{"resource-groups:Tag -> arn:aws:resource-groups:us-east-1:123456789012:group/grp1"},
		},
		{
			name: "tagging tag resources",
			req: Request{Service: "tagging", Action: "TagResources", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceARNList": []any{"arn:aws:ec2:us-east-1:123456789012:instance/i-1"}, "Tags": map[string]any{"env": "prod"}}},
			want: []string{"tag:TagResources -> arn:aws:ec2:us-east-1:123456789012:instance/i-1"},
		},
		{
			name: "tagging get resources wildcard",
			req:  Request{Service: "tagging", Action: "GetResources", Region: region, AccountID: acct, Params: map[string]any{}},
			want: []string{"tag:GetResources -> *"},
		},
		// ACM / ACM PCA
		{
			name: "acm request certificate wildcard",
			req: Request{Service: "acm", Action: "RequestCertificate", Region: region, AccountID: acct,
				Params: map[string]any{"DomainName": "example.com"}},
			want: []string{"acm:RequestCertificate -> *"},
		},
		{
			name: "acm describe certificate",
			req: Request{Service: "acm", Action: "DescribeCertificate", Region: region, AccountID: acct,
				Params: map[string]any{"CertificateArn": "arn:aws:acm:us-east-1:123456789012:certificate/abc"}},
			want: []string{"acm:DescribeCertificate -> arn:aws:acm:us-east-1:123456789012:certificate/abc"},
		},
		{
			name: "acm pca create with tags",
			req: Request{Service: "acm-pca", Action: "CreateCertificateAuthority", Region: region, AccountID: acct,
				Params: map[string]any{"Tags": []any{map[string]any{"Key": "env", "Value": "prod"}}}},
			want: []string{
				"acm-pca:CreateCertificateAuthority -> *",
				"acm-pca:TagCertificateAuthority -> arn:aws:acm-pca:us-east-1:123456789012:certificate-authority/*",
			},
		},
		{
			name: "acm pca describe ca",
			req: Request{Service: "acm-pca", Action: "DescribeCertificateAuthority", Region: region, AccountID: acct,
				Params: map[string]any{"CertificateAuthorityArn": "arn:aws:acm-pca:us-east-1:123456789012:certificate-authority/abc"}},
			want: []string{"acm-pca:DescribeCertificateAuthority -> arn:aws:acm-pca:us-east-1:123456789012:certificate-authority/abc"},
		},
		// ELBv2
		{
			name: "elbv2 create load balancer",
			req: Request{Service: "elasticloadbalancing", Action: "CreateLoadBalancer", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "lb1"}},
			want: []string{"elasticloadbalancing:CreateLoadBalancer -> arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/lb1/*"},
		},
		{
			name: "elbv2 add tags",
			req: Request{Service: "elasticloadbalancing", Action: "AddTags", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceArns.member.1": "arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/lb1/abc", "Tags.member.1.Key": "env", "Tags.member.1.Value": "prod"}},
			want: []string{"elasticloadbalancing:AddTags -> arn:aws:elasticloadbalancing:us-east-1:123456789012:loadbalancer/app/lb1/abc"},
		},
		// Lake Formation
		{
			name: "lakeformation put settings",
			req: Request{Service: "lakeformation", Action: "PutDataLakeSettings", Region: region, AccountID: acct,
				Params: map[string]any{"DataLakeSettings": map[string]any{}}},
			want: []string{"lakeformation:PutDataLakeSettings -> arn:aws:lakeformation:us-east-1:123456789012:catalog"},
		},
		// CloudFormation
		{
			name: "cloudformation create stack",
			req: Request{Service: "cloudformation", Action: "CreateStack", Region: region, AccountID: acct,
				Params: map[string]any{"StackName": "stack1"}},
			want: []string{"cloudformation:CreateStack -> arn:aws:cloudformation:us-east-1:123456789012:stack/stack1/*"},
		},
		{
			name: "ec2 run instances tag specifications per resource type",
			req: Request{Service: "ec2", Action: "RunInstances", Region: region, AccountID: acct,
				Params: map[string]any{
					"ImageId": "ami-1", "SubnetId": "subnet-1",
					"TagSpecification.1.ResourceType": "instance", "TagSpecification.1.Tag.1.Key": "role", "TagSpecification.1.Tag.1.Value": "web",
					"TagSpecification.2.ResourceType": "volume", "TagSpecification.2.Tag.1.Key": "role", "TagSpecification.2.Tag.1.Value": "web",
					"TagSpecification.3.ResourceType": "network-interface", "TagSpecification.3.Tag.1.Key": "role", "TagSpecification.3.Tag.1.Value": "web",
				}},
			want: []string{
				"ec2:RunInstances -> arn:aws:ec2:us-east-1:123456789012:instance/*",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:instance/*",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:volume/*",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:network-interface/*",
			},
			notWant: []string{
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:subnet/subnet-1",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:key-pair/*",
			},
		},
		{
			name: "ec2 tgw id prefixes",
			req: Request{Service: "ec2", Action: "CreateTags", Region: region, AccountID: acct,
				Params: map[string]any{"ResourceId.1": "tgw-attach-1", "ResourceId.2": "tgw-rtb-1", "ResourceId.3": "tgw-1"}},
			want: []string{
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:transit-gateway-attachment/tgw-attach-1",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:transit-gateway-route-table/tgw-rtb-1",
				"ec2:CreateTags -> arn:aws:ec2:us-east-1:123456789012:transit-gateway/tgw-1",
			},
		},
		{
			name: "rds delete instance final snapshot companion only",
			req: Request{Service: "rds", Action: "DeleteDBInstance", Region: region, AccountID: acct,
				Params: map[string]any{"DBInstanceIdentifier": "my-db", "DBSnapshotIdentifier": "final-snap"}},
			want: []string{
				"rds:DeleteDBInstance -> arn:aws:rds:us-east-1:123456789012:db:my-db",
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:snapshot:final-snap",
			},
			notWant: []string{
				"rds:DeleteDBInstance -> arn:aws:rds:us-east-1:123456789012:snapshot:final-snap",
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:db:my-db",
			},
		},
		{
			name: "rds stop instance final snapshot companion only",
			req: Request{Service: "rds", Action: "StopDBInstance", Region: region, AccountID: acct,
				Params: map[string]any{"DBInstanceIdentifier": "my-db", "DBSnapshotIdentifier": "stop-snap"}},
			want: []string{
				"rds:StopDBInstance -> arn:aws:rds:us-east-1:123456789012:db:my-db",
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:snapshot:stop-snap",
			},
			notWant: []string{
				"rds:StopDBInstance -> arn:aws:rds:us-east-1:123456789012:snapshot:stop-snap",
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:db:my-db",
			},
		},
		{
			name: "rds delete cluster final snapshot companion only",
			req: Request{Service: "rds", Action: "DeleteDBCluster", Region: region, AccountID: acct,
				Params: map[string]any{"DBClusterIdentifier": "my-cluster", "FinalDBSnapshotIdentifier": "cluster-snap"}},
			want: []string{
				"rds:DeleteDBCluster -> arn:aws:rds:us-east-1:123456789012:cluster:my-cluster",
				"rds:CreateDBClusterSnapshot -> arn:aws:rds:us-east-1:123456789012:cluster-snapshot:cluster-snap",
			},
			notWant: []string{
				"rds:DeleteDBCluster -> arn:aws:rds:us-east-1:123456789012:cluster-snapshot:cluster-snap",
				"rds:CreateDBClusterSnapshot -> arn:aws:rds:us-east-1:123456789012:cluster:my-cluster",
			},
		},
		{
			name: "rds create snapshot tags target snapshot",
			req: Request{Service: "rds", Action: "CreateDBSnapshot", Region: region, AccountID: acct,
				Params: map[string]any{"DBInstanceIdentifier": "src-db", "DBSnapshotIdentifier": "snap1",
					"Tags": []any{map[string]any{"Key": "env", "Value": "prod"}}}},
			want: []string{
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:db:src-db",
				"rds:CreateDBSnapshot -> arn:aws:rds:us-east-1:123456789012:snapshot:snap1",
				"rds:AddTagsToResource -> arn:aws:rds:us-east-1:123456789012:snapshot:snap1",
			},
			notWant: []string{
				"rds:AddTagsToResource -> arn:aws:rds:us-east-1:123456789012:db:src-db",
			},
		},
		{
			name: "rds copy snapshot cross-account source and target tags",
			req: Request{Service: "rds", Action: "CopyDBSnapshot", Region: region, AccountID: acct,
				Params: map[string]any{
					"SourceDBSnapshotIdentifier": "arn:aws:rds:eu-west-1:222222222222:snapshot:src-snap",
					"TargetDBSnapshotIdentifier": "tgt-snap",
					"Tags":                       []any{map[string]any{"Key": "env", "Value": "prod"}},
				}},
			want: []string{
				"rds:CopyDBSnapshot -> arn:aws:rds:eu-west-1:222222222222:snapshot:src-snap",
				"rds:CopyDBSnapshot -> arn:aws:rds:us-east-1:123456789012:snapshot:tgt-snap",
				"rds:AddTagsToResource -> arn:aws:rds:us-east-1:123456789012:snapshot:tgt-snap",
			},
			notWant: []string{
				"rds:AddTagsToResource -> arn:aws:rds:eu-west-1:222222222222:snapshot:src-snap",
				"rds:CopyDBSnapshot -> arn:aws:rds:us-east-1:123456789012:snapshot:src-snap",
			},
		},
		{
			name: "rds create read replica preserves cross-account source arn",
			req: Request{Service: "rds", Action: "CreateDBInstanceReadReplica", Region: region, AccountID: acct,
				Params: map[string]any{
					"DBInstanceIdentifier":       "replica1",
					"SourceDBInstanceIdentifier": "arn:aws:rds:eu-west-1:222222222222:db:source-db",
				}},
			want: []string{
				"rds:CreateDBInstanceReadReplica -> arn:aws:rds:us-east-1:123456789012:db:replica1",
				"rds:CreateDBInstanceReadReplica -> arn:aws:rds:eu-west-1:222222222222:db:source-db",
			},
			notWant: []string{
				"rds:CreateDBInstanceReadReplica -> arn:aws:rds:us-east-1:123456789012:db:source-db",
			},
		},
		{
			name: "redshift delete cluster snapshot companion only",
			req: Request{Service: "redshift", Action: "DeleteCluster", Region: region, AccountID: acct,
				Params: map[string]any{"ClusterIdentifier": "rs1", "FinalClusterSnapshotIdentifier": "snap1"}},
			want: []string{
				"redshift:DeleteCluster -> arn:aws:redshift:us-east-1:123456789012:cluster:rs1",
				"redshift:CreateClusterSnapshot -> arn:aws:redshift:us-east-1:123456789012:snapshot:rs1/snap1",
			},
			notWant: []string{
				"redshift:DeleteCluster -> arn:aws:redshift:us-east-1:123456789012:snapshot:rs1/snap1",
				"redshift:CreateClusterSnapshot -> arn:aws:redshift:us-east-1:123456789012:cluster:rs1",
			},
		},
		{
			name: "elasticache delete cache cluster final snapshot companion",
			req: Request{Service: "elasticache", Action: "DeleteCacheCluster", Region: region, AccountID: acct,
				Params: map[string]any{"CacheClusterId": "cc1", "FinalSnapshotIdentifier": "cc-snap"}},
			want: []string{
				"elasticache:DeleteCacheCluster -> arn:aws:elasticache:us-east-1:123456789012:cluster:cc1",
				"elasticache:CreateSnapshot -> arn:aws:elasticache:us-east-1:123456789012:snapshot:cc-snap",
			},
			notWant: []string{
				"elasticache:DeleteCacheCluster -> arn:aws:elasticache:us-east-1:123456789012:snapshot:cc-snap",
				"elasticache:CreateSnapshot -> arn:aws:elasticache:us-east-1:123456789012:cluster:cc1",
			},
		},
		{
			name: "elasticache delete replication group final snapshot companion",
			req: Request{Service: "elasticache", Action: "DeleteReplicationGroup", Region: region, AccountID: acct,
				Params: map[string]any{"ReplicationGroupId": "rg1", "FinalSnapshotIdentifier": "rg-snap"}},
			want: []string{
				"elasticache:DeleteReplicationGroup -> arn:aws:elasticache:us-east-1:123456789012:replicationgroup:rg1",
				"elasticache:CreateSnapshot -> arn:aws:elasticache:us-east-1:123456789012:snapshot:rg-snap",
			},
			notWant: []string{
				"elasticache:DeleteReplicationGroup -> arn:aws:elasticache:us-east-1:123456789012:snapshot:rg-snap",
				"elasticache:CreateSnapshot -> arn:aws:elasticache:us-east-1:123456789012:replicationgroup:rg1",
			},
		},
		{
			name: "ecs run task tags target task",
			req: Request{Service: "ecs", Action: "RunTask", Region: region, AccountID: acct,
				Params: map[string]any{"cluster": "prod", "taskDefinition": "web:3", "tags": []any{map[string]any{"key": "env", "value": "prod"}}}},
			want: []string{
				"ecs:RunTask -> arn:aws:ecs:us-east-1:123456789012:task-definition/web:3",
				"ecs:TagResource -> arn:aws:ecs:us-east-1:123456789012:task/prod/*",
			},
			notWant: []string{
				"ecs:TagResource -> arn:aws:ecs:us-east-1:123456789012:task-definition/web:3",
			},
		},
		{
			name: "ecs start task tags target task",
			req: Request{Service: "ecs", Action: "StartTask", Region: region, AccountID: acct,
				Params: map[string]any{"cluster": "prod", "taskDefinition": "web:3", "tags": []any{map[string]any{"key": "env", "value": "prod"}}}},
			want: []string{
				"ecs:StartTask -> arn:aws:ecs:us-east-1:123456789012:task-definition/web:3",
				"ecs:TagResource -> arn:aws:ecs:us-east-1:123456789012:task/prod/*",
			},
		},
		{
			name: "ecs register task definition tags target task definition",
			req: Request{Service: "ecs", Action: "RegisterTaskDefinition", Region: region, AccountID: acct,
				Params: map[string]any{"family": "web", "tags": []any{map[string]any{"key": "env", "value": "prod"}}}},
			want: []string{
				"ecs:RegisterTaskDefinition -> arn:aws:ecs:us-east-1:123456789012:task-definition/web:*",
				"ecs:TagResource -> arn:aws:ecs:us-east-1:123456789012:task-definition/web:*",
			},
		},
		{
			name: "ecs capacity provider companion targets cluster",
			req: Request{Service: "ecs", Action: "CreateCapacityProvider", Region: region, AccountID: acct,
				Params: map[string]any{"name": "cp1", "cluster": "prod"}},
			want: []string{
				"ecs:CreateCapacityProvider -> arn:aws:ecs:us-east-1:123456789012:capacity-provider/cp1",
				"ecs:PutClusterCapacityProviders -> arn:aws:ecs:us-east-1:123456789012:cluster/prod",
			},
			notWant: []string{
				"ecs:PutClusterCapacityProviders -> arn:aws:ecs:us-east-1:123456789012:capacity-provider/cp1",
			},
		},
		{
			name: "eks create nodegroup tags target nodegroup",
			req: Request{Service: "eks", Action: "CreateNodegroup", Region: region, AccountID: acct,
				Params: map[string]any{"clusterName": "prod", "nodegroupName": "ng-1", "tags": map[string]any{"env": "prod"}}},
			want: []string{
				"eks:CreateNodegroup -> arn:aws:eks:us-east-1:123456789012:cluster/prod",
				"eks:TagResource -> arn:aws:eks:us-east-1:123456789012:nodegroup/prod/ng-1/*",
			},
			notWant: []string{
				"eks:TagResource -> arn:aws:eks:us-east-1:123456789012:cluster/prod",
			},
		},
		{
			name: "eks create addon tags target addon",
			req: Request{Service: "eks", Action: "CreateAddon", Region: region, AccountID: acct,
				Params: map[string]any{"clusterName": "prod", "addonName": "vpc-cni", "tags": map[string]any{"env": "prod"}}},
			want: []string{
				"eks:CreateAddon -> arn:aws:eks:us-east-1:123456789012:cluster/prod",
				"eks:TagResource -> arn:aws:eks:us-east-1:123456789012:addon/prod/vpc-cni/*",
			},
			notWant: []string{
				"eks:TagResource -> arn:aws:eks:us-east-1:123456789012:cluster/prod",
			},
		},
		{
			name: "glue create connection companion targets",
			req: Request{Service: "glue", Action: "CreateConnection", Region: region, AccountID: acct,
				Params: map[string]any{
					"ConnectionInput": map[string]any{
						"Name": "conn1", "ConnectionType": "JDBC",
						"ConnectionProperties": map[string]any{"JDBC_CONNECTION_URL": "jdbc:test"},
					},
					"Tags": map[string]any{"env": "prod"},
				}},
			want: []string{
				"glue:CreateConnection -> arn:aws:glue:us-east-1:123456789012:catalog",
				"glue:CreateConnection -> arn:aws:glue:us-east-1:123456789012:connectionType:JDBC",
				"glue:DescribeConnectionType -> arn:aws:glue:us-east-1:123456789012:connectionType:JDBC",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:connection/conn1",
			},
			notWant: []string{
				"glue:DescribeConnectionType -> arn:aws:glue:us-east-1:123456789012:catalog",
				"glue:DescribeConnectionType -> arn:aws:glue:us-east-1:123456789012:connection/conn1",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:catalog",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:connectionType:JDBC",
			},
		},
		{
			name: "glue create database pass connection targets connection",
			req: Request{Service: "glue", Action: "CreateDatabase", Region: region, AccountID: acct,
				Params: map[string]any{
					"DatabaseInput": map[string]any{
						"Name":              "fed-db",
						"FederatedDatabase": map[string]any{"ConnectionName": "conn1", "ConnectionType": "JDBC"},
					},
					"Tags": map[string]any{"env": "prod"},
				}},
			want: []string{
				"glue:CreateDatabase -> arn:aws:glue:us-east-1:123456789012:catalog",
				"glue:CreateDatabase -> arn:aws:glue:us-east-1:123456789012:database/fed-db",
				"glue:PassConnection -> arn:aws:glue:us-east-1:123456789012:connection/conn1",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:database/fed-db",
			},
			notWant: []string{
				"glue:PassConnection -> arn:aws:glue:us-east-1:123456789012:database/fed-db",
				"glue:PassConnection -> arn:aws:glue:us-east-1:123456789012:catalog",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:catalog",
			},
		},
		{
			name: "glue create table pass connection targets connection",
			req: Request{Service: "glue", Action: "CreateTable", Region: region, AccountID: acct,
				Params: map[string]any{
					"DatabaseName": "db",
					"TableInput": map[string]any{
						"Name":           "fed-table",
						"FederatedTable": map[string]any{"ConnectionName": "conn2", "ConnectionType": "JDBC"},
					},
				}},
			want: []string{
				"glue:CreateTable -> arn:aws:glue:us-east-1:123456789012:table/db/fed-table",
				"glue:PassConnection -> arn:aws:glue:us-east-1:123456789012:connection/conn2",
			},
			notWant: []string{
				"glue:PassConnection -> arn:aws:glue:us-east-1:123456789012:table/db/fed-table",
				"glue:PassConnection -> arn:aws:glue:us-east-1:123456789012:database/db",
			},
		},
		{
			name: "glue create crawler tags target crawler",
			req: Request{Service: "glue", Action: "CreateCrawler", Region: region, AccountID: acct,
				Params: map[string]any{"Name": "crawl1", "Tags": map[string]any{"env": "prod"}}},
			want: []string{
				"glue:CreateCrawler -> *",
				"glue:TagResource -> arn:aws:glue:us-east-1:123456789012:crawler/crawl1",
			},
		},
		{
			name: "redshift serverless namespace wildcard consistency",
			req: Request{Service: "redshift-serverless", Action: "CreateNamespace", Region: region, AccountID: acct,
				Params: map[string]any{"namespaceName": "ns1"}},
			want: []string{"redshift-serverless:CreateNamespace -> arn:aws:redshift-serverless:us-east-1:123456789012:namespace/*"},
		},
		{
			name: "redshift serverless get namespace wildcard consistency",
			req: Request{Service: "redshift-serverless", Action: "GetNamespace", Region: region, AccountID: acct,
				Params: map[string]any{"namespaceName": "ns1"}},
			want: []string{"redshift-serverless:GetNamespace -> arn:aws:redshift-serverless:us-east-1:123456789012:namespace/*"},
		},
		{
			name: "route53 healthcheck prefixed id",
			req: Request{Service: "route53", Action: "GetHealthCheck", Region: region, AccountID: acct,
				Params: map[string]any{"Id": "/healthcheck/hc1"}},
			want: []string{"route53:GetHealthCheck -> arn:aws:route53:::healthcheck/hc1"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := r.Resolve(tc.req)
			if res.Unmapped {
				t.Fatalf("resolved unmapped (%s): %v", res.UnmappedReason, actionResourceStrings(res))
			}
			for _, want := range tc.want {
				action, resource, ok := strings.Cut(want, " -> ")
				if !ok || !hasPair(res, action, resource) {
					t.Errorf("missing %q; got %v", want, actionResourceStrings(res))
				}
			}
			for _, notWant := range tc.notWant {
				action, resource, ok := strings.Cut(notWant, " -> ")
				if ok && hasPair(res, action, resource) {
					t.Errorf("unexpected pair %q; got %v", notWant, actionResourceStrings(res))
				}
			}
		})
	}
}

func TestServiceSweepFilterAllowDenyMatrix(t *testing.T) {
	r := testResolver(t)
	const (
		region = "us-east-1"
		acct   = "123456789012"
	)
	reqs := []Request{
		{Service: "ec2", Action: "CreateTags", Region: region, AccountID: acct,
			Params: map[string]any{"ResourceId.1": "i-1234", "Tag.1.Key": "env", "Tag.1.Value": "prod"}},
		{Service: "ecs", Action: "DescribeServices", Region: region, AccountID: acct,
			Params: map[string]any{"cluster": "prod", "services": []any{"web"}}},
		{Service: "eks", Action: "DescribeNodegroup", Region: region, AccountID: acct,
			Params: map[string]any{"clusterName": "prod", "nodegroupName": "ng-1"}},
		{Service: "glue", Action: "CreateTable", Region: region, AccountID: acct,
			Params: map[string]any{"DatabaseName": "db", "TableInput": map[string]any{"Name": "t"}}},
		{Service: "rds", Action: "CreateDBInstance", Region: region, AccountID: acct,
			Params: map[string]any{"DBInstanceIdentifier": "db1"}},
		{Service: "redshift", Action: "CreateCluster", Region: region, AccountID: acct,
			Params: map[string]any{"ClusterIdentifier": "rs1"}},
		{Service: "redshift-data", Action: "ExecuteStatement", Region: region, AccountID: acct,
			Params: map[string]any{"ClusterIdentifier": "rs1", "Sql": "select 1"}},
		{Service: "redshift-serverless", Action: "CreateWorkgroup", Region: region, AccountID: acct,
			Params: map[string]any{"workgroupName": "wg1"}},
		{Service: "route53", Action: "GetHostedZone", Region: region, AccountID: acct,
			Params: map[string]any{"Id": "Z123"}},
		{Service: "cloudfront", Action: "GetDistribution", Region: region, AccountID: acct,
			Params: map[string]any{"Id": "E123"}},
		{Service: "apigateway", Action: "GetRestApi", Region: region, AccountID: acct,
			Params: map[string]any{"restApiId": "abc"}},
		{Service: "execute-api", Action: "Invoke", Region: region, AccountID: acct,
			Params: map[string]any{"_apiId": "abc123", "_stageName": "prod", "_httpMethod": "GET", "_resourcePath": "/items"}},
		{Service: "cognito-idp", Action: "DescribeUserPool", Region: region, AccountID: acct,
			Params: map[string]any{"UserPoolId": "us-east-1_abc"}},
		{Service: "cognito-identity", Action: "DescribeIdentityPool", Region: region, AccountID: acct,
			Params: map[string]any{"IdentityPoolId": "us-east-1:1111"}},
		{Service: "email", Action: "SendEmail", Region: region, AccountID: acct,
			Params: map[string]any{"Source": "a@example.com", "ConfigurationSetName": "cs"}},
		{Service: "ecr", Action: "CreateRepository", Region: region, AccountID: acct,
			Params: map[string]any{"repositoryName": "repo1"}},
		{Service: "elasticache", Action: "CreateCacheCluster", Region: region, AccountID: acct,
			Params: map[string]any{"CacheClusterId": "cc1"}},
		{Service: "emr", Action: "DescribeCluster", Region: region, AccountID: acct,
			Params: map[string]any{"ClusterId": "j-1"}},
		{Service: "emr-containers", Action: "DescribeVirtualCluster", Region: region, AccountID: acct,
			Params: map[string]any{"id": "vc1"}},
		{Service: "firehose", Action: "PutRecord", Region: region, AccountID: acct,
			Params: map[string]any{"DeliveryStreamName": "s1"}},
		{Service: "athena", Action: "StartQueryExecution", Region: region, AccountID: acct,
			Params: map[string]any{"QueryString": "select 1", "WorkGroup": "wg1"}},
		{Service: "backup", Action: "DescribeBackupVault", Region: region, AccountID: acct,
			Params: map[string]any{"BackupVaultName": "v1"}},
		{Service: "config", Action: "DeleteConfigRule", Region: region, AccountID: acct,
			Params: map[string]any{"ConfigRuleName": "r1"}},
		{Service: "resource-groups", Action: "CreateGroup", Region: region, AccountID: acct,
			Params: map[string]any{"Name": "g1"}},
		{Service: "tagging", Action: "TagResources", Region: region, AccountID: acct,
			Params: map[string]any{"ResourceARNList": []any{"arn:aws:ec2:us-east-1:123456789012:instance/i-1"}, "Tags": map[string]any{"env": "prod"}}},
		{Service: "acm", Action: "DescribeCertificate", Region: region, AccountID: acct,
			Params: map[string]any{"CertificateArn": "arn:aws:acm:us-east-1:123456789012:certificate/abc"}},
		{Service: "acm-pca", Action: "DescribeCertificateAuthority", Region: region, AccountID: acct,
			Params: map[string]any{"CertificateAuthorityArn": "arn:aws:acm-pca:us-east-1:123456789012:certificate-authority/abc"}},
		{Service: "elasticloadbalancing", Action: "CreateLoadBalancer", Region: region, AccountID: acct,
			Params: map[string]any{"Name": "lb1"}},
		{Service: "lakeformation", Action: "PutDataLakeSettings", Region: region, AccountID: acct,
			Params: map[string]any{"DataLakeSettings": map[string]any{}}},
		{Service: "cloudformation", Action: "CreateStack", Region: region, AccountID: acct,
			Params: map[string]any{"StackName": "stack1"}},
	}
	principal := Principal{Kind: PrincipalUser, AccountID: acct, ARN: "arn:aws:iam::123456789012:user/tester", UserName: "tester"}
	buildPolicy := func(t *testing.T, pairs []ActionResource, drop int) *staticPolicySource {
		t.Helper()
		stmts := make([]map[string]any, 0, len(pairs))
		for i, pair := range pairs {
			if i == drop {
				continue
			}
			stmts = append(stmts, map[string]any{
				"Effect":   "Allow",
				"Action":   pair.Action,
				"Resource": pair.Resource,
			})
		}
		doc, err := json.Marshal(map[string]any{"Version": "2012-10-17", "Statement": stmts})
		if err != nil {
			t.Fatal(err)
		}
		p, err := policy.ParsePolicy(string(doc), policy.PolicyIdentity{Kind: policy.PolicyKindInline, Name: "allow-sweep"})
		if err != nil {
			t.Fatal(err)
		}
		return &staticPolicySource{identity: policy.IdentityPolicies{Identity: []policy.Policy{p}}}
	}
	for _, req := range reqs {
		name := req.Service + ":" + req.Action
		t.Run(name, func(t *testing.T) {
			res := r.Resolve(req)
			if res.Unmapped || len(res.Actions) == 0 {
				t.Fatalf("resolution failed: unmapped=%v reason=%s actions=%v", res.Unmapped, res.UnmappedReason, actionResourceStrings(res))
			}
			allow := newTestFilter(t, buildPolicy(t, res.Actions, -1))
			got := allow.Authorize(context.Background(), FilterInput{Request: req, Principal: principal})
			if !got.Allowed {
				t.Fatalf("expected allow, got denial %+v (pairs=%v)", got.Denials, actionResourceStrings(res))
			}
			deny := newTestFilter(t, buildPolicy(t, res.Actions, 0))
			got = deny.Authorize(context.Background(), FilterInput{Request: req, Principal: principal})
			if got.Allowed {
				t.Fatalf("expected deny when first required pair is missing (pairs=%v)", actionResourceStrings(res))
			}
		})
	}
}

func TestServiceSweepConditionKeysAndTagAliases(t *testing.T) {
	r := testResolver(t)
	const (
		region = "us-east-1"
		acct   = "123456789012"
	)
	check := func(t *testing.T, req Request, action, resource string, tags map[string]string, want map[string][]string) {
		t.Helper()
		ctx, err := BuildConditionContext(req, ConditionOptions{
			Action: action, Resource: resource, ResourceTags: tags,
			Principal: Principal{Kind: PrincipalUser, AccountID: acct, ARN: "arn:aws:iam::123456789012:user/u", UserName: "u"},
			Data:      r.Data,
		})
		if err != nil {
			t.Fatalf("BuildConditionContext: %v", err)
		}
		for key, wantVals := range want {
			got, ok := ctx.Get(key)
			if !ok {
				t.Errorf("missing condition key %q", key)
				continue
			}
			if strings.Join(got.Strings(), ",") != strings.Join(wantVals, ",") {
				t.Errorf("%s = %v, want %v", key, got.Strings(), wantVals)
			}
		}
	}

	t.Run("ec2 keys", func(t *testing.T) {
		req := Request{Service: "ec2", Action: "RunInstances", Region: region, AccountID: acct,
			Params: map[string]any{"InstanceType": "t3.micro", "Placement.AvailabilityZone": "us-east-1a", "VpcId": "vpc-1", "KeyName": "kp"}}
		check(t, req, "ec2:RunInstances", "arn:aws:ec2:us-east-1:123456789012:instance/*", map[string]string{"env": "prod"},
			map[string][]string{
				"ec2:Region":           {region},
				"ec2:InstanceType":     {"t3.micro"},
				"ec2:AvailabilityZone": {"us-east-1a"},
				"ec2:Vpc":              {"vpc-1"},
				"ec2:KeyPairName":      {"kp"},
				"aws:ResourceTag/env":  {"prod"},
				"ec2:ResourceTag/env":  {"prod"},
			})
	})
	t.Run("ecs keys", func(t *testing.T) {
		req := Request{Service: "ecs", Action: "CreateService", Region: region, AccountID: acct,
			Params: map[string]any{"cluster": "prod", "serviceName": "web", "taskDefinition": "web:3", "propagateTags": "SERVICE"}}
		check(t, req, "ecs:CreateService", "arn:aws:ecs:us-east-1:123456789012:service/prod/web", map[string]string{"team": "a"},
			map[string][]string{
				"ecs:cluster":          {"arn:aws:ecs:us-east-1:123456789012:cluster/prod"},
				"ecs:service":          {"arn:aws:ecs:us-east-1:123456789012:service/prod/web"},
				"ecs:task-definition":  {"arn:aws:ecs:us-east-1:123456789012:task-definition/web:3"},
				"ecs:propagate-tags":   {"SERVICE"},
				"ecs:ResourceTag/team": {"a"},
			})
	})
	t.Run("eks keys", func(t *testing.T) {
		req := Request{Service: "eks", Action: "CreateCluster", Region: region, AccountID: acct,
			Params: map[string]any{"name": "prod", "accessConfig": map[string]any{"authenticationMode": "API"}}}
		check(t, req, "eks:CreateCluster", "*", map[string]string{"env": "prod"},
			map[string][]string{
				"eks:clusterName":        {"prod"},
				"eks:authenticationMode": {"API"},
				"aws:ResourceTag/env":    {"prod"},
			})
	})
	t.Run("rds keys and tag aliases", func(t *testing.T) {
		req := Request{Service: "rds", Action: "CreateDBInstance", Region: region, AccountID: acct,
			Params: map[string]any{"DBInstanceIdentifier": "db1", "Engine": "postgres", "DBInstanceClass": "db.t3.micro", "StorageEncrypted": "true", "Tags.Tag.1.Key": "env", "Tags.Tag.1.Value": "prod"}}
		check(t, req, "rds:CreateDBInstance", "arn:aws:rds:us-east-1:123456789012:db:db1", map[string]string{"env": "prod"},
			map[string][]string{
				"rds:DatabaseEngine":   {"postgres"},
				"rds:DatabaseClass":    {"db.t3.micro"},
				"rds:StorageEncrypted": {"true"},
				"rds:TagsFromRequest":  {"true"},
				"rds:db-tag/env":       {"prod"},
				"rds:req-tag/env":      {"prod"},
				"aws:RequestTag/env":   {"prod"},
			})
	})
	t.Run("route53 keys", func(t *testing.T) {
		req := Request{Service: "route53", Action: "ChangeResourceRecordSets", Region: region, AccountID: acct,
			Params: map[string]any{"HostedZoneId": "Z1", "Changes": []any{map[string]any{"Action": "CREATE", "Name": "A.Example.com.", "Type": "a"}}}}
		check(t, req, "route53:ChangeResourceRecordSets", "arn:aws:route53:::hostedzone/Z1", nil,
			map[string][]string{
				"route53:ChangeResourceRecordSetsActions":               {"CREATE"},
				"route53:ChangeResourceRecordSetsNormalizedRecordNames": {"a.example.com."},
				"route53:ChangeResourceRecordSetsRecordTypes":           {"A"},
			})
	})
	t.Run("apigateway request keys", func(t *testing.T) {
		req := Request{Service: "apigateway", Action: "CreateRestApi", Region: region, AccountID: acct,
			Params: map[string]any{"name": "api", "endpointConfiguration": map[string]any{"types": []any{"REGIONAL"}}, "apiKeyRequired": true}}
		check(t, req, "apigateway:POST", "arn:aws:apigateway:us-east-1::/restapis", map[string]string{"env": "prod"},
			map[string][]string{
				"apigateway:Request/ApiName":        {"api"},
				"apigateway:Request/EndpointType":   {"REGIONAL"},
				"apigateway:Request/ApiKeyRequired": {"true"},
				"aws:ResourceTag/env":               {"prod"},
			})
	})
	t.Run("ses keys nested destination", func(t *testing.T) {
		req := Request{Service: "email", Action: "SendEmail", Region: region, AccountID: acct,
			Params: map[string]any{"Source": "Sender <sender@example.com>", "Destination": map[string]any{"ToAddresses": []any{"a@example.com", "b@example.com"}}}}
		check(t, req, "ses:SendEmail", "arn:aws:ses:us-east-1:123456789012:identity/sender@example.com", nil,
			map[string][]string{
				"ses:FromAddress":     {"sender@example.com"},
				"ses:FromDisplayName": {"Sender"},
				"ses:Recipients":      {"a@example.com", "b@example.com"},
			})
	})
	t.Run("ses flat query recipients", func(t *testing.T) {
		req := Request{Service: "email", Action: "SendEmail", Region: region, AccountID: acct,
			Params: map[string]any{
				"Source":                           "sender@example.com",
				"Destination.ToAddresses.member.1": "a@example.com",
				"Destination.ToAddresses.member.2": "b@example.com",
				"Destination.CcAddresses.member.1": "c@example.com",
			}}
		check(t, req, "ses:SendEmail", "arn:aws:ses:us-east-1:123456789012:identity/sender@example.com", nil,
			map[string][]string{
				"ses:Recipients": {"a@example.com", "b@example.com", "c@example.com"},
			})
	})
	t.Run("ses raw and bulk destinations", func(t *testing.T) {
		raw := Request{Service: "email", Action: "SendRawEmail", Region: region, AccountID: acct,
			Params: map[string]any{"Source": "sender@example.com", "Destinations.member.1": "raw@example.com", "Destinations.member.2": "raw2@example.com"}}
		check(t, raw, "ses:SendRawEmail", "arn:aws:ses:us-east-1:123456789012:identity/sender@example.com", nil,
			map[string][]string{"ses:Recipients": {"raw2@example.com", "raw@example.com"}})
		bulk := Request{Service: "email", Action: "SendBulkTemplatedEmail", Region: region, AccountID: acct,
			Params: map[string]any{
				"Source": "sender@example.com",
				"Destinations.member.1.Destination.ToAddresses.member.1": "bulk@example.com",
				"Destinations.member.2.Destination.ToAddresses.member.1": "bulk2@example.com",
			}}
		check(t, bulk, "ses:SendBulkTemplatedEmail", "arn:aws:ses:us-east-1:123456789012:identity/sender@example.com", nil,
			map[string][]string{"ses:Recipients": {"bulk2@example.com", "bulk@example.com"}})
	})
	t.Run("ec2 region without params", func(t *testing.T) {
		req := Request{Service: "ec2", Action: "DescribeInstances", Region: region, AccountID: acct}
		check(t, req, "ec2:DescribeInstances", "*", nil,
			map[string][]string{"ec2:Region": {region}})
	})
	t.Run("ecs task definition not overwritten by task role", func(t *testing.T) {
		req := Request{Service: "ecs", Action: "RunTask", Region: region, AccountID: acct,
			Params: map[string]any{
				"cluster":        "prod",
				"taskDefinition": "web:3",
				"taskRoleArn":    "arn:aws:iam::123456789012:role/task-role",
				"overrides":      map[string]any{"taskRoleArn": "arn:aws:iam::123456789012:role/override-role"},
			}}
		ctx, err := BuildConditionContext(req, ConditionOptions{Action: "ecs:RunTask", Resource: "*", Data: r.Data})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := ctx.Get("ecs:task-definition")
		if strings.Join(got.Strings(), ",") != "arn:aws:ecs:us-east-1:123456789012:task-definition/web:3" {
			t.Fatalf("ecs:task-definition = %v", got.Strings())
		}
	})
	t.Run("apigateway domain name arn and nested endpoint types", func(t *testing.T) {
		req := Request{Service: "apigateway", Action: "CreateDomainName", Region: region, AccountID: acct,
			Params: map[string]any{
				"domainName":            "api.example.com",
				"endpointConfiguration": map[string]any{"types": []any{"REGIONAL"}},
				"securityPolicy":        "TLS_1_2",
			}}
		check(t, req, "apigateway:POST", "arn:aws:apigateway:us-east-1::/domainnames",
			map[string]string{"env": "prod"},
			map[string][]string{
				"apigateway:Request/DomainNameArn":  {"arn:aws:apigateway:us-east-1::/domainnames/api.example.com"},
				"apigateway:Request/EndpointType":   {"REGIONAL"},
				"apigateway:Request/SecurityPolicy": {"TLS_1_2"},
			})
	})
	t.Run("glue connection vpc subnet and security group keys", func(t *testing.T) {
		req := Request{Service: "glue", Action: "CreateConnection", Region: region, AccountID: acct,
			Params: map[string]any{
				"ConnectionInput": map[string]any{
					"Name":           "conn",
					"ConnectionType": "JDBC",
					"ConnectionProperties": map[string]any{
						"InstanceUrl": "jdbc:redshift://host:5439/db",
						"VpcId":       "vpc-1",
					},
					"PhysicalConnectionRequirements": map[string]any{
						"SubnetId":            "subnet-1",
						"SecurityGroupIdList": []any{"sg-1", "sg-2"},
					},
				},
			}}
		check(t, req, "glue:CreateConnection", "arn:aws:glue:us-east-1:123456789012:catalog", nil,
			map[string][]string{
				"glue:ConnectionType":   {"JDBC"},
				"glue:InstanceUrl":      {"jdbc:redshift://host:5439/db"},
				"glue:VpcIds":           {"vpc-1"},
				"glue:SubnetIds":        {"subnet-1"},
				"glue:SecurityGroupIds": {"sg-1", "sg-2"},
			})
	})
	t.Run("elasticache auth token boolean and user auth mode", func(t *testing.T) {
		req := Request{Service: "elasticache", Action: "CreateReplicationGroup", Region: region, AccountID: acct,
			Params: map[string]any{
				"ReplicationGroupId":      "rg1",
				"AuthToken":               "super-secret-auth-token",
				"CacheNodeType":           "cache.t3.micro",
				"AtRestEncryptionEnabled": true,
			}}
		ctx, err := BuildConditionContext(req, ConditionOptions{Action: "elasticache:CreateReplicationGroup", Resource: "*", Data: r.Data})
		if err != nil {
			t.Fatal(err)
		}
		got, _ := ctx.Get("elasticache:AuthTokenEnabled")
		if strings.Join(got.Strings(), ",") != "true" {
			t.Fatalf("elasticache:AuthTokenEnabled = %v", got.Strings())
		}
		if v, ok := ctx.Get("elasticache:AuthToken"); ok {
			t.Fatalf("unexpected secret condition key elasticache:AuthToken = %v", v.Strings())
		}
		ar, _ := ctx.Get("elasticache:AtRestEncryptionEnabled")
		if strings.Join(ar.Strings(), ",") != "true" {
			t.Fatalf("elasticache:AtRestEncryptionEnabled = %v", ar.Strings())
		}
		userReq := Request{Service: "elasticache", Action: "CreateUser", Region: region, AccountID: acct,
			Params: map[string]any{
				"UserId":             "u1",
				"AuthenticationMode": map[string]any{"Type": "password"},
			}}
		check(t, userReq, "elasticache:CreateUser", "*", nil,
			map[string][]string{"elasticache:UserAuthenticationMode": {"password"}})
	})
	t.Run("config and route53 vpcs keys", func(t *testing.T) {
		cfgReq := Request{Service: "config", Action: "PutServiceLinkedConfigurationRecorder", Region: region, AccountID: acct,
			Params: map[string]any{
				"ServicePrincipal":    "config.amazonaws.com",
				"ConformancePackType": "Organization",
			}}
		check(t, cfgReq, "config:PutServiceLinkedConfigurationRecorder", "*", nil,
			map[string][]string{
				"config:ConfigurationRecorderServicePrincipal": {"config.amazonaws.com"},
				"config:ConformancePackType":                   {"Organization"},
			})
		routeReq := Request{Service: "route53", Action: "CreateHostedZone", Region: region, AccountID: acct,
			Params: map[string]any{"Name": "example.com.", "VPC": map[string]any{"VPCId": "vpc-123"}}}
		check(t, routeReq, "route53:CreateHostedZone", "*", nil,
			map[string][]string{"route53:VPCs": {"vpc-123"}})
	})
}
