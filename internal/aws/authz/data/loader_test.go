package data

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/fstest"
)

func TestLoadEmbeddedTables(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if err := d.Validate(); err != nil {
		t.Fatalf("Validate() error: %v", err)
	}
	if got := d.RequestResources.Source.Generator; got != "tools/aws/iamdata/generate.py" {
		t.Fatalf("unexpected generator: %q", got)
	}
	if got := d.RequestResources.Source.BotocoreVersion; got != "1.44.22" {
		t.Fatalf("unexpected botocore version: %q", got)
	}
	if got := d.RequestResources.Source.BotocoreSource; got != "pinned-wheel" {
		t.Fatalf("unexpected botocore source: %q", got)
	}
	checksums := d.FileChecksums()
	if len(checksums) != len(TableFiles()) {
		t.Fatalf("checksum manifest has %d entries, want %d", len(checksums), len(TableFiles()))
	}
	for _, name := range TableFiles() {
		raw, err := fs.ReadFile(embeddedFS, name)
		if err != nil {
			t.Fatalf("read embedded %s: %v", name, err)
		}
		sum := sha256.Sum256(raw)
		want := hex.EncodeToString(sum[:])
		got, ok := d.Checksum(name)
		if !ok || got != want {
			t.Fatalf("checksum for %s = %q (present=%v), want %q", name, got, ok, want)
		}
	}
	entries, err := fs.ReadDir(embeddedFS, ".")
	if err != nil {
		t.Fatalf("read embedded dir: %v", err)
	}
	wantFiles := map[string]bool{ChecksumFile: true}
	for _, name := range TableFiles() {
		wantFiles[name] = true
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		if !wantFiles[entry.Name()] {
			t.Fatalf("unexpected embedded file %q", entry.Name())
		}
		delete(wantFiles, entry.Name())
	}
	if len(wantFiles) != 0 {
		t.Fatalf("missing embedded files: %v", wantFiles)
	}
}

func TestNamespaceResolutionAndOperationLookup(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	namespaceCases := map[string]string{
		"sqs":             "sqs",
		"email":           "ses",
		"ses":             "ses",
		"monitoring":      "cloudwatch",
		"cloudwatch":      "cloudwatch",
		"emr":             "elasticmapreduce",
		"tagging":         "tag",
		"dynamodbstreams": "dynamodb",
		"states":          "states",
		"execute-api":     "execute-api",
	}
	for service, want := range namespaceCases {
		got, ok := d.NamespaceForService(service)
		if !ok || got != want {
			t.Errorf("NamespaceForService(%q) = %q, %v; want %q, true", service, got, ok, want)
		}
	}
	if _, ok := d.NamespaceForService("definitely-not-a-service"); ok {
		t.Error("NamespaceForService accepted unknown service")
	}

	t.Run("sqs send message", func(t *testing.T) {
		lookup, ok := d.LookupOperation("sqs", "SendMessage")
		if !ok {
			t.Fatal("SendMessage not mapped")
		}
		if lookup.Namespace != "sqs" || lookup.Mapping.Action != "sqs:SendMessage" {
			t.Fatalf("unexpected lookup: %+v", lookup)
		}
		if len(lookup.Mapping.Resources) != 1 {
			t.Fatalf("resources = %+v", lookup.Mapping.Resources)
		}
		res := lookup.Mapping.Resources[0]
		if res.Type != "queue" || res.Fill["QueueName"] != "QueueUrl" || len(res.Members) != 1 || res.Members[0] != "QueueUrl" {
			t.Fatalf("unexpected queue resource: %+v", res)
		}
		if loc := lookup.Mapping.Locations["QueueUrl"]; loc.In != "body" || loc.Name != "QueueUrl" {
			t.Fatalf("unexpected location: %+v", loc)
		}
	})

	t.Run("wire service alias", func(t *testing.T) {
		lookup, ok := d.LookupOperation("email", "SendEmail")
		if !ok || lookup.Namespace != "ses" || lookup.Mapping.Action != "ses:SendEmail" {
			t.Fatalf("email SendEmail lookup = %+v, %v", lookup, ok)
		}
		// Resolving by namespace also works.
		if _, ok := d.LookupOperation("ses", "SendEmail"); !ok {
			t.Fatal("ses SendEmail lookup failed")
		}
		lookup, ok = d.LookupOperation("monitoring", "PutMetricAlarm")
		if !ok || lookup.Namespace != "cloudwatch" || lookup.Mapping.Action != "cloudwatch:PutMetricAlarm" {
			t.Fatalf("monitoring PutMetricAlarm lookup = %+v, %v", lookup, ok)
		}
		if _, ok := d.LookupOperation("dynamodbstreams", "DescribeStream"); !ok {
			t.Fatal("dynamodbstreams DescribeStream lookup failed")
		}
	})

	t.Run("s3 resource fills and locations", func(t *testing.T) {
		lookup, ok := d.LookupOperation("s3", "GetObject")
		if !ok || lookup.Mapping.Action != "s3:GetObject" {
			t.Fatalf("GetObject lookup = %+v, %v", lookup, ok)
		}
		var object *ResourceRef
		for i := range lookup.Mapping.Resources {
			if lookup.Mapping.Resources[i].Type == "object" {
				object = &lookup.Mapping.Resources[i]
			}
		}
		if object == nil {
			t.Fatalf("missing object resource: %+v", lookup.Mapping.Resources)
		}
		if object.Fill["BucketName"] != "Bucket" || object.Fill["ObjectName"] != "Key" {
			t.Fatalf("unexpected object fill: %+v", object.Fill)
		}
		if loc := lookup.Mapping.Locations["Bucket"]; loc.In != "uri" || loc.Name != "Bucket" {
			t.Fatalf("unexpected Bucket location: %+v", loc)
		}
		if loc := lookup.Mapping.Locations["Key"]; loc.In != "uri" || loc.Name != "Key" {
			t.Fatalf("unexpected Key location: %+v", loc)
		}
		put, ok := d.LookupOperation("s3", "PutObject")
		if !ok || put.Mapping.Action != "s3:PutObject" {
			t.Fatalf("PutObject lookup = %+v, %v", put, ok)
		}
		for _, res := range put.Mapping.Resources {
			if res.Type == "object" && res.Fill["ObjectName"] != "Key" {
				t.Fatalf("PutObject object fill = %+v", res.Fill)
			}
		}
		deleteBucketLogging, ok := d.LookupOperation("s3", "DeleteBucketLogging")
		if !ok || deleteBucketLogging.Mapping.Action != "s3:PutBucketLogging" {
			t.Fatalf("DeleteBucketLogging lookup = %+v, %v", deleteBucketLogging, ok)
		}
		if res := deleteBucketLogging.Mapping.Resources; len(res) != 1 || res[0].Type != "bucket" || res[0].Fill["BucketName"] != "Bucket" {
			t.Fatalf("DeleteBucketLogging resources = %+v", deleteBucketLogging.Mapping.Resources)
		}
	})

	t.Run("dynamodb index and table resources", func(t *testing.T) {
		lookup, ok := d.LookupOperation("dynamodb", "Query")
		if !ok || lookup.Mapping.Action != "dynamodb:Query" {
			t.Fatalf("Query lookup = %+v, %v", lookup, ok)
		}
		for _, res := range lookup.Mapping.Resources {
			switch res.Type {
			case "index":
				if res.Fill["TableName"] != "TableName" || res.Fill["IndexName"] != "IndexName" {
					t.Errorf("index fill = %+v", res.Fill)
				}
			case "table":
				if res.Fill["TableName"] != "TableName" {
					t.Errorf("table fill = %+v", res.Fill)
				}
			default:
				t.Errorf("unexpected resource type %q", res.Type)
			}
		}
	})

	t.Run("aliases and method-authorized operations", func(t *testing.T) {
		invoke, ok := d.LookupOperation("lambda", "InvokeFunction")
		if !ok || invoke.Mapping.Action != "lambda:InvokeFunction" {
			t.Fatalf("InvokeFunction lookup = %+v, %v", invoke, ok)
		}
		if resources := invoke.Mapping.Resources; len(resources) != 1 || resources[0].Fill["FunctionName"] != "FunctionName" {
			t.Fatalf("InvokeFunction resources = %+v", invoke.Mapping.Resources)
		}
		addEventSource, ok := d.LookupOperation("lambda", "AddEventSource")
		if !ok || addEventSource.Mapping.Action != "iam:PassRole" {
			t.Fatalf("lambda AddEventSource lookup = %+v, %v", addEventSource, ok)
		}
		if resources := addEventSource.Mapping.Resources; len(resources) != 1 || resources[0].Type != "role" ||
			len(resources[0].ARNFormats) == 0 {
			t.Fatalf("lambda AddEventSource resources = %+v", addEventSource.Mapping.Resources)
		}
		if _, ok := d.LookupOperation("glue", "DeleteTableVersions"); !ok {
			t.Fatal("glue DeleteTableVersions not mapped")
		}
		catalogDiscovery, ok := d.LookupOperation("glue", "GetCatalogDiscovery")
		if !ok || catalogDiscovery.Mapping.Action != "aws-catalog:GetCatalogDiscovery" {
			t.Fatalf("glue GetCatalogDiscovery lookup = %+v, %v", catalogDiscovery, ok)
		}
		listV1, ok := d.LookupOperation("s3", "ListObjectsV1")
		if !ok || listV1.Mapping.Action != "s3:ListBucket" {
			t.Fatalf("ListObjectsV1 lookup = %+v, %v", listV1, ok)
		}
		createAPI, ok := d.LookupOperation("apigateway", "CreateRestApi")
		if !ok || createAPI.Mapping.Action != "apigateway:POST" {
			t.Fatalf("CreateRestApi lookup = %+v, %v", createAPI, ok)
		}
		if len(createAPI.Mapping.ResourceTypes) != 1 || createAPI.Mapping.ResourceTypes[0] != "RestApis" {
			t.Fatalf("CreateRestApi resourceTypes = %v, want [RestApis]", createAPI.Mapping.ResourceTypes)
		}
		stateMachine, ok := d.LookupOperation("states", "CreateStateMachine")
		if !ok {
			t.Fatal("states CreateStateMachine not mapped")
		}
		if resources := stateMachine.Mapping.Resources; len(resources) != 1 ||
			resources[0].Fill["StateMachineName"] != "name" || !containsString(resources[0].Members, "name") {
			t.Fatalf("CreateStateMachine resources = %+v", stateMachine.Mapping.Resources)
		}
		runInstances, ok := d.LookupOperation("ec2", "RunInstances")
		if !ok {
			t.Fatal("ec2 RunInstances not mapped")
		}
		for _, res := range runInstances.Mapping.Resources {
			switch res.Type {
			case "placement-group":
				if res.Fill["PlacementGroupName"] != "Placement.GroupName" {
					t.Errorf("placement-group fill = %+v, want Placement.GroupName", res.Fill)
				}
				if res.Fill["PlacementGroupName"] == "Placement.GroupId" {
					t.Errorf("placement-group incorrectly filled from GroupId")
				}
			case "key-pair":
				if res.Fill["KeyPairName"] != "KeyName" {
					t.Errorf("key-pair fill = %+v, want KeyName", res.Fill)
				}
			}
		}
		if _, ok := d.LookupOperation("unknown", "Operation"); ok {
			t.Fatal("unknown operation reported mapped")
		}
	})
}

func TestAuthorizedAndCompanionActions(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if action, ok := d.AuthorizedAction("sqs", "SendMessageBatch"); !ok || action != "sqs:SendMessage" {
		t.Fatalf("SQS SendMessageBatch authorized action = %q, %v", action, ok)
	}
	if action, ok := d.AuthorizedAction("sns", "PublishBatch"); !ok || action != "sns:Publish" {
		t.Fatalf("SNS PublishBatch authorized action = %q, %v", action, ok)
	}
	if action, ok := d.AuthorizedAction("apigateway", "GetRestApi"); !ok || action != "apigateway:GET" {
		t.Fatalf("API Gateway GetRestApi authorized action = %q, %v", action, ok)
	}
	actions, ok := d.ActionsForOperation("sqs", "SendMessageBatch")
	if !ok || len(actions) != 1 || actions[0] != "sqs:SendMessage" {
		t.Fatalf("SendMessageBatch actions = %v, %v", actions, ok)
	}
	comps := d.CompanionActions("sts", "AssumeRole")
	foundSourceIdentity, foundTagSession := false, false
	for _, comp := range comps {
		switch comp.Action {
		case "sts:SetSourceIdentity":
			foundSourceIdentity = true
		case "sts:TagSession":
			foundTagSession = true
		}
	}
	if !foundSourceIdentity || !foundTagSession {
		t.Fatalf("AssumeRole companions = %+v", comps)
	}
	for _, comp := range d.CompanionActions("lambda", "CreateFunction") {
		if comp.Action == "iam:PassRole" {
			t.Fatal("iam:PassRole must be in iam-passed-roles.json, not companions")
		}
	}
	if got := d.CompanionActions("s3", "GetObject"); len(got) == 0 {
		t.Fatal("expected conditional companions for s3 GetObject")
	}
}

func TestConditionKeyPassedRoleNoAuthAndRESTHelpers(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}

	// Condition keys.
	principalArn, ok := d.ConditionKey("aws:PrincipalArn")
	if !ok || principalArn.Scope != "global" || principalArn.Global == nil || principalArn.Global.Type != "ARN" || len(principalArn.Types) != 1 || principalArn.Types[0] != "ARN" {
		t.Fatalf("aws:PrincipalArn = %+v, %v", principalArn, ok)
	}
	currentTime, ok := d.GlobalConditionKey("aws:CurrentTime")
	if !ok || !currentTime.Always || currentTime.Type != "Date" {
		t.Fatalf("aws:CurrentTime = %+v, %v", currentTime, ok)
	}
	principalType, ok := d.GlobalConditionKey("aws:PrincipalType")
	if !ok || principalType.Anonymous == nil || !*principalType.Anonymous {
		t.Fatalf("aws:PrincipalType = %+v, %v", principalType, ok)
	}
	resourceAccount, ok := d.GlobalConditionKey("aws:ResourceAccount")
	if !ok || resourceAccount.Always {
		t.Fatalf("aws:ResourceAccount = %+v, %v", resourceAccount, ok)
	}
	username, ok := d.GlobalConditionKey("aws:username")
	if !ok || username.Always || username.Anonymous == nil || *username.Anonymous {
		t.Fatalf("aws:username = %+v, %v", username, ok)
	}
	if _, ok := d.GlobalConditionKey("aws:NoSuchKey"); ok {
		t.Fatal("unknown global condition key present")
	}
	// Placeholder concrete keys resolve against the global/service tables.
	resourceTagGlobal, ok := d.ConditionKey("aws:ResourceTag/foo")
	if !ok || resourceTagGlobal.Scope != "global" || len(resourceTagGlobal.Types) != 1 || resourceTagGlobal.Types[0] != "String" {
		t.Fatalf("aws:ResourceTag/foo = %+v, %v", resourceTagGlobal, ok)
	}
	resourceTagSvc, ok := d.ConditionKey("aws:ResourceTag/foo", "sqs")
	if !ok || resourceTagSvc.Scope != "sqs" || resourceTagSvc.Global != nil ||
		len(resourceTagSvc.Types) != 1 || resourceTagSvc.Types[0] != "String" {
		t.Fatalf("aws:ResourceTag/foo (sqs) = %+v, %v", resourceTagSvc, ok)
	}
	principalTag, ok := d.ConditionKey("aws:PrincipalTag/team")
	if !ok || principalTag.Scope != "global" || len(principalTag.Types) != 1 || principalTag.Types[0] != "String" {
		t.Fatalf("aws:PrincipalTag/team = %+v, %v", principalTag, ok)
	}
	existingTag, ok := d.ConditionKey("s3:ExistingObjectTag/foo")
	if !ok || existingTag.Scope != "s3" || len(existingTag.Types) != 1 || existingTag.Types[0] != "String" {
		t.Fatalf("s3:ExistingObjectTag/foo = %+v, %v", existingTag, ok)
	}
	// Service-scoped definitions win when a namespace is supplied for
	// overlapping global/service keys.
	for _, tc := range []struct {
		key       string
		namespace string
		scope     string
	}{
		{"lambda:SourceFunctionArn", "lambda", "lambda"},
		{"lambda:SourceFunctionArn", "", "lambda"},
		{"ec2:RoleDelivery", "ec2", "ec2"},
		{"glue:ConnectionType", "glue", "glue"},
		{"aws:RequestTag/${TagKey}", "sqs", "sqs"},
		{"aws:RequestTag/team", "sqs", "sqs"},
		{"aws:RequestTag/${TagKey}", "", "global"},
	} {
		info, ok := d.ConditionKey(tc.key, tc.namespace)
		if !ok || info.Scope != tc.scope || (tc.namespace != "" && info.Global != nil) {
			t.Errorf("ConditionKey(%q, %q) = %+v, %v; want scope %q", tc.key, tc.namespace, info, ok, tc.scope)
		}
	}
	prefixKey, ok := d.ConditionKey("s3:prefix")
	if !ok || prefixKey.Scope != "s3" || len(prefixKey.Types) != 1 || prefixKey.Types[0] != "String" {
		t.Fatalf("s3:prefix = %+v, %v", prefixKey, ok)
	}
	if keys := d.ActionConditionKeys("s3:ListBucket"); !containsString(keys, "s3:prefix") {
		t.Fatalf("s3:ListBucket action keys = %v", keys)
	}
	if paths := d.RequestConditionMemberPaths("s3:ListBucket", "s3:prefix"); len(paths) != 1 || paths[0] != "Prefix" {
		t.Fatalf("s3:prefix member paths = %v", paths)
	}
	if paths := d.RequestConditionMemberPaths("s3:ListBucket", "s3:max-keys"); len(paths) != 1 || paths[0] != "MaxKeys" {
		t.Fatalf("s3:max-keys member paths = %v", paths)
	}
	if keys := d.ResourceConditionKeys("sqs", "queue"); !containsString(keys, "aws:ResourceTag/${TagKey}") {
		t.Fatalf("sqs queue resource keys = %v", keys)
	}

	// Passed roles: SAR full service principals and member-to-principal mapping.
	lambdaCreate, ok := d.PassedRolesForOperation("lambda", "CreateFunction")
	if !ok || len(lambdaCreate.PassedTo) != 1 || lambdaCreate.PassedTo[0] != "lambda.amazonaws.com" ||
		len(lambdaCreate.Roles) != 1 || lambdaCreate.Roles[0].Member != "Role" ||
		lambdaCreate.Roles[0].PassedTo != "lambda.amazonaws.com" {
		t.Fatalf("lambda CreateFunction passed roles = %+v, %v", lambdaCreate, ok)
	}
	ec2Run, ok := d.PassedRolesForOperation("ec2", "RunInstances")
	if !ok || len(ec2Run.PassedTo) != 1 || ec2Run.PassedTo[0] != "ec2.amazonaws.com" {
		t.Fatalf("ec2 RunInstances passed roles = %+v, %v", ec2Run, ok)
	}
	foundProfile := false
	for _, role := range ec2Run.Roles {
		if role.InstanceProfile && role.PassedTo == "ec2.amazonaws.com" {
			foundProfile = true
		}
	}
	if !foundProfile {
		t.Fatalf("ec2 RunInstances missing instance profile role: %+v", ec2Run.Roles)
	}
	flowLogs, ok := d.PassedRolesForOperation("ec2", "CreateFlowLogs")
	if !ok || len(flowLogs.PassedTo) != 1 || flowLogs.PassedTo[0] != "vpc-flow-logs.amazonaws.com" ||
		len(flowLogs.Roles) != 1 || flowLogs.Roles[0].Member != "DeliverLogsPermissionArn" ||
		flowLogs.Roles[0].PassedTo != "vpc-flow-logs.amazonaws.com" {
		t.Fatalf("ec2 CreateFlowLogs passed roles = %+v, %v", flowLogs, ok)
	}
	for _, role := range flowLogs.Roles {
		if role.Member == "DeliverCrossAccountRole" {
			t.Fatalf("ec2 CreateFlowLogs must exclude DeliverCrossAccountRole: %+v", flowLogs.Roles)
		}
	}
	addRole, ok := d.PassedRolesForOperation("iam", "AddRoleToInstanceProfile")
	if !ok || len(addRole.PassedTo) != 1 || addRole.PassedTo[0] != "ec2.amazonaws.com" ||
		len(addRole.Roles) != 1 || addRole.Roles[0].Member != "RoleName" ||
		addRole.Roles[0].PassedTo != "ec2.amazonaws.com" || addRole.Roles[0].InstanceProfile {
		t.Fatalf("iam AddRoleToInstanceProfile passed roles = %+v, %v", addRole, ok)
	}
	ecsTask, ok := d.PassedRolesForOperation("ecs", "RegisterTaskDefinition")
	if !ok || len(ecsTask.PassedTo) != 1 || ecsTask.PassedTo[0] != "ecs-tasks.amazonaws.com" || len(ecsTask.Roles) < 2 {
		t.Fatalf("ecs RegisterTaskDefinition passed roles = %+v, %v", ecsTask, ok)
	}
	for _, role := range ecsTask.Roles {
		if role.PassedTo != "ecs-tasks.amazonaws.com" {
			t.Fatalf("ecs RegisterTaskDefinition passedTo = %q", role.PassedTo)
		}
	}
	ecsService, ok := d.PassedRolesForOperation("ecs", "CreateService")
	if !ok || len(ecsService.PassedTo) != 2 ||
		ecsService.PassedTo[0] != "ecs-tasks.amazonaws.com" || ecsService.PassedTo[1] != "ecs.amazonaws.com" {
		t.Fatalf("ecs CreateService passed roles = %+v, %v", ecsService, ok)
	}
	roleByMember := map[string]PassedRole{}
	for _, role := range ecsService.Roles {
		roleByMember[role.Member] = role
	}
	if r := roleByMember["taskDefinition"]; !r.TaskDefinition || r.PassedTo != "ecs-tasks.amazonaws.com" {
		t.Errorf("ecs CreateService taskDefinition = %+v", r)
	}
	if r := roleByMember["role"]; r.PassedTo != "ecs.amazonaws.com" {
		t.Errorf("ecs CreateService role = %+v", r)
	}
	ecsRun, ok := d.PassedRolesForOperation("ecs", "RunTask")
	if !ok || len(ecsRun.PassedTo) != 2 {
		t.Fatalf("ecs RunTask passed roles = %+v, %v", ecsRun, ok)
	}
	ecsRunRoles := map[string]PassedRole{}
	for _, role := range ecsRun.Roles {
		ecsRunRoles[role.Member] = role
	}
	if r := ecsRunRoles["taskDefinition"]; !r.TaskDefinition || r.PassedTo != "ecs-tasks.amazonaws.com" {
		t.Errorf("ecs RunTask taskDefinition = %+v", r)
	}
	if r := ecsRunRoles["overrides.executionRoleArn"]; r.PassedTo != "ecs-tasks.amazonaws.com" {
		t.Errorf("ecs RunTask overrides.executionRoleArn = %+v", r)
	}
	if r := ecsRunRoles["volumeConfigurations[].managedEBSVolume.roleArn"]; r.PassedTo != "ecs.amazonaws.com" {
		t.Errorf("ecs RunTask managed EBS role = %+v", r)
	}
	for _, tc := range []struct {
		service, op, member, passedTo string
	}{
		{"states", "CreateStateMachine", "roleArn", "states.amazonaws.com"},
		{"events", "PutTargets", "Targets[].RoleArn", "events.amazonaws.com"},
	} {
		got, ok := d.PassedRolesForOperation(tc.service, tc.op)
		if !ok || len(got.PassedTo) != 1 || got.PassedTo[0] != tc.passedTo ||
			len(got.Roles) == 0 || got.Roles[0].Member != tc.member || got.Roles[0].PassedTo != tc.passedTo {
			t.Errorf("%s %s passed roles = %+v, %v", tc.service, tc.op, got, ok)
		}
	}
	if len(d.PassedRoles.NotRead) == 0 {
		t.Error("expected explicit passed-role notRead entries")
	}

	// No-auth and permissionless operations.
	if !d.IsNoAuthQuery("AssumeRoleWithWebIdentity") || !d.IsNoAuthQuery("AssumeRoleWithSAML") {
		t.Error("STS web identity/SAML should be no-auth query operations")
	}
	if d.IsNoAuthQuery("AssumeRole") {
		t.Error("STS AssumeRole is signed")
	}
	if !d.IsNoAuthTarget("AWSCognitoIdentityProviderService", "InitiateAuth") {
		t.Error("Cognito InitiateAuth should be no-auth target operation")
	}
	if !d.IsNoAuthREST("oidc", "CreateToken") {
		t.Error("OIDC CreateToken should be no-auth REST operation")
	}
	if !d.IsNoAuthOperation("sts", "AssumeRoleWithWebIdentity", "", "") {
		t.Error("IsNoAuthOperation missed STS web identity")
	}
	if !d.IsPermissionless("sts", "GetCallerIdentity") || !d.IsPermissionless("sts", "GetSessionToken") {
		t.Error("STS GetCallerIdentity/GetSessionToken should be permissionless")
	}
	if d.IsPermissionless("sts", "AssumeRole") {
		t.Error("STS AssumeRole should not be permissionless")
	}

	// REST routes.
	for _, op := range []string{"Invoke", "InvokeFunction"} {
		route, ok := d.RESTRouteForOperation("lambda", op)
		if !ok || route.Method != "POST" || route.RequestURI != "/2015-03-31/functions/{FunctionName}/invocations" {
			t.Fatalf("lambda %s route = %+v, %v", op, route, ok)
		}
	}
	matches := d.MatchRestRoutes("lambda", "POST", "/2015-03-31/functions/demo/invocations")
	if len(matches) == 0 || matches[0].Operation != "Invoke" || matches[0].Params["FunctionName"] != "demo" {
		t.Fatalf("lambda invoke route matches = %+v", matches)
	}
	// S3 PUT without CopyObject header selects PutObject, not CopyObject.
	s3Put, ok := d.MatchRestRoute("s3", RestRouteRequest{Method: "PUT", Path: "/my-bucket/a/b.txt"})
	if !ok || s3Put.Operation != "PutObject" || s3Put.Params["Key"] != "a/b.txt" {
		t.Fatalf("s3 PUT selected = %+v, %v", s3Put, ok)
	}
	if _, ok := d.MatchRestRoute("s3", RestRouteRequest{Method: "PUT", Path: "/my-bucket/a/b.txt"}); !ok {
		t.Fatal("s3 PUT route not found")
	}
	s3CopyMatches := d.MatchRestRoutesRequest("s3", RestRouteRequest{
		Method:  "PUT",
		Path:    "/my-bucket/a/b.txt",
		Headers: http.Header{"x-amz-copy-source": {"/src/key"}},
	})
	if len(s3CopyMatches) == 0 || s3CopyMatches[0].Operation != "CopyObject" ||
		!containsString(s3CopyMatches[0].Route.Requires.Headers, "x-amz-copy-source") {
		t.Fatalf("s3 CopyObject route matches = %+v", s3CopyMatches)
	}
	uploadPartMatches := d.MatchRestRoutesRequest("s3", RestRouteRequest{
		Method: "PUT",
		Path:   "/my-bucket/a/b.txt",
		Query:  url.Values{"partNumber": {"1"}, "uploadId": {"upload-1"}},
	})
	if len(uploadPartMatches) == 0 || uploadPartMatches[0].Operation != "UploadPart" {
		t.Fatalf("s3 UploadPart route matches = %+v", uploadPartMatches)
	}
	// Literal query suffix selects CreateMultipartUpload over plain POST.
	multipart, ok := d.MatchRestRoute("s3", RestRouteRequest{Method: "POST", Path: "/bucket/key?uploads"})
	if !ok || multipart.Operation != "CreateMultipartUpload" {
		t.Fatalf("s3 multipart upload route = %+v, %v", multipart, ok)
	}
	// Keys ending in "/" (including "/" itself) must not be truncated.
	trailingKey, ok := d.MatchRestRoute("s3", RestRouteRequest{Method: "PUT", Path: "/bucket/dir/"})
	if !ok || trailingKey.Operation != "PutObject" || trailingKey.Params["Key"] != "dir/" {
		t.Fatalf("s3 trailing-slash key route = %+v, %v", trailingKey, ok)
	}
	slashKey, ok := d.MatchRestRoute("s3", RestRouteRequest{Method: "PUT", Path: "/bucket//"})
	if !ok || slashKey.Operation != "PutObject" || slashKey.Params["Key"] != "/" {
		t.Fatalf("s3 slash key route = %+v, %v", slashKey, ok)
	}
	// S3Control routes are reachable through the s3 service's model list.
	accessPointRoute, ok := d.RESTRouteForOperation("s3", "CreateAccessPoint")
	if !ok || accessPointRoute.Method != "PUT" || accessPointRoute.RequestURI != "/v20180820/accesspoint/{name}" {
		t.Fatalf("s3 CreateAccessPoint route = %+v, %v", accessPointRoute, ok)
	}
	accessPointMatch, ok := d.MatchRestRoute("s3", RestRouteRequest{Method: "PUT", Path: "/v20180820/accesspoint/my-ap"})
	if !ok || accessPointMatch.Model != "s3control" || accessPointMatch.Operation != "CreateAccessPoint" ||
		accessPointMatch.Params["name"] != "my-ap" {
		t.Fatalf("s3control access point route match = %+v, %v", accessPointMatch, ok)
	}

	// Route specificity: literal route wins over parameter route.
	mini := &Data{RestRoutes: &RestRoutes{
		Models: map[string]RestModel{
			"mini": {
				Operations: map[string]RestOperation{
					"Param":   {Method: "GET", RequestURI: "/things/{id}"},
					"Literal": {Method: "GET", RequestURI: "/things/special"},
				},
			},
		},
	}}
	miniMatches := mini.MatchRestRoutes("mini", "GET", "/things/special")
	if len(miniMatches) != 2 || miniMatches[0].Operation != "Literal" || miniMatches[1].Params["id"] != "special" {
		t.Fatalf("route specificity matches = %+v", miniMatches)
	}

	// Resource type and namespace lists.
	if formats := d.ARNFormats("sqs", "queue"); len(formats) != 1 || formats[0] != "arn:${Partition}:sqs:${Region}:${Account}:${QueueName}" {
		t.Fatalf("sqs queue ARN formats = %v", formats)
	}
	rt, ok := d.ResourceType("sqs", "queue")
	if !ok || len(rt.ARNFormats) != 1 || !containsString(rt.ConditionKeys, "aws:ResourceTag/${TagKey}") {
		t.Fatalf("sqs queue resource type = %+v, %v", rt, ok)
	}
	namespaces := d.Namespaces()
	if !containsString(namespaces, "cloudwatch") || containsString(namespaces, "monitoring") {
		t.Fatal("service namespaces must use IAM namespace cloudwatch, not credential scope monitoring")
	}
	for i := 1; i < len(namespaces); i++ {
		if namespaces[i-1] >= namespaces[i] {
			t.Fatalf("service namespaces not sorted at %d", i)
		}
	}
}

func findInventoryCSV(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	rel := filepath.Join("docs", "aws", "conformance", "inventory.csv")
	for {
		candidate := filepath.Join(dir, rel)
		if _, err := os.Stat(candidate); err == nil {
			return candidate
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not find %s above working directory", rel)
		}
		dir = parent
	}
}

func TestInventoryCoverage(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	path := findInventoryCSV(t)
	f, err := os.Open(path)
	if err != nil {
		t.Fatalf("open inventory %s: %v", path, err)
	}
	defer f.Close()
	rows, err := csv.NewReader(f).ReadAll()
	if err != nil {
		t.Fatalf("read inventory: %v", err)
	}
	if len(rows) < 2 || rows[0][0] != "service" {
		t.Fatalf("unexpected inventory header: %v", rows[:1])
	}
	serviceIdx, operationIdx := -1, -1
	for i, col := range rows[0] {
		switch col {
		case "service":
			serviceIdx = i
		case "operation":
			operationIdx = i
		}
	}
	if serviceIdx < 0 || operationIdx < 0 {
		t.Fatal("inventory missing service/operation columns")
	}
	var ops []OperationKey
	for _, row := range rows[1:] {
		ops = append(ops, OperationKey{Service: row[serviceIdx], Operation: row[operationIdx]})
	}
	if len(ops) == 0 {
		t.Fatal("inventory has no operations")
	}
	for _, op := range ops {
		if d.IsMapped(op.Service, op.Operation) {
			continue
		}
		reason, ok := d.KnownUnmappedReason(op.Service, op.Operation)
		if !ok || strings.TrimSpace(reason) == "" {
			t.Errorf("inventory operation %s:%s is neither mapped nor explicitly known-unmapped", op.Service, op.Operation)
		}
	}
	if gaps := d.UncoveredOperations(ops); len(gaps) != 0 {
		t.Fatalf("uncovered operations: %+v", gaps)
	}
	known := d.KnownUnmappedOperations()
	for key := range known {
		if _, mapped := d.RequestResources.Operations[key]; mapped {
			t.Errorf("known-unmapped operation %q is also mapped", key)
		}
	}
	for _, key := range []string{"ecr:DescribeRepositoriesForReplication", "lambda:GetFunctionCodeZip", "lambda:GetLayerCodeZip"} {
		if _, ok := known[key]; !ok {
			t.Errorf("expected %q in known-unmapped list", key)
		}
	}
}

func cloneEmbeddedFS(t *testing.T) fstest.MapFS {
	t.Helper()
	out := fstest.MapFS{}
	entries, err := fs.ReadDir(embeddedFS, ".")
	if err != nil {
		t.Fatalf("read embedded dir: %v", err)
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		raw, err := fs.ReadFile(embeddedFS, entry.Name())
		if err != nil {
			t.Fatalf("read embedded %s: %v", entry.Name(), err)
		}
		out[entry.Name()] = &fstest.MapFile{Data: append([]byte(nil), raw...)}
	}
	return out
}

func refreshChecksums(t *testing.T, fsys fstest.MapFS) {
	t.Helper()
	raw := fsys[ChecksumFile].Data
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		t.Fatalf("parse checksums: %v", err)
	}
	files, ok := doc["files"].(map[string]any)
	if !ok {
		t.Fatal("checksums files missing")
	}
	for _, name := range TableFiles() {
		entry, ok := fsys[name]
		if !ok {
			continue
		}
		sum := sha256.Sum256(entry.Data)
		files[name] = hex.EncodeToString(sum[:])
	}
	updated, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		t.Fatalf("marshal checksums: %v", err)
	}
	fsys[ChecksumFile].Data = append(updated, '\n')
}

func TestLoadFromFSRejectsCorruptionAndMalformedTables(t *testing.T) {
	cases := []struct {
		name    string
		mutate  func(t *testing.T, fsys fstest.MapFS)
		wantErr string
	}{
		{
			name: "checksum mismatch",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				fsys["iam-service-namespaces.json"].Data = append(fsys["iam-service-namespaces.json"].Data, ' ')
			},
			wantErr: "checksum mismatch",
		},
		{
			name: "malformed JSON",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				fsys["known-unmapped.json"].Data = []byte(`{"_source":`)
				refreshChecksums(t, fsys)
			},
			wantErr: "known-unmapped.json",
		},
		{
			name: "unsorted object keys",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				fsys["known-unmapped.json"].Data = []byte(`{"operations":{},"_source":{}}`)
				refreshChecksums(t, fsys)
			},
			wantErr: "not sorted",
		},
		{
			name: "duplicate object keys",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				fsys["known-unmapped.json"].Data = []byte(`{"_source":{},"_source":{}}`)
				refreshChecksums(t, fsys)
			},
			wantErr: "duplicate object key",
		},
		{
			name: "unknown field",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				var doc map[string]any
				if err := json.Unmarshal(fsys["known-unmapped.json"].Data, &doc); err != nil {
					t.Fatal(err)
				}
				doc["bogus"] = true
				raw, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				fsys["known-unmapped.json"].Data = append(raw, '\n')
				refreshChecksums(t, fsys)
			},
			wantErr: "unknown field",
		},
		{
			name: "unsorted namespace list",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				var doc map[string]any
				if err := json.Unmarshal(fsys["iam-service-namespaces.json"].Data, &doc); err != nil {
					t.Fatal(err)
				}
				list := doc["serviceNamespaces"].([]any)
				list[0], list[1] = list[1], list[0]
				raw, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				fsys["iam-service-namespaces.json"].Data = append(raw, '\n')
				refreshChecksums(t, fsys)
			},
			wantErr: "not sorted",
		},
		{
			name: "known-unmapped operation is mapped",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				var doc map[string]any
				if err := json.Unmarshal(fsys["known-unmapped.json"].Data, &doc); err != nil {
					t.Fatal(err)
				}
				ops := doc["operations"].(map[string]any)
				ops["sqs:SendMessage"] = "should not be both mapped and unmapped"
				raw, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				fsys["known-unmapped.json"].Data = append(raw, '\n')
				refreshChecksums(t, fsys)
			},
			wantErr: "also mapped",
		},
		{
			name: "missing checksum entry",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				var doc map[string]any
				if err := json.Unmarshal(fsys[ChecksumFile].Data, &doc); err != nil {
					t.Fatal(err)
				}
				files := doc["files"].(map[string]any)
				delete(files, "known-unmapped.json")
				raw, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				fsys[ChecksumFile].Data = append(raw, '\n')
			},
			wantErr: "missing checksum",
		},
		{
			name: "unexpected checksum entry",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				var doc map[string]any
				if err := json.Unmarshal(fsys[ChecksumFile].Data, &doc); err != nil {
					t.Fatal(err)
				}
				files := doc["files"].(map[string]any)
				files["unexpected.json"] = strings.Repeat("0", 64)
				raw, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				fsys[ChecksumFile].Data = append(raw, '\n')
			},
			wantErr: "unexpected file entry",
		},
		{
			name: "unsupported checksum algorithm",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				var doc map[string]any
				if err := json.Unmarshal(fsys[ChecksumFile].Data, &doc); err != nil {
					t.Fatal(err)
				}
				doc["algorithm"] = "md5"
				raw, err := json.MarshalIndent(doc, "", "  ")
				if err != nil {
					t.Fatal(err)
				}
				fsys[ChecksumFile].Data = append(raw, '\n')
			},
			wantErr: "unsupported checksum algorithm",
		},
		{
			name: "missing table",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				delete(fsys, "known-unmapped.json")
			},
			wantErr: "read known-unmapped.json",
		},
		{
			name: "trailing JSON",
			mutate: func(t *testing.T, fsys fstest.MapFS) {
				fsys["known-unmapped.json"].Data = append(fsys["known-unmapped.json"].Data, []byte("\n{}\n")...)
				refreshChecksums(t, fsys)
			},
			wantErr: "trailing data",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fsys := cloneEmbeddedFS(t)
			tc.mutate(t, fsys)
			if _, err := LoadFromFS(fsys); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("LoadFromFS() error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}

func TestValidateInMemoryAndJSONKeyOrder(t *testing.T) {
	if err := validateJSONKeyOrder([]byte(`{"a":1,"b":[{"x":1,"y":2}]}`)); err != nil {
		t.Fatalf("valid JSON flagged: %v", err)
	}
	if err := validateJSONKeyOrder([]byte(`{"b":1,"a":2}`)); err == nil {
		t.Fatal("unsorted JSON accepted")
	}
	if err := validateJSONKeyOrder([]byte(`{"a":1,"a":2}`)); err == nil {
		t.Fatal("duplicate JSON keys accepted")
	}
	if err := validateJSONKeyOrder([]byte(`{"a":1} trailing`)); err == nil {
		t.Fatal("trailing data accepted")
	}

	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	broken := *d
	namespaces := *d.ServiceNamespaces
	namespaces.ServiceNamespaces = append([]string(nil), d.ServiceNamespaces.ServiceNamespaces...)
	namespaces.ServiceNamespaces[0], namespaces.ServiceNamespaces[1] = namespaces.ServiceNamespaces[1], namespaces.ServiceNamespaces[0]
	broken.ServiceNamespaces = &namespaces
	if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), "not sorted") {
		t.Fatalf("Validate() with unsorted namespaces = %v", err)
	}
	var nilData *Data
	if err := nilData.Validate(); err == nil {
		t.Fatal("nil Data validated")
	}

	// Passed-role PassedTo values must belong to the operation's passedTo list.
	passedCopy := *d
	passedRolesCopy := *d.PassedRoles
	passedRolesCopy.Operations = make(map[string]PassedRoleOperation, len(d.PassedRoles.Operations))
	for key, op := range d.PassedRoles.Operations {
		roles := append([]PassedRole(nil), op.Roles...)
		passedRolesCopy.Operations[key] = PassedRoleOperation{
			PassedTo: append([]string(nil), op.PassedTo...),
			Roles:    roles,
		}
	}
	op := passedRolesCopy.Operations["lambda:CreateFunction"]
	op.Roles[0].PassedTo = "ec2.amazonaws.com"
	passedRolesCopy.Operations["lambda:CreateFunction"] = op
	passedCopy.PassedRoles = &passedRolesCopy
	if err := passedCopy.Validate(); err == nil || !strings.Contains(err.Error(), "not in passedTo list") {
		t.Fatalf("Validate() with mismatched passedTo = %v", err)
	}
}

func TestReturnedOnlyIfMetadata(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if d.ReturnedOnlyIf == nil {
		t.Fatal("ReturnedOnlyIf table not loaded")
	}
	if got := d.ReturnedOnlyIf.Source.Generator; got != "tools/aws/iamdata/generate.py" {
		t.Fatalf("unexpected returned-only generator: %q", got)
	}
	if got := d.ReturnedOnlyIf.Source.BotocoreVersion; got != "1.44.22" {
		t.Fatalf("unexpected returned-only botocore version: %q", got)
	}
	if got := d.ReturnedOnlyIf.Source.BotocoreSource; got != "pinned-wheel" {
		t.Fatalf("unexpected returned-only botocore source: %q", got)
	}
	if _, ok := d.Checksum("iam-returned-only-if.json"); !ok {
		t.Fatal("missing checksum for iam-returned-only-if.json")
	}

	lambdaFields := d.ReturnedOnlyFields("lambda", "GetFunction")
	byPath := map[string]ReturnedOnlyIfField{}
	for _, field := range lambdaFields {
		byPath[field.Path] = field
	}
	if field, ok := byPath["Tags"]; !ok || field.Action != "lambda:ListTags" || field.In != "body" ||
		field.WireName != "Tags" || field.Source != "aws-service-reference+botocore-documentation" ||
		field.Evidence == "" {
		t.Fatalf("lambda GetFunction Tags field = %+v", field)
	}
	if field, ok := byPath["Configuration.Tags"]; !ok || field.Action != "lambda:ListTags" ||
		field.WireName != "Tags" || field.Source != "service-specific" {
		t.Fatalf("lambda GetFunction Configuration.Tags field = %+v", field)
	}
	if fields := d.ReturnedOnlyFields("lambda", "GetFunctionConfiguration"); len(fields) != 1 ||
		fields[0].Path != "Tags" || fields[0].Action != "lambda:ListTags" {
		t.Fatalf("lambda GetFunctionConfiguration fields = %+v", fields)
	}

	for _, op := range []string{"GetObject", "HeadObject"} {
		fields := d.ReturnedOnlyFields("s3", op)
		got := map[string]ReturnedOnlyIfField{}
		for _, f := range fields {
			got[f.Path] = f
		}
		for path, wantAction := range map[string]string{
			"ObjectLockMode":            "s3:GetObjectRetention",
			"ObjectLockRetainUntilDate": "s3:GetObjectRetention",
			"ObjectLockLegalHoldStatus": "s3:GetObjectLegalHold",
			"TagCount":                  "s3:GetObjectTagging",
		} {
			field, ok := got[path]
			if !ok || field.Action != wantAction || field.In != "header" || field.WireName == "" {
				t.Errorf("s3 %s %s field = %+v, want action %s", op, path, field, wantAction)
			}
		}
	}
	if fields := d.ReturnedOnlyFieldsForPath("s3", "HeadObject", "ObjectLockMode"); len(fields) != 1 ||
		fields[0].WireName != "x-amz-object-lock-mode" {
		t.Fatalf("s3 HeadObject ObjectLockMode lookup = %+v", fields)
	}
	if fields := d.ReturnedOnlyFieldsForAction("s3", "GetObject", "s3:GetObjectRetention"); len(fields) == 0 {
		t.Fatal("expected S3 GetObject retention-gated fields")
	}
	secretFields := d.ReturnedOnlyFields("secretsmanager", "BatchGetSecretValue")
	if len(secretFields) != 2 {
		t.Fatalf("secretsmanager BatchGetSecretValue fields = %+v", secretFields)
	}
	for _, field := range secretFields {
		if field.Action != "secretsmanager:GetSecretValue" || field.In != "body" ||
			field.ResourcePath != "ARN" || field.WireName == "" {
			t.Errorf("secretsmanager BatchGetSecretValue field = %+v", field)
		}
	}
	if fields := d.ReturnedOnlyFields("iam", "ListPolicyVersions"); fields != nil {
		t.Fatalf("iam ListPolicyVersions must not carry returnedOnlyIf metadata: %+v", fields)
	}
	if fields := d.ReturnedOnlyFields("sqs", "SendMessage"); fields != nil {
		t.Fatalf("unexpected returnedOnlyIf fields for sqs SendMessage: %+v", fields)
	}
	ops := d.ReturnedOnlyOperations()
	if !containsString(ops, "lambda:GetFunction") || !containsString(ops, "s3:GetObject") ||
		!containsString(ops, "secretsmanager:BatchGetSecretValue") || containsString(ops, "iam:ListPolicyVersions") {
		t.Fatalf("ReturnedOnlyOperations = %v", ops)
	}

	// Validation rejects unsorted, duplicate, unknown-source, and unmapped op entries.
	broken := *d
	ro := *d.ReturnedOnlyIf
	ro.Operations = make(map[string]ReturnedOnlyIfOperation, len(d.ReturnedOnlyIf.Operations))
	for key, op := range d.ReturnedOnlyIf.Operations {
		fields := append([]ReturnedOnlyIfField(nil), op.Fields...)
		ro.Operations[key] = ReturnedOnlyIfOperation{Fields: fields}
	}
	broken.ReturnedOnlyIf = &ro
	op := ro.Operations["lambda:GetFunction"]
	op.Fields[0], op.Fields[1] = op.Fields[1], op.Fields[0]
	ro.Operations["lambda:GetFunction"] = op
	if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), "not sorted") {
		t.Fatalf("Validate() with unsorted returned-only fields = %v", err)
	}
	op = ro.Operations["lambda:GetFunction"]
	op.Fields[0], op.Fields[1] = op.Fields[1], op.Fields[0]
	op.Fields[0].Source = "unknown-source"
	ro.Operations["lambda:GetFunction"] = op
	if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), "invalid source") {
		t.Fatalf("Validate() with invalid returned-only source = %v", err)
	}
	op.Fields[0].Source = "service-specific"
	ro.Operations["lambda:GetFunction"] = op
	ro.Operations["lambda:NoSuchOperation"] = ReturnedOnlyIfOperation{
		Fields: []ReturnedOnlyIfField{{
			Action: "lambda:ListTags", Evidence: "x", In: "body", Path: "Tags",
			Source: "service-specific", WireName: "Tags",
		}},
	}
	if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), "not mapped") {
		t.Fatalf("Validate() with unmapped returned-only operation = %v", err)
	}
}

func cloneReturnedOnlyData(t *testing.T, d *Data) *Data {
	t.Helper()
	cp := *d
	ro := *d.ReturnedOnlyIf
	ro.Operations = make(map[string]ReturnedOnlyIfOperation, len(d.ReturnedOnlyIf.Operations))
	for key, op := range d.ReturnedOnlyIf.Operations {
		fields := append([]ReturnedOnlyIfField(nil), op.Fields...)
		ro.Operations[key] = ReturnedOnlyIfOperation{Fields: fields}
	}
	cp.ReturnedOnlyIf = &ro
	return &cp
}

func TestReturnedOnlyIfValidationRejectsMalformedMetadata(t *testing.T) {
	d, err := Load()
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	cases := []struct {
		name    string
		mutate  func(*Data)
		wantErr string
	}{
		{
			name: "malformed field path",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"]
				op.Fields[0].Path = "SecretValues..SecretString"
				x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"] = op
			},
			wantErr: "invalid field path",
		},
		{
			name: "collection field missing resourcePath",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"]
				op.Fields[0].ResourcePath = ""
				x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"] = op
			},
			wantErr: "requires resourcePath",
		},
		{
			name: "invalid resourcePath",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"]
				op.Fields[0].ResourcePath = "ARN[]"
				x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"] = op
			},
			wantErr: "invalid resourcePath",
		},
		{
			name: "unknown action",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"]
				op.Fields[0].Action = "secretsmanager:NoSuchAction"
				x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"] = op
			},
			wantErr: "not a known authorized action",
		},
		{
			name: "malformed action",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"]
				op.Fields[0].Action = "bad-action"
				x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"] = op
			},
			wantErr: "invalid action",
		},
		{
			name: "automatic action not in operation actions",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["lambda:GetFunctionConfiguration"]
				op.Fields[0].Source = "aws-service-reference+botocore-documentation"
				x.ReturnedOnlyIf.Operations["lambda:GetFunctionConfiguration"] = op
			},
			wantErr: "not in the operation's AuthorizedActions",
		},
		{
			name: "invalid header wireName",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["s3:GetObject"]
				op.Fields[0].WireName = "bad header"
				x.ReturnedOnlyIf.Operations["s3:GetObject"] = op
			},
			wantErr: "invalid header wireName",
		},
		{
			name: "invalid body wireName",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"]
				op.Fields[0].WireName = "bad name"
				x.ReturnedOnlyIf.Operations["secretsmanager:BatchGetSecretValue"] = op
			},
			wantErr: "invalid body wireName",
		},
		{
			name: "wildcard header path",
			mutate: func(x *Data) {
				op := x.ReturnedOnlyIf.Operations["s3:GetObject"]
				op.Fields[0].Path = "Map.*.Header"
				op.Fields[0].ResourcePath = "ARN"
				x.ReturnedOnlyIf.Operations["s3:GetObject"] = op
			},
			wantErr: "header field",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			broken := cloneReturnedOnlyData(t, d)
			tc.mutate(broken)
			if err := broken.Validate(); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("Validate() error = %v, want containing %q", err, tc.wantErr)
			}
		})
	}
}
