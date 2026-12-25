package authz

import (
	"fmt"
	"strings"

	"jaiscloud/internal/aws/authz/data"
)

// builtinOperationLookup maps the operations of services not present in the
// generated request-resource table. Lake Formation's two served operations are
// account-level data lake settings on the catalog resource.
func builtinOperationLookup(namespace, action string) (data.OperationLookup, bool) {
	switch namespace {
	case "lakeformation":
		switch action {
		case "PutDataLakeSettings", "GetDataLakeSettings":
			return data.OperationLookup{
				Namespace: "lakeformation",
				Operation: action,
				Mapping: data.OperationMapping{
					Action:        "lakeformation:" + action,
					Actions:       []string{"lakeformation:" + action},
					ResourceTypes: []string{"catalog"},
					Resources: []data.ResourceRef{{
						Type:       "catalog",
						ARNFormats: []string{"arn:${Partition}:lakeformation:${Region}:${Account}:catalog"},
					}},
				},
			}, true
		}
	case "guardduty":
		switch action {
		case "CreateMalwareProtectionPlan", "GetMalwareProtectionPlan",
			"UpdateMalwareProtectionPlan", "DeleteMalwareProtectionPlan",
			"ListMalwareProtectionPlans", "TagResource", "UntagResource",
			"ListTagsForResource":
			return data.OperationLookup{
				Namespace: "guardduty",
				Operation: action,
				Mapping: data.OperationMapping{
					Action:  "guardduty:" + action,
					Actions: []string{"guardduty:" + action},
				},
			}, true
		}
	}
	return data.OperationLookup{}, false
}

// sweepCompanionApplies encodes the conditionally-required companion rules
// for the services swept in IAM12. The boolean pair is (handled, applies); a
// handled=false result falls back to the generic table member heuristic.
func sweepCompanionApplies(ctx ResourceContext, comp data.CompanionAction) (handled, applies bool) {
	switch ctx.Namespace {
	case "ecs":
		switch comp.Action {
		case "ecs:PutClusterCapacityProviders":
			// Capacity-provider operations only require the cluster capacity
			// provider permission when a cluster is named in the request.
			if strings.TrimSpace(memberValue(ctx, "cluster")) == "" {
				return true, false
			}
			return true, true
		case "ecs:TagResource":
			return true, requestHasTags(ctx)
		}
	case "eks":
		switch comp.Action {
		case "eks:CreateAccessEntry":
			// Creating a cluster creates an access entry for the creator
			// unless accessConfig.bootstrapClusterCreatorAdminPermissions is
			// explicitly false.
			for _, v := range memberValues(ctx, "accessConfig.bootstrapClusterCreatorAdminPermissions") {
				if strings.EqualFold(strings.TrimSpace(v), "false") {
					return true, false
				}
			}
			return true, true
		case "eks:TagResource":
			return true, requestHasTags(ctx)
		}
	case "rds":
		return rdsCompanionApplies(ctx, comp)
	case "redshift":
		switch comp.Action {
		case "redshift:CreateClusterSnapshot":
			if ctx.Operation == "DeleteCluster" {
				return true, strings.TrimSpace(memberValue(ctx, "FinalClusterSnapshotIdentifier")) != ""
			}
		case "redshift:CreateTags", "redshift:AddTagsToResource":
			return true, requestHasTags(ctx)
		}
	case "elasticache":
		switch comp.Action {
		case "elasticache:CreateSnapshot":
			return true, strings.TrimSpace(memberValue(ctx, "FinalSnapshotIdentifier")) != ""
		case "elasticache:AddTagsToResource":
			return true, requestHasTags(ctx)
		}
	case "apigateway":
		return apiGatewayCompanionApplies(ctx, comp)
	case "glue":
		switch comp.Action {
		case "glue:TagResource":
			return true, requestHasTags(ctx)
		case "glue:DescribeConnectionType":
			return true, anyMemberPresent(ctx,
				"ConnectionInput.ConnectionType",
				"ConnectionInput.ConnectionProperties",
				"ConnectionInput.ConnectionProperties.*",
				"ConnectionType")
		case "glue:PassConnection":
			return true, anyMemberPresent(ctx,
				"TableInput.FederatedTable.ConnectionName",
				"TableInput.FederatedTable.ConnectionType",
				"DatabaseInput.FederatedDatabase.ConnectionName",
				"DatabaseInput.FederatedDatabase.ConnectionType")
		}
	case "emr-containers":
		switch comp.Action {
		case "emr-containers:TagResource":
			return true, requestHasTags(ctx)
		case "emr-containers:DescribeJobTemplate":
			return true, strings.TrimSpace(memberValue(ctx, "jobTemplateId", "jobTemplateArn")) != ""
		}
	case "ses":
		// SES send variants are not unconditionally required companions;
		// only the request's own send action applies.
		switch comp.Action {
		case "ses:SendRawEmail", "ses:SendTemplatedEmail":
			return true, false
		}
	}
	return false, false
}

func rdsCompanionApplies(ctx ResourceContext, comp data.CompanionAction) (bool, bool) {
	switch comp.Action {
	case "rds:AddTagsToResource", "rds:AddTags":
		return true, requestHasTags(ctx)
	case "rds:CreateDBSnapshot":
		switch ctx.Operation {
		case "DeleteDBInstance", "StopDBInstance":
			snap := memberValue(ctx, "DBSnapshotIdentifier", "FinalDBSnapshotIdentifier")
			return true, strings.TrimSpace(snap) != ""
		}
		return true, false
	case "rds:CreateDBClusterSnapshot":
		if ctx.Operation == "DeleteDBCluster" {
			return true, strings.TrimSpace(memberValue(ctx, "FinalDBSnapshotIdentifier")) != ""
		}
		return true, false
	case "rds:AddRoleToDBCluster":
		return true, anyMemberPresent(ctx,
			"AssociatedRoles[].RoleArn",
			"AssociatedRoles",
			"ClusterScalabilityType")
	case "rds:EnableVpcNetworking", "rds:EnableInternetAccessGateway":
		return true, anyMemberPresent(ctx,
			"EnableVPCNetworking",
			"EnableInternetAccessGateway",
			"EnableCloudwatchLogsExports[]",
			"EnableGlobalWriteForwarding",
			"EnableHttpEndpoint",
			"EnableIAMDatabaseAuthentication",
			"EnableLimitlessDatabase",
			"EnableLocalWriteForwarding",
			"EnablePerformanceInsights",
			"CloudwatchLogsExportConfiguration.EnableLogTypes[]")
	case "rds:DisableVpcNetworking", "rds:DisableInternetAccessGateway":
		return true, anyMemberPresent(ctx,
			"DisableVpcNetworking",
			"DisableInternetAccessGateway",
			"CloudwatchLogsExportConfiguration.DisableLogTypes[]")
	case "rds:CreateTenantDatabase":
		return true, anyMemberPresent(ctx, "DatabaseInsightsMode", "TenantDatabaseName")
	case "rds:DeleteTenantDatabase":
		return true, anyMemberPresent(ctx, "DeleteAutomatedBackups", "TenantDatabaseName")
	case "rds:ModifyDBInstance":
		return true, false
	case "rds:CreateDBInstance":
		return true, false
	case "rds:DeleteDBInstance":
		return true, anyMemberPresent(ctx, "DeleteDBInstances", "DeleteAutomatedBackups")
	case "rds:CopyCustomDBEngineVersion":
		return true, anyMemberPresent(ctx, "Engine", "EngineVersion")
	case "rds:AddRoleToDBInstance":
		return true, anyMemberPresent(ctx, "AssociatedRoles[].RoleArn", "AssociatedRoles")
	}
	// Multiple-member conditions in the RDS table are alternatives (any of
	// the listed feature members enables the companion), not a conjunction.
	if len(comp.Members) > 0 {
		return true, anyMemberPresent(ctx, comp.Members...)
	}
	return false, false
}

func apiGatewayCompanionApplies(ctx ResourceContext, comp data.CompanionAction) (bool, bool) {
	switch comp.Action {
	case "apigateway:PUT":
		switch ctx.Operation {
		case "TagResource":
			return true, true
		case "CreateRestApi", "CreateApiKey", "CreateDomainName", "CreateStage", "CreateUsagePlan", "CreateVpcLink":
			return true, requestHasTags(ctx)
		}
		return true, false
	case "apigateway:POST", "apigateway:PATCH":
		if ctx.Operation == "TagResource" || ctx.Operation == "UntagResource" {
			return true, true
		}
		return true, false
	case "apigateway:UpdateRestApiPolicy":
		return true, strings.TrimSpace(memberValue(ctx, "policy", "Policy")) != ""
	case "apigateway:UpdateDomainNamePolicy", "apigateway:UpdateDomainNameManagementPolicy":
		return true, strings.TrimSpace(memberValue(ctx, "policy", "Policy")) != ""
	case "apigateway:AddCertificateToDomain":
		return true, anyMemberPresent(ctx,
			"certificateArn", "certificateBody", "certificateChain",
			"certificateName", "certificatePrivateKey")
	case "apigateway:RemoveCertificateFromDomain":
		if ctx.Operation == "DeleteDomainName" {
			return true, true
		}
		return true, anyMemberPresent(ctx, "certificateArn", "certificateName")
	}
	return false, false
}

func filterResolvedByType(resolved []ResolvedResource, types ...string) []ResolvedResource {
	var out []ResolvedResource
	for _, r := range resolved {
		for _, t := range types {
			if strings.EqualFold(r.Type, t) {
				out = append(out, r)
				break
			}
		}
	}
	return out
}

// companionResourcesFor returns the resource(s) a companion action must be
// authorized on. Primary action resources are kept distinct from companion
// targets (tagged/created resources, referenced connections, final snapshots,
// job templates, clusters for capacity provider updates, etc.).
func companionResourcesFor(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) []ResolvedResource {
	switch ctx.Namespace {
	case "rds":
		if out, done := rdsCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "redshift":
		if out, done := redshiftCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "elasticache":
		if out, done := elasticacheCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "glue":
		if out, done := glueCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "emr-containers":
		if out, done := emrContainersCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "ecs":
		if out, done := ecsCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "eks":
		if out, done := eksCompanionResources(ctx, comp, resolved); done {
			return out
		}
	case "ec2":
		if comp.Action == "ec2:CreateTags" {
			if out := ec2TagSpecificationTargets(ctx); len(out) > 0 {
				return out
			}
			return tagOnCreateTarget(ctx, resolved)
		}
	case "emr":
		if comp.Action == "elasticmapreduce:AddTags" {
			return tagOnCreateTarget(ctx, resolved)
		}
	}
	if isTaggingAction(comp.Action) {
		return tagOnCreateTarget(ctx, resolved)
	}
	return resolved
}

func scanNumberedParamValues(ctx ResourceContext, key, suffix string) []string {
	if ctx.Members == nil {
		return nil
	}
	params := ctx.Members.RawParams()
	if params == nil {
		return nil
	}
	var out []string
	for k, v := range params {
		lk := strings.ToLower(k)
		lkey := strings.ToLower(key)
		if !strings.HasPrefix(lk, lkey+".") {
			continue
		}
		if suffix != "" {
			lsuf := strings.ToLower(suffix)
			if !strings.HasSuffix(lk, lsuf) {
				continue
			}
		}
		switch x := v.(type) {
		case string:
			if x != "" {
				out = append(out, x)
			}
		case []string:
			out = append(out, x...)
		case []any:
			for _, item := range x {
				if s, ok := item.(string); ok && s != "" {
					out = append(out, s)
				}
			}
		}
	}
	return dedupeStrings(out)
}

func ec2TagSpecificationTargets(ctx ResourceContext) []ResolvedResource {
	part, region, account := requestTriple(ctx)
	var types []string
	types = append(types, memberValues(ctx, "TagSpecifications[].ResourceType")...)
	types = append(types, scanNumberedParamValues(ctx, "TagSpecification", ".ResourceType")...)
	if raw := ctx.Members.RawParams(); raw != nil {
		for k, v := range raw {
			if !strings.EqualFold(k, "TagSpecifications") && !strings.EqualFold(k, "TagSpecification") {
				continue
			}
			walkResourceTypes(v, &types)
		}
	}
	types = dedupeStrings(types)
	var out []ResolvedResource
	for _, rt := range types {
		rt = strings.ToLower(strings.TrimSpace(rt))
		if rt == "" {
			continue
		}
		var arn string
		switch rt {
		case "snapshot":
			arn = fmt.Sprintf("arn:%s:ec2:%s::snapshot/*", part, region)
		case "image":
			arn = fmt.Sprintf("arn:%s:ec2:%s::image/*", part, region)
		default:
			arn = fmt.Sprintf("arn:%s:ec2:%s:%s:%s/*", part, region, account, rt)
		}
		out = append(out, res(arn, rt, "ec2"))
	}
	return dedupeResources(out)
}

func walkResourceTypes(v any, out *[]string) {
	switch x := v.(type) {
	case map[string]any:
		for k, val := range x {
			if strings.EqualFold(k, "ResourceType") {
				if s, ok := val.(string); ok && s != "" {
					*out = append(*out, s)
				}
				continue
			}
			walkResourceTypes(val, out)
		}
	case []any:
		for _, item := range x {
			walkResourceTypes(item, out)
		}
	case []map[string]any:
		for _, item := range x {
			walkResourceTypes(item, out)
		}
	}
}

func rdsCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	buildSnapshot := func(name string) []ResolvedResource {
		name = strings.TrimSpace(name)
		if name == "" {
			return nil
		}
		if isARN(name) {
			return []ResolvedResource{res(name, "snapshot", "rds")}
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:rds:%s:%s:snapshot:%s", part, region, account, name), "snapshot", "rds")}
	}
	switch comp.Action {
	case "rds:AddTagsToResource", "rds:AddTags":
		return tagOnCreateTarget(ctx, resolved), true
	case "rds:CreateDBSnapshot":
		return buildSnapshot(memberValue(ctx, "DBSnapshotIdentifier", "FinalDBSnapshotIdentifier")), true
	case "rds:CreateDBClusterSnapshot":
		name := strings.TrimSpace(memberValue(ctx, "FinalDBSnapshotIdentifier"))
		if name == "" {
			return nil, true
		}
		if isARN(name) {
			return []ResolvedResource{res(name, "cluster-snapshot", "rds")}, true
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:rds:%s:%s:cluster-snapshot:%s", part, region, account, name), "cluster-snapshot", "rds")}, true
	case "rds:ModifyDBInstance", "rds:DeleteDBInstance", "rds:CreateDBInstance", "rds:AddRoleToDBInstance":
		if out := filterResolvedByType(resolved, "db"); len(out) > 0 {
			return out, true
		}
		if id := memberValue(ctx, "DBInstanceIdentifier"); id != "" {
			if isARN(id) {
				return []ResolvedResource{res(id, "db", "rds")}, true
			}
			return []ResolvedResource{res(fmt.Sprintf("arn:%s:rds:%s:%s:db:%s", part, region, account, id), "db", "rds")}, true
		}
		return nil, true
	case "rds:AddRoleToDBCluster", "rds:EnableVpcNetworking", "rds:DisableVpcNetworking",
		"rds:EnableInternetAccessGateway", "rds:DisableInternetAccessGateway":
		if out := filterResolvedByType(resolved, "cluster"); len(out) > 0 {
			return out, true
		}
		if id := memberValue(ctx, "DBClusterIdentifier"); id != "" {
			if isARN(id) {
				return []ResolvedResource{res(id, "cluster", "rds")}, true
			}
			return []ResolvedResource{res(fmt.Sprintf("arn:%s:rds:%s:%s:cluster:%s", part, region, account, id), "cluster", "rds")}, true
		}
		return nil, true
	case "rds:CreateTenantDatabase":
		if out := filterResolvedByType(resolved, "cluster", "db"); len(out) > 0 {
			return out[:1], true
		}
		return nil, true
	case "rds:DeleteTenantDatabase":
		if out := filterResolvedByType(resolved, "db"); len(out) > 0 {
			return out, true
		}
		return nil, true
	case "rds:CopyCustomDBEngineVersion":
		return nil, true
	}
	return nil, false
}

func redshiftCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	switch comp.Action {
	case "redshift:CreateTags", "redshift:AddTagsToResource":
		return tagOnCreateTarget(ctx, resolved), true
	case "redshift:CreateClusterSnapshot":
		name := strings.TrimSpace(memberValue(ctx, "FinalClusterSnapshotIdentifier"))
		if name == "" {
			return nil, true
		}
		if isARN(name) {
			return []ResolvedResource{res(name, "snapshot", "redshift")}, true
		}
		cluster := strings.TrimSpace(memberValue(ctx, "ClusterIdentifier"))
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:redshift:%s:%s:snapshot:%s/%s", part, region, account, cluster, name), "snapshot", "redshift")}, true
	}
	return nil, false
}

func elasticacheCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	switch comp.Action {
	case "elasticache:AddTagsToResource":
		return tagOnCreateTarget(ctx, resolved), true
	case "elasticache:CreateSnapshot":
		name := strings.TrimSpace(memberValue(ctx, "FinalSnapshotIdentifier"))
		if name == "" {
			return nil, true
		}
		if isARN(name) {
			return []ResolvedResource{res(name, "snapshot", "elasticache")}, true
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:elasticache:%s:%s:snapshot:%s", part, region, account, name), "snapshot", "elasticache")}, true
	}
	return nil, false
}

func glueCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	switch comp.Action {
	case "glue:TagResource":
		return tagOnCreateTarget(ctx, resolved), true
	case "glue:DescribeConnectionType":
		if out := filterResolvedByType(resolved, "connectionType"); len(out) > 0 {
			return out, true
		}
		if ct := strings.TrimSpace(memberValue(ctx, "ConnectionInput.ConnectionType", "ConnectionType")); ct != "" {
			return []ResolvedResource{res(fmt.Sprintf("arn:%s:glue:%s:%s:connectionType:%s", part, region, account, ct), "connectionType", "glue")}, true
		}
		return nil, true
	case "glue:PassConnection":
		for _, key := range []string{
			"TableInput.FederatedTable.ConnectionName",
			"DatabaseInput.FederatedDatabase.ConnectionName",
		} {
			if name := strings.TrimSpace(memberValue(ctx, key)); name != "" {
				if isARN(name) {
					return []ResolvedResource{res(name, "connection", "glue")}, true
				}
				return []ResolvedResource{res(fmt.Sprintf("arn:%s:glue:%s:%s:connection/%s", part, region, account, name), "connection", "glue")}, true
			}
		}
		return nil, true
	case "glue:UpdateTable", "glue:BatchDeleteTableVersion":
		if out := filterResolvedByType(resolved, "table"); len(out) > 0 {
			return out, true
		}
		return nil, true
	}
	return nil, false
}

func emrContainersCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	switch comp.Action {
	case "emr-containers:TagResource":
		return tagOnCreateTarget(ctx, resolved), true
	case "emr-containers:DescribeJobTemplate":
		v := strings.TrimSpace(memberValue(ctx, "jobTemplateId", "jobTemplateArn"))
		if v == "" {
			return nil, true
		}
		if isARN(v) {
			return []ResolvedResource{res(v, "jobTemplate", "emr-containers")}, true
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/jobtemplates/%s", part, region, account, v), "jobTemplate", "emr-containers")}, true
	}
	return nil, false
}

func ecsCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	switch comp.Action {
	case "ecs:TagResource":
		return tagOnCreateTarget(ctx, resolved), true
	case "ecs:PutClusterCapacityProviders":
		cluster := strings.TrimSpace(memberValue(ctx, "cluster"))
		if cluster == "" {
			return nil, true
		}
		if isARN(cluster) {
			return []ResolvedResource{res(cluster, "cluster", "ecs")}, true
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:ecs:%s:%s:cluster/%s", part, region, account, ecsName(cluster)), "cluster", "ecs")}, true
	}
	return nil, false
}

func eksCompanionResources(ctx ResourceContext, comp data.CompanionAction, resolved []ResolvedResource) ([]ResolvedResource, bool) {
	part, region, account := requestTriple(ctx)
	switch comp.Action {
	case "eks:TagResource":
		return tagOnCreateTarget(ctx, resolved), true
	case "eks:CreateAccessEntry":
		name := strings.TrimSpace(memberValue(ctx, "name", "clusterName"))
		if name == "" {
			return resolved, true
		}
		if isARN(name) {
			return []ResolvedResource{res(name, "cluster", "eks")}, true
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:eks:%s:%s:cluster/%s", part, region, account, name), "cluster", "eks")}, true
	}
	return nil, false
}

// tagOnCreateTarget selects the created/tagged resource for tagging companion
// actions. Explicit targets avoid falling back to a referenced resource.
func tagOnCreateTarget(ctx ResourceContext, resolved []ResolvedResource) []ResolvedResource {
	part, region, account := requestTriple(ctx)
	single := func(arn, typ, ns string) []ResolvedResource {
		if arn == "" {
			return nil
		}
		return []ResolvedResource{res(arn, typ, ns)}
	}
	build := func(ns, format, typ, name string) []ResolvedResource {
		name = strings.TrimSpace(name)
		if name == "" {
			return nil
		}
		if isARN(name) {
			return []ResolvedResource{res(name, typ, ns)}
		}
		return single(fmt.Sprintf(format, part, region, account, name), typ, ns)
	}
	switch ctx.Namespace {
	case "glue":
		switch ctx.Operation {
		case "CreateDatabase":
			if out := filterResolvedByType(resolved, "database"); len(out) > 0 {
				return out
			}
		case "CreateCrawler":
			return build("glue", "arn:%s:glue:%s:%s:crawler/%s", "crawler", memberValue(ctx, "Name"))
		case "CreateJob":
			return build("glue", "arn:%s:glue:%s:%s:job/%s", "job", memberValue(ctx, "Name"))
		case "CreateConnection":
			name := memberValue(ctx, "ConnectionInput.Name", "Name")
			if name != "" {
				if isARN(name) {
					return single(name, "connection", "glue")
				}
				return single(fmt.Sprintf("arn:%s:glue:%s:%s:connection/%s", part, region, account, name), "connection", "glue")
			}
		}
	case "rds":
		switch ctx.Operation {
		case "CreateDBInstance", "CreateDBInstanceReadReplica", "ModifyDBInstance",
			"RestoreDBInstanceFromDBSnapshot", "PromoteReadReplica", "DeleteDBInstance", "StopDBInstance":
			if out := filterResolvedByType(resolved, "db"); len(out) > 0 {
				return out[:1]
			}
			return build("rds", "arn:%s:rds:%s:%s:db:%s", "db", memberValue(ctx, "DBInstanceIdentifier"))
		case "CreateDBCluster", "ModifyDBCluster", "DeleteDBCluster":
			if out := filterResolvedByType(resolved, "cluster"); len(out) > 0 {
				return out[:1]
			}
			return build("rds", "arn:%s:rds:%s:%s:cluster:%s", "cluster", memberValue(ctx, "DBClusterIdentifier"))
		case "CreateDBSnapshot":
			return build("rds", "arn:%s:rds:%s:%s:snapshot:%s", "snapshot", memberValue(ctx, "DBSnapshotIdentifier"))
		case "CopyDBSnapshot":
			// The tagged snapshot is the copy target, never the source.
			if target := strings.TrimSpace(memberValue(ctx, "TargetDBSnapshotIdentifier")); target != "" {
				if isARN(target) {
					return single(target, "snapshot", "rds")
				}
				return single(fmt.Sprintf("arn:%s:rds:%s:%s:snapshot:%s", part, region, account, target), "snapshot", "rds")
			}
			return nil
		case "CreateDBParameterGroup":
			if out := filterResolvedByType(resolved, "pg"); len(out) > 0 {
				return out
			}
			return build("rds", "arn:%s:rds:%s:%s:pg:%s", "pg", memberValue(ctx, "DBParameterGroupName"))
		case "CreateDBClusterParameterGroup":
			if out := filterResolvedByType(resolved, "cluster-pg"); len(out) > 0 {
				return out
			}
			return build("rds", "arn:%s:rds:%s:%s:cluster-pg:%s", "cluster-pg", memberValue(ctx, "DBClusterParameterGroupName"))
		case "CreateOptionGroup":
			return build("rds", "arn:%s:rds:%s:%s:og:%s", "og", memberValue(ctx, "OptionGroupName"))
		case "CreateDBSubnetGroup":
			return build("rds", "arn:%s:rds:%s:%s:subgrp:%s", "subgrp", memberValue(ctx, "DBSubnetGroupName"))
		}
	case "ecs":
		switch ctx.Operation {
		case "CreateCluster":
			if out := filterResolvedByType(resolved, "cluster"); len(out) > 0 {
				return out[:1]
			}
			name := memberValue(ctx, "clusterName")
			if name == "" {
				name = "default"
			}
			if isARN(name) {
				return single(name, "cluster", "ecs")
			}
			return single(fmt.Sprintf("arn:%s:ecs:%s:%s:cluster/%s", part, region, account, ecsName(name)), "cluster", "ecs")
		case "CreateService":
			if out := filterResolvedByType(resolved, "service"); len(out) > 0 {
				return out[:1]
			}
		case "CreateTaskSet":
			cluster := ecsClusterName(memberValue(ctx, "cluster"))
			svc := memberValue(ctx, "service", "serviceName")
			if svc != "" {
				return single(fmt.Sprintf("arn:%s:ecs:%s:%s:task-set/%s/%s/*", part, region, account, cluster, ecsName(svc)), "task-set", "ecs")
			}
		case "CreateCapacityProvider":
			if out := filterResolvedByType(resolved, "capacity-provider"); len(out) > 0 {
				return out[:1]
			}
		case "RegisterTaskDefinition":
			if out := filterResolvedByType(resolved, "task-definition"); len(out) > 0 {
				return out[:1]
			}
			if family := memberValue(ctx, "family"); family != "" {
				return single(fmt.Sprintf("arn:%s:ecs:%s:%s:task-definition/%s:*", part, region, account, family), "task-definition", "ecs")
			}
		case "RunTask", "StartTask":
			cluster := ecsClusterName(memberValue(ctx, "cluster"))
			return single(fmt.Sprintf("arn:%s:ecs:%s:%s:task/%s/*", part, region, account, cluster), "task", "ecs")
		}
	case "eks":
		clusterRaw := memberValue(ctx, "clusterName", "name")
		cluster := clusterRaw
		if isARN(cluster) {
			if parsed, err := parseARN(cluster); err == nil {
				cluster = strings.TrimPrefix(parsed.resource, "cluster/")
			}
		}
		switch ctx.Operation {
		case "CreateCluster":
			if cluster != "" {
				return single(fmt.Sprintf("arn:%s:eks:%s:%s:cluster/%s", part, region, account, cluster), "cluster", "eks")
			}
		case "CreateNodegroup":
			ng := memberValue(ctx, "nodegroupName")
			if cluster != "" && ng != "" {
				return single(fmt.Sprintf("arn:%s:eks:%s:%s:nodegroup/%s/%s/*", part, region, account, cluster, ecsName(ng)), "nodegroup", "eks")
			}
		case "CreateAddon":
			addon := memberValue(ctx, "addonName")
			if cluster != "" && addon != "" {
				return single(fmt.Sprintf("arn:%s:eks:%s:%s:addon/%s/%s/*", part, region, account, cluster, ecsName(addon)), "addon", "eks")
			}
		}
	case "emr-containers":
		vc := strings.TrimSpace(memberValue(ctx, "virtualClusterId", "virtualClusterIdentifier"))
		switch ctx.Operation {
		case "StartJobRun":
			if vc != "" {
				return single(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s/jobruns/*", part, region, account, vc), "jobRun", "emr-containers")
			}
			return nil
		case "CreateManagedEndpoint":
			if vc != "" {
				return single(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/%s/endpoints/*", part, region, account, vc), "managedEndpoint", "emr-containers")
			}
			return nil
		case "CreateVirtualCluster":
			return single(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/virtualclusters/*", part, region, account), "virtualCluster", "emr-containers")
		case "CreateJobTemplate":
			return single(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/jobtemplates/*", part, region, account), "jobTemplate", "emr-containers")
		case "CreateSecurityConfiguration":
			return single(fmt.Sprintf("arn:%s:emr-containers:%s:%s:/securityconfigurations/*", part, region, account), "securityConfiguration", "emr-containers")
		}
	case "ec2":
		if ctx.Operation == "RunInstances" {
			if out := ec2TagSpecificationTargets(ctx); len(out) > 0 {
				return out
			}
		}
	case "elasticache":
		switch ctx.Operation {
		case "CreateCacheCluster":
			if out := filterResolvedByType(resolved, "cluster"); len(out) > 0 {
				return out[:1]
			}
		case "CreateReplicationGroup":
			if out := filterResolvedByType(resolved, "replicationgroup"); len(out) > 0 {
				return out[:1]
			}
		case "CreateCacheParameterGroup":
			if out := filterResolvedByType(resolved, "parametergroup"); len(out) > 0 {
				return out[:1]
			}
		case "CreateCacheSubnetGroup":
			if out := filterResolvedByType(resolved, "subnetgroup"); len(out) > 0 {
				return out[:1]
			}
		}
	case "backup":
		if ctx.Operation == "CreateBackupVault" {
			if out := filterResolvedByType(resolved, "backupVault"); len(out) > 0 {
				return out[:1]
			}
		}
		if ctx.Operation == "CreateBackupPlan" {
			if out := filterResolvedByType(resolved, "backupPlan"); len(out) > 0 {
				return out[:1]
			}
		}
	case "firehose":
		if out := filterResolvedByType(resolved, "deliverystream"); len(out) > 0 {
			return out[:1]
		}
	case "emr":
		if ctx.Operation == "RunJobFlow" {
			return single(fmt.Sprintf("arn:%s:elasticmapreduce:%s:%s:cluster/*", part, region, account), "cluster", "emr")
		}
		if out := filterResolvedByType(resolved, "cluster"); len(out) > 0 {
			return out[:1]
		}
	case "redshift":
		if ctx.Operation == "CreateCluster" {
			id := memberValue(ctx, "ClusterIdentifier")
			if id != "" {
				if isARN(id) {
					return single(id, "cluster", "redshift")
				}
				return single(fmt.Sprintf("arn:%s:redshift:%s:%s:cluster:%s", part, region, account, id), "cluster", "redshift")
			}
		}
	case "redshift-serverless":
		switch ctx.Operation {
		case "CreateNamespace":
			return single(fmt.Sprintf("arn:%s:redshift-serverless:%s:%s:namespace/*", part, region, account), "namespace", "redshift-serverless")
		case "CreateWorkgroup":
			name := memberValue(ctx, "workgroupName")
			if name != "" {
				return single(fmt.Sprintf("arn:%s:redshift-serverless:%s:%s:workgroup/%s", part, region, account, name), "workgroup", "redshift-serverless")
			}
		}
	case "acm":
		switch ctx.Operation {
		case "RequestCertificate":
			return single(fmt.Sprintf("arn:%s:acm:%s:%s:certificate/*", part, region, account), "certificate", "acm")
		case "ImportCertificate":
			if arn := memberValue(ctx, "CertificateArn"); arn != "" {
				if isARN(arn) {
					return single(arn, "certificate", "acm")
				}
			}
			return single(fmt.Sprintf("arn:%s:acm:%s:%s:certificate/*", part, region, account), "certificate", "acm")
		}
	case "acm-pca":
		if ctx.Operation == "CreateCertificateAuthority" {
			return single(fmt.Sprintf("arn:%s:acm-pca:%s:%s:certificate-authority/*", part, region, account), "certificate-authority", "acm-pca")
		}
	case "cognito-idp":
		if ctx.Operation == "CreateUserPool" {
			return single(fmt.Sprintf("arn:%s:cognito-idp:%s:%s:userpool/*", part, region, account), "userpool", "cognito-idp")
		}
	case "cognito-identity":
		if ctx.Operation == "CreateIdentityPool" {
			return single(fmt.Sprintf("arn:%s:cognito-identity:%s:%s:identitypool/*", part, region, account), "identitypool", "cognito-identity")
		}
	}

	// Generic type preference for remaining create operations with multiple
	// resolved resource types.
	want := ""
	switch ctx.Namespace {
	case "backup":
		if ctx.Operation == "CreateBackupVault" {
			want = "backupVault"
		} else if ctx.Operation == "CreateBackupPlan" {
			want = "backupPlan"
		}
	case "firehose":
		want = "deliverystream"
	}
	if want != "" {
		if out := filterResolvedByType(resolved, want); len(out) > 0 {
			return out[:1]
		}
	}
	if len(resolved) > 0 {
		return resolved[:1]
	}
	return nil
}

// sweepDependentPairs is kept for any service-specific dependent actions that
// are not represented in the companion tables; final snapshot/created-resource
// companions are handled by companionResourcesFor with targeted resources.
func sweepDependentPairs(ctx ResourceContext, resolved []ResolvedResource) []ActionResource {
	return nil
}
