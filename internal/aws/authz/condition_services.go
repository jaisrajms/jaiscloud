package authz

import (
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// rdsTagPrefixForResource maps an RDS resource ARN to its service-specific
// resource-tag condition key prefix (for example rds:db-tag/<key>).
func rdsTagPrefixForResource(resource string) string {
	parsed, err := parseARN(resource)
	if err != nil || parsed.service != "rds" {
		return ""
	}
	res := parsed.resource
	if i := strings.IndexAny(res, ":/-"); i >= 0 {
		res = res[:i]
	}
	switch res {
	case "db":
		return "db-tag"
	case "cluster":
		return "cluster-tag"
	case "snapshot":
		return "snapshot-tag"
	case "cluster-snapshot":
		return "cluster-snapshot-tag"
	case "cluster-pg":
		return "cluster-pg-tag"
	case "pg":
		return "pg-tag"
	case "og":
		return "og-tag"
	case "subgrp":
		return "subgrp-tag"
	case "es":
		return "es-tag"
	case "ri":
		return "ri-tag"
	case "secgrp":
		return "secgrp-tag"
	}
	return ""
}

func paramScalarString(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case bool:
		return fmt.Sprintf("%t", x)
	case json.Number:
		return x.String()
	case float64:
		return fmt.Sprintf("%v", x)
	case float32:
		return fmt.Sprintf("%v", x)
	case int:
		return fmt.Sprintf("%d", x)
	case int64:
		return fmt.Sprintf("%d", x)
	case int32:
		return fmt.Sprintf("%d", x)
	case uint:
		return fmt.Sprintf("%d", x)
	case uint64:
		return fmt.Sprintf("%d", x)
	}
	return ""
}

func scalarStrings(v any) []string {
	switch x := v.(type) {
	case nil:
		return nil
	case string:
		if s := strings.TrimSpace(x); s != "" {
			return []string{s}
		}
	case bool, json.Number, float64, float32, int, int64, int32, uint, uint64:
		if s := paramScalarString(x); s != "" {
			return []string{s}
		}
	case []string:
		var out []string
		for _, item := range x {
			if s := strings.TrimSpace(item); s != "" {
				out = append(out, s)
			}
		}
		return out
	case []any:
		var out []string
		for _, item := range x {
			out = append(out, scalarStrings(item)...)
		}
		return out
	}
	return nil
}

// lookupConditionParam resolves a dotted member path against nested request
// maps/slices (including [] segments) and flat Query/XML member keys such as
// "Destination.ToAddresses.member.1" or "TagSpecification.1.ResourceType".
func lookupConditionParam(params map[string]any, members *Members, path string) []string {
	if path == "" {
		return nil
	}
	if params != nil {
		if raw, ok := lookupParamFold(params, path); ok {
			if vals := scalarStrings(raw); len(vals) > 0 {
				return vals
			}
		}
		if vals := lookupNested(params, path); len(vals) > 0 {
			return vals
		}
		base := strings.ToLower(strings.TrimSuffix(path, "[]"))
		var keys []string
		for k := range params {
			lk := strings.ToLower(k)
			if lk == base || strings.HasPrefix(lk, base+".") || strings.HasPrefix(lk, base+"[") {
				keys = append(keys, k)
			}
		}
		if len(keys) > 0 {
			sort.Strings(keys)
			var out []string
			for _, k := range keys {
				out = append(out, scalarStrings(params[k])...)
			}
			if len(out) > 0 {
				return dedupeStrings(out)
			}
		}
	}
	if members != nil {
		if vals := members.ValuesAny(path); len(vals) > 0 {
			return vals
		}
	}
	return nil
}

func conditionFirst(params map[string]any, members *Members, keys ...string) string {
	for _, key := range keys {
		if vals := lookupConditionParam(params, members, key); len(vals) > 0 {
			return vals[0]
		}
	}
	return ""
}

func conditionList(params map[string]any, members *Members, keys ...string) []string {
	var out []string
	for _, key := range keys {
		out = append(out, lookupConditionParam(params, members, key)...)
	}
	return dedupeStrings(out)
}

func conditionBoolString(params map[string]any, members *Members, keys ...string) string {
	for _, key := range keys {
		vals := lookupConditionParam(params, members, key)
		if len(vals) == 0 {
			continue
		}
		v := strings.ToLower(strings.TrimSpace(vals[0]))
		switch v {
		case "true", "false":
			return v
		case "1":
			return "true"
		case "0":
			return "false"
		}
	}
	return ""
}

func populateServiceConditionKeys(req Request, action string, members *Members, set func(string, ...string), p Principal, opts ConditionOptions) {
	params := requestParamsMap(req, members)
	ns := strings.ToLower(req.Service)
	if i := strings.IndexByte(action, ':'); i > 0 {
		ns = strings.ToLower(action[:i])
	}
	part, region, account := req.partition(), req.region(), req.account()
	first := func(keys ...string) string { return conditionFirst(params, members, keys...) }
	list := func(keys ...string) []string { return conditionList(params, members, keys...) }
	boolStr := func(keys ...string) string { return conditionBoolString(params, members, keys...) }

	switch ns {
	case "ec2":
		if req.Region != "" && req.Region != "*" {
			set("ec2:Region", req.Region)
		}
		if v := first("InstanceType"); v != "" {
			set("ec2:InstanceType", v)
		}
		if v := first("Placement.AvailabilityZone", "AvailabilityZone"); v != "" {
			set("ec2:AvailabilityZone", v)
		}
		if v := first("Placement.Tenancy", "Tenancy"); v != "" {
			set("ec2:Tenancy", v)
		}
		if v := first("VpcId"); v != "" {
			set("ec2:Vpc", v)
			set("ec2:VpcID", v)
		}
		if v := first("Placement.GroupName"); v != "" {
			set("ec2:PlacementGroupName", v)
		}
		if v := first("KeyName"); v != "" {
			set("ec2:KeyPairName", v)
		}
		if v := first("IamInstanceProfile.Name"); v != "" {
			set("ec2:InstanceProfile", v)
		}
		if v := first("ImageId"); v != "" {
			set("ec2:ImageID", v)
		}
		if v := first("SubnetId"); v != "" {
			set("ec2:SubnetID", v)
		}
		if v := first("Attribute"); v != "" {
			set("ec2:Attribute", v)
		}
		if v := first("InstanceId"); v != "" {
			set("ec2:InstanceID", v)
		}
		if vals := list("NetworkInterfaces[].NetworkInterfaceId", "NetworkInterfaceId"); len(vals) > 0 {
			set("ec2:NetworkInterfaceID", vals...)
		}
	case "ecs":
		cluster := first("cluster")
		clusterName := ecsClusterName(cluster)
		if cluster != "" {
			if isARN(cluster) {
				set("ecs:cluster", cluster)
			} else {
				set("ecs:cluster", fmt.Sprintf("arn:%s:ecs:%s:%s:cluster/%s", part, region, account, clusterName))
			}
		}
		svc := first("service", "serviceName")
		if svc != "" {
			if isARN(svc) {
				set("ecs:service", svc)
			} else if cluster != "" {
				set("ecs:service", fmt.Sprintf("arn:%s:ecs:%s:%s:service/%s/%s", part, region, account, clusterName, ecsName(svc)))
			} else {
				set("ecs:service", svc)
			}
		}
		if td := first("taskDefinition", "taskDefinitionArn"); td != "" {
			if arn := ecsTaskDefinitionARN(td, part, region, account); arn != "" {
				set("ecs:task-definition", arn)
			}
		}
		if task := first("task"); task != "" {
			if isARN(task) {
				set("ecs:task", task)
			} else {
				set("ecs:task", fmt.Sprintf("arn:%s:ecs:%s:%s:task/%s/%s", part, region, account, clusterName, ecsName(task)))
			}
		}
		if cp := first("capacityProvider", "name"); cp != "" && strings.Contains(action, "CapacityProvider") {
			if isARN(cp) {
				set("ecs:capacity-provider", cp)
			} else {
				set("ecs:capacity-provider", fmt.Sprintf("arn:%s:ecs:%s:%s:capacity-provider/%s", part, region, account, ecsName(cp)))
			}
		}
		if v := first("propagateTags"); v != "" {
			set("ecs:propagate-tags", v)
		}
		if v := boolStr("enableECSManagedTags"); v != "" {
			set("ecs:enable-ecs-managed-tags", v)
		}
		if v := boolStr("enableExecuteCommand"); v != "" {
			set("ecs:enable-execute-command", v)
		}
		if v := first("serviceConnectConfiguration.namespace"); v != "" {
			set("ecs:namespace", v)
		}
		if v := first("cpu"); v != "" {
			set("ecs:task-cpu", v)
		}
		if v := first("memory"); v != "" {
			set("ecs:task-memory", v)
		}
		if v := boolStr("privileged"); v != "" {
			set("ecs:privileged", v)
		}
	case "eks":
		cluster := first("clusterName", "name")
		if cluster != "" {
			if isARN(cluster) {
				if parsed, err := parseARN(cluster); err == nil {
					cluster = strings.TrimPrefix(parsed.resource, "cluster/")
				}
			}
			set("eks:clusterName", cluster)
		}
		eksKeys := []struct {
			key   string
			paths []string
			list  bool
		}{
			{"eks:principalArn", []string{"principalArn"}, false},
			{"eks:username", []string{"username"}, false},
			{"eks:kubernetesGroups", []string{"kubernetesGroups", "kubernetesGroups[]"}, true},
			{"eks:namespaces", []string{"accessScope.namespaces", "accessScope.namespaces[]"}, true},
			{"eks:policyArn", []string{"policyArn"}, false},
			{"eks:accessEntryType", []string{"type", "accessEntryType"}, false},
			{"eks:issuerUrl", []string{"oidc.issuerUrl"}, false},
			{"eks:clientId", []string{"oidc.clientId"}, false},
			{"eks:authenticationMode", []string{"accessConfig.authenticationMode"}, false},
			{"eks:bootstrapClusterCreatorAdminPermissions", []string{"accessConfig.bootstrapClusterCreatorAdminPermissions"}, false},
			{"eks:bootstrapSelfManagedAddons", []string{"bootstrapSelfManagedAddons"}, false},
			{"eks:deletionProtection", []string{"deletionProtection"}, false},
			{"eks:endpointPrivateAccess", []string{"resourcesVpcConfig.endpointPrivateAccess"}, false},
			{"eks:endpointPublicAccess", []string{"resourcesVpcConfig.endpointPublicAccess"}, false},
			{"eks:kubernetesVersion", []string{"version", "kubernetesVersion"}, false},
		}
		for _, spec := range eksKeys {
			if spec.list {
				if vals := list(spec.paths...); len(vals) > 0 {
					set(spec.key, vals...)
				}
				continue
			}
			if v := first(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
	case "rds":
		rdsKeys := []struct {
			key   string
			paths []string
		}{
			{"rds:DatabaseClass", []string{"DBInstanceClass"}},
			{"rds:DatabaseEngine", []string{"Engine"}},
			{"rds:DatabaseName", []string{"DatabaseName", "DBName"}},
			{"rds:EngineVersion", []string{"EngineVersion"}},
			{"rds:StorageSize", []string{"AllocatedStorage"}},
			{"rds:Piops", []string{"Iops"}},
			{"rds:EndpointType", []string{"EndpointType"}},
			{"rds:BackupTarget", []string{"BackupTarget"}},
			{"rds:CopyOptionGroup", []string{"CopyOptionGroup"}},
			{"rds:TenantDatabaseName", []string{"TenantDatabaseName", "DBInstanceIdentifier"}},
			{"rds:BackupRetentionPeriod", []string{"BackupRetentionPeriod"}},
			{"rds:DeletionProtection", []string{"DeletionProtection"}},
			{"rds:ManageMasterUserPassword", []string{"ManageMasterUserPassword"}},
		}
		for _, spec := range rdsKeys {
			if v := first(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
		rdsBools := []struct {
			key   string
			paths []string
		}{
			{"rds:StorageEncrypted", []string{"StorageEncrypted"}},
			{"rds:MultiAz", []string{"MultiAZ", "MultiAz"}},
			{"rds:PubliclyAccessible", []string{"PubliclyAccessible"}},
			{"rds:VpcNetworkingEnabled", []string{"EnableVPCNetworking"}},
		}
		for _, spec := range rdsBools {
			if v := boolStr(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
		if len(requestTags(members)) > 0 {
			set("rds:TagsFromRequest", "true")
		}
	case "redshift":
		for _, spec := range []struct {
			key   string
			paths []string
		}{
			{"redshift:AllowWrites", []string{"AllowWrites"}},
			{"redshift:ConsumerArn", []string{"ConsumerArn"}},
			{"redshift:ConsumerIdentifier", []string{"ConsumerIdentifier"}},
			{"redshift:DbName", []string{"DbName", "Database"}},
			{"redshift:DbUser", []string{"DbUser"}},
			{"redshift:DurationSeconds", []string{"DurationSeconds"}},
		} {
			if v := first(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
	case "redshift-serverless":
		for _, spec := range []struct {
			key   string
			paths []string
		}{
			{"redshift-serverless:endpointAccessId", []string{"endpointAccessId"}},
			{"redshift-serverless:managedWorkgroupName", []string{"managedWorkgroupName"}},
			{"redshift-serverless:namespaceId", []string{"namespaceId"}},
			{"redshift-serverless:recoveryPointId", []string{"recoveryPointId"}},
			{"redshift-serverless:roleType", []string{"roleType"}},
			{"redshift-serverless:snapshotId", []string{"snapshotId"}},
			{"redshift-serverless:tableRestoreRequestId", []string{"tableRestoreRequestId"}},
			{"redshift-serverless:workgroupId", []string{"workgroupId"}},
		} {
			if v := first(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
	case "route53":
		populateRoute53ConditionKeys(req, members, set)
	case "apigateway":
		populateAPIGatewayConditionKeys(req, members, set)
	case "ses":
		if v := first("Source"); v != "" {
			set("ses:FromAddress", sesIdentityValue(v))
			if i := strings.LastIndexByte(v, '<'); i > 0 {
				if name := strings.TrimSpace(v[:i]); name != "" {
					set("ses:FromDisplayName", name)
				}
			}
		}
		if recipients := collectSESRecipients(params, members); len(recipients) > 0 {
			sort.Strings(recipients)
			set("ses:Recipients", recipients...)
		}
	case "elasticache":
		for _, spec := range []struct {
			key   string
			paths []string
		}{
			{"elasticache:CacheNodeType", []string{"CacheNodeType"}},
			{"elasticache:EngineType", []string{"Engine"}},
			{"elasticache:EngineVersion", []string{"EngineVersion"}},
			{"elasticache:CacheParameterGroupName", []string{"CacheParameterGroupName"}},
			{"elasticache:KmsKeyId", []string{"KmsKeyId"}},
			{"elasticache:DataStorageUnit", []string{"DataStorageUnit"}},
			{"elasticache:ConnectionType", []string{"ConnectionType"}},
			{"elasticache:SnapshotRetentionLimit", []string{"SnapshotRetentionLimit"}},
			{"elasticache:NumNodeGroups", []string{"NumNodeGroups"}},
			{"elasticache:ReplicasPerNodeGroup", []string{"ReplicasPerNodeGroup"}},
		} {
			if v := first(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
		for _, spec := range []struct {
			key   string
			paths []string
		}{
			{"elasticache:AtRestEncryptionEnabled", []string{"AtRestEncryptionEnabled"}},
			{"elasticache:TransitEncryptionEnabled", []string{"TransitEncryptionEnabled"}},
			{"elasticache:AutomaticFailoverEnabled", []string{"AutomaticFailoverEnabled"}},
			{"elasticache:MultiAZEnabled", []string{"MultiAZEnabled"}},
		} {
			if v := boolStr(spec.paths...); v != "" {
				set(spec.key, v)
			}
		}
		// AuthTokenEnabled is a boolean indicator; never expose the AuthToken
		// secret value in condition context.
		if vals := lookupConditionParam(params, members, "AuthToken"); len(vals) > 0 && strings.TrimSpace(vals[0]) != "" {
			set("elasticache:AuthTokenEnabled", "true")
		}
		if v := first("AuthenticationMode.Type", "AuthenticationMode"); v != "" {
			set("elasticache:UserAuthenticationMode", v)
		} else if noPw := boolStr("NoPasswordRequired"); noPw != "" {
			if noPw == "true" {
				set("elasticache:UserAuthenticationMode", "no-password-required")
			} else if len(list("Passwords", "Passwords[]")) > 0 {
				set("elasticache:UserAuthenticationMode", "password")
			}
		} else if len(list("Passwords", "Passwords[]")) > 0 {
			set("elasticache:UserAuthenticationMode", "password")
		}
	case "elasticmapreduce":
		if v := first("ExecutionRoleArn"); v != "" {
			set("elasticmapreduce:ExecutionRoleArn", v)
		}
	case "emr-containers":
		if v := first("executionRoleArn"); v != "" {
			set("emr-containers:ExecutionRoleArn", v)
		}
		if v := first("jobTemplateId", "jobTemplateArn"); v != "" {
			set("emr-containers:JobTemplateArn", v)
		}
	case "glue":
		if v := first("ConnectionInput.ConnectionType", "ConnectionType"); v != "" {
			set("glue:ConnectionType", v)
		}
		if v := first("ConnectionInput.ConnectionProperties.InstanceUrl", "InstanceUrl", "ConnectionInput.ConnectionProperties.JDBC_CONNECTION_URL"); v != "" {
			set("glue:InstanceUrl", v)
		}
		if vals := list(
			"ConnectionInput.PhysicalConnectionRequirements.SubnetId",
			"ConnectionInput.PhysicalConnectionRequirements.SubnetIds",
			"SubnetId", "SubnetIds", "SubnetIds[]",
		); len(vals) > 0 {
			set("glue:SubnetIds", vals...)
		}
		if vals := list(
			"ConnectionInput.PhysicalConnectionRequirements.SecurityGroupIdList",
			"SecurityGroupIdList", "SecurityGroupIds", "SecurityGroupIds[]",
		); len(vals) > 0 {
			set("glue:SecurityGroupIds", vals...)
		}
		if vals := list(
			"ConnectionInput.PhysicalConnectionRequirements.VpcId",
			"ConnectionInput.ConnectionProperties.VpcId",
			"ConnectionInput.ConnectionProperties.VPC_ID",
			"VpcId", "VpcIds", "VpcIds[]",
		); len(vals) > 0 {
			set("glue:VpcIds", vals...)
		}
	case "backup":
		if v := first("ChangeableForDays"); v != "" {
			set("backup:ChangeableForDays", v)
		}
		if v := first("MaxRetentionDays"); v != "" {
			set("backup:MaxRetentionDays", v)
		}
		if v := first("MinRetentionDays"); v != "" {
			set("backup:MinRetentionDays", v)
		}
		if vals := list("FrameworkArns", "FrameworkArns[]", "ReportSetting.FrameworkArns", "ReportSetting.FrameworkArns[]"); len(vals) > 0 {
			set("backup:FrameworkArns", vals...)
		}
		if v := first("MpaApprovalTeamArn"); v != "" {
			set("backup:MpaApprovalTeamArn", v)
		}
	case "acm":
		if v := first("KeyAlgorithm"); v != "" {
			set("acm:KeyAlgorithm", v)
		}
		if v := first("ValidationMethod", "Options.ValidationMethod"); v != "" {
			set("acm:ValidationMethod", v)
		}
		if v := boolStr("Options.Export", "Export"); v != "" {
			set("acm:Export", v)
		}
		if v := first("Options.CertificateTransparencyLoggingPreference", "CertificateTransparencyLoggingPreference"); v != "" {
			set("acm:CertificateTransparencyLogging", v)
		}
	case "acm-pca":
		if v := first("TemplateArn"); v != "" {
			set("acm-pca:TemplateArn", v)
		}
		if v := first("ReplicaRegion"); v != "" {
			set("acm-pca:ReplicaRegion", v)
		}
	case "elasticloadbalancing":
		if v := first("Scheme"); v != "" {
			set("elasticloadbalancing:Scheme", v)
		}
		if v := first("CreateAction"); v != "" {
			set("elasticloadbalancing:CreateAction", v)
		}
		if v := first("Protocol", "ListenerProtocol"); v != "" {
			set("elasticloadbalancing:ListenerProtocol", v)
		}
		if v := first("SslPolicy.SecurityPolicyName", "SecurityPolicy"); v != "" {
			set("elasticloadbalancing:SecurityPolicy", v)
		}
	case "config":
		if v := first("ServicePrincipal", "ConfigurationRecorderServicePrincipal", "ConfigurationRecorder.servicePrincipal"); v != "" {
			set("config:ConfigurationRecorderServicePrincipal", v)
		}
		if v := first("ConformancePackType", "ConformancePack.ConformancePackType"); v != "" {
			set("config:ConformancePackType", v)
		}
	case "cognito-idp":
		if v := first("UserPoolId"); v != "" && isARN(v) {
			if parsed, err := parseARN(v); err == nil && parsed.account != "" {
				set("aws:ResourceAccount", parsed.account)
			}
		}
	}
	_ = p
	_ = opts
}

func appendStringsDeep(dst *[]string, v any) {
	switch x := v.(type) {
	case string:
		if s := strings.TrimSpace(x); s != "" {
			*dst = append(*dst, s)
		}
	case []string:
		for _, s := range x {
			if s = strings.TrimSpace(s); s != "" {
				*dst = append(*dst, s)
			}
		}
	case []any:
		for _, item := range x {
			appendStringsDeep(dst, item)
		}
	case map[string]any:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			appendStringsDeep(dst, x[k])
		}
	case map[string]string:
		keys := make([]string, 0, len(x))
		for k := range x {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			appendStringsDeep(dst, x[k])
		}
	}
}

func isSESAddressKey(lk string) bool {
	return strings.Contains(lk, "toaddresses") || strings.Contains(lk, "ccaddresses") || strings.Contains(lk, "bccaddresses")
}

func collectSESRecipients(params map[string]any, members *Members) []string {
	var out []string
	var walk func(any)
	walk = func(v any) {
		switch x := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(x))
			for k := range x {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				lk := strings.ToLower(k)
				if isSESAddressKey(lk) {
					appendStringsDeep(&out, x[k])
					continue
				}
				if lk == "member" || lk == "value" || lk == "destination" || lk == "destinations" {
					walk(x[k])
					continue
				}
				if m, ok := x[k].(map[string]any); ok {
					walk(m)
					continue
				}
				if sl, ok := x[k].([]any); ok {
					for _, item := range sl {
						if _, isMap := item.(map[string]any); isMap {
							walk(item)
						}
					}
				}
			}
		case []any:
			for _, item := range x {
				walk(item)
			}
		}
	}
	if params != nil {
		keys := make([]string, 0, len(params))
		for k := range params {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			lk := strings.ToLower(k)
			if isSESAddressKey(lk) {
				appendStringsDeep(&out, params[k])
				continue
			}
			if strings.HasPrefix(lk, "destinations.member.") && !strings.Contains(lk, ".destination.") {
				appendStringsDeep(&out, params[k])
				continue
			}
			if strings.Contains(lk, "destinations") {
				walk(params)
				break
			}
		}
		walk(params)
	}
	if members != nil {
		for _, path := range []string{"Destinations[]", "Destinations"} {
			for _, v := range members.ValuesAny(path) {
				if v != "" && !strings.Contains(v, "=") && !strings.HasPrefix(v, "{") && !strings.HasPrefix(v, "[") {
					out = append(out, v)
				}
			}
		}
	}
	return dedupeStrings(out)
}

func populateRoute53ConditionKeys(req Request, members *Members, set func(string, ...string)) {
	params := requestParamsMap(req, members)
	var actions, names, types []string
	if params != nil {
		if raw, ok := lookupParamFold(params, "Changes"); ok {
			for _, item := range asAnySlice(raw) {
				m, ok := item.(map[string]any)
				if !ok {
					continue
				}
				if v, _ := m["Action"].(string); v != "" {
					actions = append(actions, strings.ToUpper(v))
				}
				if v, _ := m["Name"].(string); v != "" {
					names = append(names, strings.ToLower(v))
				}
				if v, _ := m["Type"].(string); v != "" {
					types = append(types, strings.ToUpper(v))
				}
			}
		}
	}
	if len(actions) > 0 {
		set("route53:ChangeResourceRecordSetsActions", dedupeStrings(actions)...)
	}
	if len(names) > 0 {
		set("route53:ChangeResourceRecordSetsNormalizedRecordNames", dedupeStrings(names)...)
	}
	if len(types) > 0 {
		set("route53:ChangeResourceRecordSetsRecordTypes", dedupeStrings(types)...)
	}
	vpcs := conditionList(params, members, "VPCId", "VPC.VPCId", "VPCs", "VPCs[]", "VPCs[].VPCId", "VPCs[].Id")
	if len(vpcs) > 0 {
		set("route53:VPCs", vpcs...)
	}
}

func populateAPIGatewayConditionKeys(req Request, members *Members, set func(string, ...string)) {
	params := requestParamsMap(req, members)
	first := func(keys ...string) string { return conditionFirst(params, members, keys...) }
	setIf := func(key string, values ...string) {
		values = dedupeStrings(values)
		if len(values) > 0 {
			set(key, values...)
		}
	}
	part, region, _ := req.partition(), req.region(), req.account()
	if v := first("name", "Name"); v != "" {
		setIf("apigateway:Request/ApiName", v)
	}
	if v := first("apiKeyRequired"); v != "" {
		setIf("apigateway:Request/ApiKeyRequired", v)
	}
	if v := first("disableExecuteApiEndpoint"); v != "" {
		setIf("apigateway:Request/DisableExecuteApiEndpoint", v)
	}
	if v := first("authorizerType", "authorizationType"); v != "" {
		setIf("apigateway:Request/AuthorizerType", v)
	}
	if v := first("authorizerUri"); v != "" {
		setIf("apigateway:Request/AuthorizerUri", v)
	}
	if v := first("routingMode"); v != "" {
		setIf("apigateway:Request/RoutingMode", v)
	}
	if v := first("securityPolicy"); v != "" {
		setIf("apigateway:Request/SecurityPolicy", v)
	}
	if v := first("mutualTlsAuthentication.truststoreUri", "mtlsTrustStoreUri"); v != "" {
		setIf("apigateway:Request/MtlsTrustStoreUri", v)
	}
	if v := first("mutualTlsAuthentication.truststoreVersion", "mtlsTrustStoreVersion"); v != "" {
		setIf("apigateway:Request/MtlsTrustStoreVersion", v)
	}
	if v := first("restApiId", "RestApiId"); v != "" {
		setIf("apigateway:Request/RestApiId", v)
	}
	if v := first("stageName", "StageName"); v != "" {
		setIf("apigateway:Request/StageName", v)
		setIf("apigateway:Request/Stage", v)
	}
	if v := first("httpMethod", "HttpMethod"); v != "" {
		setIf("apigateway:Request/Method", v)
	}
	if v := first("routeAuthorizationType", "RouteAuthorizationType"); v != "" {
		setIf("apigateway:Request/RouteAuthorizationType", v)
	} else if v := first("authorizationType"); v != "" {
		setIf("apigateway:Request/RouteAuthorizationType", v)
	}
	if v := first("domainName", "DomainName"); v != "" {
		if isARN(v) {
			setIf("apigateway:Request/DomainNameArn", v)
		} else if domain := normalizeRequestCustomDomainHost(v); domain != "" {
			setIf("apigateway:Request/DomainNameArn", fmt.Sprintf("arn:%s:apigateway:%s::/domainnames/%s", part, region, domain))
		}
	}
	if v := first("accessLogSettings.destinationArn"); v != "" {
		setIf("apigateway:Request/AccessLoggingDestination", v)
	}
	if v := first("accessLogSettings.format"); v != "" {
		setIf("apigateway:Request/AccessLoggingFormat", v)
	}
	if endpointTypes := conditionList(params, members,
		"endpointConfiguration.types", "endpointConfiguration.types[]",
		"endpointConfiguration.types[].Type", "types", "types[]"); len(endpointTypes) > 0 {
		setIf("apigateway:Request/EndpointType", endpointTypes...)
	}
}

// setServiceTagAliases adds the service-prefixed resource-tag aliases used by
// the IAM12 swept services.
func setServiceTagAliases(service, key, value, resource string, set func(string, ...string)) {
	switch strings.ToLower(service) {
	case "ec2":
		set("ec2:ResourceTag/"+key, value)
	case "ecs":
		set("ecs:ResourceTag/"+key, value)
	case "ecr":
		set("ecr:ResourceTag/"+key, value)
	case "elasticloadbalancing":
		set("elasticloadbalancing:ResourceTag/"+key, value)
	case "elasticmapreduce":
		set("elasticmapreduce:ResourceTag/"+key, value)
	case "rds":
		if prefix := rdsTagPrefixForResource(resource); prefix != "" {
			set("rds:"+prefix+"/"+key, value)
		}
	}
}
