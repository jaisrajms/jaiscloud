package services

import (
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"jaiscloud/internal/adapter"
	"jaiscloud/internal/model"
)

// RDSCodec handles the RDS Query/XML wire protocol.
type RDSCodec struct{}

var _ adapter.Codec = (*RDSCodec)(nil)

func (c *RDSCodec) ServiceName() string { return "rds" }

func (c *RDSCodec) Decode(r *http.Request, body []byte) (*model.NormalizedRequest, error) {
	values := mergeQueryAndForm(r, body)
	action := values.Get("Action")
	if action == "" {
		return nil, fmt.Errorf("missing Action parameter for RDS request")
	}
	params := flattenQueryValues(values)
	return &model.NormalizedRequest{
		Service: "rds",
		Action:  action,
		Params:  params,
		Raw:     r,
	}, nil
}

func (c *RDSCodec) Encode(nr *model.NormalizedRequest, resp *model.ProviderResponse) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "text/xml")
	action := ""
	if nr != nil {
		action = nr.Action
	}
	body := buildRDSXML(action, resp.Data)
	return resp.HTTPStatus, h, []byte(body)
}

func (c *RDSCodec) EncodeError(_ *model.NormalizedRequest, perr *model.ProviderError) (int, http.Header, []byte) {
	h := http.Header{}
	h.Set("Content-Type", "text/xml")
	body := fmt.Sprintf(
		`<?xml version="1.0" encoding="UTF-8"?>`+
			`<ErrorResponse xmlns="http://rds.amazonaws.com/doc/2014-10-31/">`+
			`<Error><Code>%s</Code><Message>%s</Message></Error>`+
			`<RequestId>jaiscloud-rds</RequestId>`+
			`</ErrorResponse>`,
		xmlEscape(perr.Code), xmlEscape(perr.Message),
	)
	return perr.HTTPStatus, h, []byte(body)
}

const rdsNS = `xmlns="http://rds.amazonaws.com/doc/2014-10-31/"`

func buildRDSXML(action string, data map[string]any) string {
	if data == nil {
		return `<?xml version="1.0" encoding="UTF-8"?><Response/>`
	}

	wrap := func(action, inner string) string {
		return `<?xml version="1.0" encoding="UTF-8"?>` +
			`<` + action + `Response ` + rdsNS + `>` +
			`<` + action + `Result>` + inner + `</` + action + `Result>` +
			`<ResponseMetadata><RequestId>jaiscloud-rds</RequestId></ResponseMetadata>` +
			`</` + action + `Response>`
	}

	// Lifecycle ops all use their own result wrapper.
	for _, op := range []struct{ key, action string }{
		{"DBInstance", "CreateDBInstance"},
		{"DBInstanceModified", "ModifyDBInstance"},
		{"DBInstanceDeleted", "DeleteDBInstance"},
		{"DBInstanceRebooted", "RebootDBInstance"},
		{"DBInstanceStarted", "StartDBInstance"},
		{"DBInstanceStopped", "StopDBInstance"},
		{"DBInstancePromoted", "PromoteReadReplica"},
		{"DBInstanceReadReplica", "CreateDBInstanceReadReplica"},
	} {
		if v, ok := data[op.key]; ok {
			return wrap(op.action, encodeDBInstance(v))
		}
	}
	if list, ok := data["DBInstances"]; ok {
		var sb strings.Builder
		sb.WriteString(`<DBInstances>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBInstance(item))
			}
		}
		sb.WriteString(`</DBInstances>`)
		return wrap("DescribeDBInstances", sb.String())
	}
	if v, ok := data["DBCluster"]; ok {
		return wrap("CreateDBCluster", encodeDBCluster(v))
	}
	if v, ok := data["DBClusterModified"]; ok {
		return wrap("ModifyDBCluster", encodeDBCluster(v))
	}
	if v, ok := data["DBClusterDeleted"]; ok {
		return wrap("DeleteDBCluster", encodeDBCluster(v))
	}
	if list, ok := data["GlobalClusters"]; ok {
		var sb strings.Builder
		sb.WriteString(`<GlobalClusters>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(`<GlobalCluster>`)
				sb.WriteString(xmlTag("GlobalClusterIdentifier", str(item["GlobalClusterIdentifier"])))
				sb.WriteString(xmlTag("Status", str(item["Status"])))
				sb.WriteString(`</GlobalCluster>`)
			}
		}
		sb.WriteString(`</GlobalClusters>`)
		return wrap("DescribeGlobalClusters", sb.String())
	}
	if list, ok := data["DBClusters"]; ok {
		var sb strings.Builder
		sb.WriteString(`<DBClusters>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBCluster(item))
			}
		}
		sb.WriteString(`</DBClusters>`)
		return wrap("DescribeDBClusters", sb.String())
	}
	if v, ok := data["DBSubnetGroup"]; ok {
		return wrap("CreateDBSubnetGroup", encodeDBSubnetGroup(v))
	}
	if list, ok := data["DBSubnetGroups"]; ok {
		var sb strings.Builder
		sb.WriteString(`<DBSubnetGroups>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBSubnetGroup(item))
			}
		}
		sb.WriteString(`</DBSubnetGroups>`)
		return wrap("DescribeDBSubnetGroups", sb.String())
	}
	if v, ok := data["DBParameterGroup"]; ok {
		a := action
		if a == "" {
			a = "CreateDBParameterGroup"
		}
		return wrap(a, encodeDBParameterGroup(v))
	}
	if list, ok := data["DBParameterGroups"]; ok {
		var sb strings.Builder
		sb.WriteString(`<DBParameterGroups>`)
		if items, ok := list.([]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBParameterGroup(item))
			}
		}
		sb.WriteString(`</DBParameterGroups>`)
		return wrap("DescribeDBParameterGroups", sb.String())
	}
	if v, ok := data["DBClusterParameterGroup"]; ok {
		a := action
		if a == "" {
			a = "CreateDBClusterParameterGroup"
		}
		return wrap(a, encodeDBClusterParameterGroup(v))
	}
	if list, ok := data["DBClusterParameterGroups"]; ok {
		var sb strings.Builder
		sb.WriteString(`<DBClusterParameterGroups>`)
		if items, ok := list.([]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBClusterParameterGroup(item))
			}
		}
		sb.WriteString(`</DBClusterParameterGroups>`)
		return wrap("DescribeDBClusterParameterGroups", sb.String())
	}
	if v, ok := data["DBSnapshot"]; ok {
		a := action
		if a == "" {
			a = "CreateDBSnapshot"
		}
		return wrap(a, encodeDBSnapshot(v))
	}
	if v, ok := data["DBSnapshotAttributesResult"]; ok {
		a := action
		if a == "" {
			a = "DescribeDBSnapshotAttributes"
		}
		return wrap(a, encodeDBSnapshotAttributes(v))
	}
	if list, ok := data["DBSnapshots"]; ok {
		var sb strings.Builder
		sb.WriteString(`<DBSnapshots>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBSnapshot(item))
			}
		}
		sb.WriteString(`</DBSnapshots>`)
		return wrap("DescribeDBSnapshots", sb.String())
	}
	if v, ok := data["OptionGroup"]; ok {
		a := action
		if a == "" {
			a = "CreateOptionGroup"
		}
		return wrap(a, encodeDBOptionGroup(v))
	}
	if list, ok := data["OptionGroupsList"]; ok {
		var sb strings.Builder
		sb.WriteString(`<OptionGroupsList>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBOptionGroup(item))
			}
		}
		sb.WriteString(`</OptionGroupsList>`)
		a := action
		if a == "" {
			a = "DescribeOptionGroups"
		}
		if marker := str(data["Marker"]); marker != "" {
			sb.WriteString(xmlTag("Marker", marker))
		}
		return wrap(a, sb.String())
	}
	if list, ok := data["Parameters"]; ok {
		var sb strings.Builder
		sb.WriteString(`<Parameters>`)
		if items, ok := list.([]map[string]any); ok {
			for _, item := range items {
				sb.WriteString(encodeDBParameter(item))
			}
		}
		sb.WriteString(`</Parameters>`)
		a := action
		if a == "" {
			a = "DescribeDBParameters"
		}
		if marker, ok := data["Marker"].(string); ok && marker != "" {
			sb.WriteString(xmlTag("Marker", marker))
		}
		return wrap(a, sb.String())
	}
	// TagList check comes last so action-specific shapes take priority.
	if _, ok := data["TagList"]; ok {
		a := action
		if a == "" {
			a = "ListTagsForResource"
		}
		return wrap(a, encodeRDSTagList(data["TagList"]))
	}
	// Any action with unknown or empty data: emit a proper wrapper, never bare <Response/>.
	if action != "" {
		var inner strings.Builder
		for k, v := range data {
			inner.WriteString(encodeRDSValue(k, v))
		}
		return wrap(action, inner.String())
	}
	return `<?xml version="1.0" encoding="UTF-8"?>` +
		`<Response ` + rdsNS + `>` +
		`<ResponseMetadata><RequestId>jaiscloud-rds</RequestId></ResponseMetadata>` +
		`</Response>`
}

func encodeRDSValue(k string, v any) string {
	switch val := v.(type) {
	case map[string]any:
		var sb strings.Builder
		sb.WriteString(`<` + k + `>`)
		for ck, cv := range val {
			sb.WriteString(encodeRDSValue(ck, cv))
		}
		sb.WriteString(`</` + k + `>`)
		return sb.String()
	case []any:
		var sb strings.Builder
		for _, item := range val {
			sb.WriteString(encodeRDSValue(k, item))
		}
		return sb.String()
	default:
		_ = val
		return xmlTag(k, str(v))
	}
}

func encodeDBParameterGroup(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DBParameterGroup>`)
	sb.WriteString(xmlTag("DBParameterGroupName", str(m["DBParameterGroupName"])))
	sb.WriteString(xmlTag("DBParameterGroupFamily", str(m["DBParameterGroupFamily"])))
	sb.WriteString(xmlTag("Description", str(m["Description"])))
	sb.WriteString(xmlTag("DBParameterGroupArn", str(m["DBParameterGroupArn"])))
	sb.WriteString(`</DBParameterGroup>`)
	return sb.String()
}

func encodeDBClusterParameterGroup(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DBClusterParameterGroup>`)
	sb.WriteString(xmlTag("DBClusterParameterGroupName", str(m["DBClusterParameterGroupName"])))
	sb.WriteString(xmlTag("DBParameterGroupFamily", str(m["DBParameterGroupFamily"])))
	sb.WriteString(xmlTag("Description", str(m["Description"])))
	sb.WriteString(xmlTag("DBClusterParameterGroupArn", str(m["DBClusterParameterGroupArn"])))
	sb.WriteString(`</DBClusterParameterGroup>`)
	return sb.String()
}

func encodeDBParameter(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<Parameter>`)
	sb.WriteString(xmlTag("ParameterName", str(m["ParameterName"])))
	sb.WriteString(xmlTag("ParameterValue", str(m["ParameterValue"])))
	sb.WriteString(xmlTag("Description", str(m["Description"])))
	sb.WriteString(xmlTag("Source", str(m["Source"])))
	sb.WriteString(xmlTag("ApplyType", str(m["ApplyType"])))
	sb.WriteString(xmlTag("DataType", str(m["DataType"])))
	sb.WriteString(xmlTag("IsModifiable", str(m["IsModifiable"])))
	sb.WriteString(xmlTag("ApplyMethod", str(m["ApplyMethod"])))
	sb.WriteString(xmlTag("AllowedValues", str(m["AllowedValues"])))
	sb.WriteString(xmlTag("MinimumEngineVersion", str(m["MinimumEngineVersion"])))
	sb.WriteString(`</Parameter>`)
	return sb.String()
}

func encodeRDSTagList(v any) string {
	var sb strings.Builder
	sb.WriteString(`<TagList>`)
	if tags, ok := v.([]map[string]any); ok {
		for _, t := range tags {
			sb.WriteString(`<Tag>`)
			sb.WriteString(xmlTag("Key", str(t["Key"])))
			sb.WriteString(xmlTag("Value", str(t["Value"])))
			sb.WriteString(`</Tag>`)
		}
	}
	sb.WriteString(`</TagList>`)
	return sb.String()
}

func encodeDBInstance(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DBInstance>`)
	sb.WriteString(xmlTag("DBInstanceIdentifier", str(m["DBInstanceIdentifier"])))
	sb.WriteString(xmlTag("DBInstanceClass", str(m["DBInstanceClass"])))
	sb.WriteString(xmlTag("Engine", str(m["Engine"])))
	sb.WriteString(xmlTag("DBInstanceStatus", str(m["DBInstanceStatus"])))
	sb.WriteString(xmlTag("MasterUsername", str(m["MasterUsername"])))
	sb.WriteString(xmlTag("DBName", str(m["DBName"])))
	sb.WriteString(`<Endpoint>` + encodeEndpoint(m["Endpoint"]) + `</Endpoint>`)
	sb.WriteString(xmlTag("AllocatedStorage", str(m["AllocatedStorage"])))
	sb.WriteString(xmlTag("MultiAZ", str(m["MultiAZ"])))
	sb.WriteString(xmlTag("EngineVersion", str(m["EngineVersion"])))
	sb.WriteString(xmlTag("PubliclyAccessible", str(m["PubliclyAccessible"])))
	sb.WriteString(xmlTag("DBInstanceArn", str(m["DBInstanceArn"])))
	sb.WriteString(xmlTag("DbiResourceId", str(m["DbiResourceId"])))
	sb.WriteString(xmlTag("AvailabilityZone", str(m["AvailabilityZone"])))
	sb.WriteString(xmlTag("BackupRetentionPeriod", str(m["BackupRetentionPeriod"])))
	sb.WriteString(xmlTag("PreferredBackupWindow", str(m["PreferredBackupWindow"])))
	sb.WriteString(xmlTag("PreferredMaintenanceWindow", str(m["PreferredMaintenanceWindow"])))
	sb.WriteString(xmlTag("LicenseModel", str(m["LicenseModel"])))
	sb.WriteString(xmlTag("CharacterSetName", str(m["CharacterSetName"])))
	sb.WriteString(xmlTag("NcharCharacterSetName", str(m["NcharCharacterSetName"])))
	sb.WriteString(xmlTag("Timezone", str(m["Timezone"])))
	sb.WriteString(xmlTag("StorageType", str(m["StorageType"])))
	sb.WriteString(xmlTag("Iops", str(m["Iops"])))
	sb.WriteString(xmlTag("StorageThroughput", str(m["StorageThroughput"])))
	sb.WriteString(xmlTag("MaxAllocatedStorage", str(m["MaxAllocatedStorage"])))
	sb.WriteString(xmlTag("StorageEncrypted", str(m["StorageEncrypted"])))
	sb.WriteString(xmlTag("KmsKeyId", str(m["KmsKeyId"])))
	sb.WriteString(xmlTag("CACertificateIdentifier", str(m["CACertificateIdentifier"])))
	sb.WriteString(xmlTag("MonitoringInterval", str(m["MonitoringInterval"])))
	sb.WriteString(xmlTag("MonitoringRoleArn", str(m["MonitoringRoleArn"])))
	sb.WriteString(xmlTag("PerformanceInsightsEnabled", str(m["PerformanceInsightsEnabled"])))
	sb.WriteString(xmlTag("PerformanceInsightsKMSKeyId", str(m["PerformanceInsightsKMSKeyId"])))
	sb.WriteString(xmlTag("PerformanceInsightsRetentionPeriod", str(m["PerformanceInsightsRetentionPeriod"])))
	sb.WriteString(xmlTag("IAMDatabaseAuthenticationEnabled", str(m["IAMDatabaseAuthenticationEnabled"])))
	sb.WriteString(xmlTag("AutoMinorVersionUpgrade", str(m["AutoMinorVersionUpgrade"])))
	sb.WriteString(xmlTag("CopyTagsToSnapshot", str(m["CopyTagsToSnapshot"])))
	sb.WriteString(xmlTag("DeletionProtection", str(m["DeletionProtection"])))
	sb.WriteString(xmlTag("NetworkType", str(m["NetworkType"])))
	sb.WriteString(xmlTag("CustomerOwnedIpEnabled", str(m["CustomerOwnedIpEnabled"])))
	sb.WriteString(xmlTag("DedicatedLogVolume", str(m["DedicatedLogVolume"])))
	sb.WriteString(xmlTag("EngineLifecycleSupport", str(m["EngineLifecycleSupport"])))
	sb.WriteString(xmlTag("DatabaseInsightsMode", str(m["DatabaseInsightsMode"])))
	sb.WriteString(xmlTag("CustomIamInstanceProfile", str(m["CustomIamInstanceProfile"])))
	sb.WriteString(xmlTag("BackupTarget", str(m["BackupTarget"])))
	sb.WriteString(xmlTag("DbInstancePort", str(m["Port"])))
	sb.WriteString(encodeDBParameterGroups(m["DBParameterGroups"]))
	sb.WriteString(encodeVpcSecurityGroups(m["VpcSecurityGroups"]))
	sb.WriteString(encodeOptionGroupMemberships(m["OptionGroupMemberships"]))
	sb.WriteString(encodeStringList("EnabledCloudwatchLogsExports", m["EnabledCloudwatchLogsExports"]))
	if rr, ok := m["ReadReplicaSourceDBInstanceIdentifier"]; ok {
		sb.WriteString(xmlTag("ReadReplicaSourceDBInstanceIdentifier", str(rr)))
	}
	if dc, ok := m["DBClusterIdentifier"]; ok {
		sb.WriteString(xmlTag("DBClusterIdentifier", str(dc)))
	}
	if sg, ok := m["DBSubnetGroup"]; ok {
		sb.WriteString(encodeDBSubnetGroup(sg))
	}
	if roles, ok := m["AssociatedRoles"]; ok {
		sb.WriteString(encodeRDSRoles("DBInstanceRole", roles))
	}
	if tags, ok := m["TagList"]; ok {
		sb.WriteString(encodeRDSTagList(tags))
	}
	if pmv, ok := m["PendingModifiedValues"]; ok {
		sb.WriteString(`<PendingModifiedValues>` + encodePendingModifiedValues(pmv) + `</PendingModifiedValues>`)
	}
	sb.WriteString(`</DBInstance>`)
	return sb.String()
}

func encodeRDSRoles(member string, v any) string {
	var roles []map[string]any
	switch list := v.(type) {
	case []map[string]any:
		roles = list
	case []any:
		for _, item := range list {
			if m, ok := item.(map[string]any); ok {
				roles = append(roles, m)
			}
		}
	}
	var sb strings.Builder
	if len(roles) == 0 {
		sb.WriteString("<AssociatedRoles/>")
		return sb.String()
	}
	sb.WriteString("<AssociatedRoles>")
	for _, r := range roles {
		sb.WriteString("<" + member + ">")
		sb.WriteString(xmlTag("RoleArn", str(r["RoleArn"])))
		sb.WriteString(xmlTag("FeatureName", str(r["FeatureName"])))
		sb.WriteString(xmlTag("Status", str(r["Status"])))
		sb.WriteString("</" + member + ">")
	}
	sb.WriteString("</AssociatedRoles>")
	return sb.String()
}

func encodeDBParameterGroups(v any) string {
	groups, ok := v.([]map[string]any)
	if !ok {
		return "<DBParameterGroups/>"
	}
	var sb strings.Builder
	sb.WriteString("<DBParameterGroups>")
	for _, g := range groups {
		sb.WriteString("<DBParameterGroup>")
		sb.WriteString(xmlTag("DBParameterGroupName", str(g["DBParameterGroupName"])))
		sb.WriteString(xmlTag("ParameterApplyStatus", str(g["ParameterApplyStatus"])))
		sb.WriteString("</DBParameterGroup>")
	}
	sb.WriteString("</DBParameterGroups>")
	return sb.String()
}

func encodeVpcSecurityGroups(v any) string {
	groups, ok := v.([]map[string]any)
	if !ok {
		return "<VpcSecurityGroups/>"
	}
	var sb strings.Builder
	sb.WriteString("<VpcSecurityGroups>")
	for _, g := range groups {
		sb.WriteString("<VpcSecurityGroupMembership>")
		sb.WriteString(xmlTag("VpcSecurityGroupId", str(g["VpcSecurityGroupId"])))
		sb.WriteString(xmlTag("Status", str(g["Status"])))
		sb.WriteString("</VpcSecurityGroupMembership>")
	}
	sb.WriteString("</VpcSecurityGroups>")
	return sb.String()
}

func encodeOptionGroupMemberships(v any) string {
	groups, ok := v.([]map[string]any)
	if !ok {
		return "<OptionGroupMemberships/>"
	}
	var sb strings.Builder
	sb.WriteString("<OptionGroupMemberships>")
	for _, g := range groups {
		sb.WriteString("<OptionGroupMembership>")
		sb.WriteString(xmlTag("OptionGroupName", str(g["OptionGroupName"])))
		sb.WriteString(xmlTag("Status", str(g["Status"])))
		sb.WriteString("</OptionGroupMembership>")
	}
	sb.WriteString("</OptionGroupMemberships>")
	return sb.String()
}

func encodeStringList(element string, v any) string {
	var values []string
	switch list := v.(type) {
	case []string:
		values = list
	case []any:
		for _, item := range list {
			values = append(values, str(item))
		}
	}
	var sb strings.Builder
	sb.WriteString("<" + element + ">")
	for _, value := range values {
		sb.WriteString(xmlTag("member", value))
	}
	sb.WriteString("</" + element + ">")
	return sb.String()
}

func encodePendingModifiedValues(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	for k, val := range m {
		sb.WriteString(xmlTag(k, str(val)))
	}
	return sb.String()
}

func encodeEndpoint(v any) string {
	if v == nil {
		return ""
	}
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	out := xmlTag("Address", str(m["Address"])) + xmlTag("Port", str(m["Port"]))
	if hz := str(m["HostedZoneId"]); hz != "" {
		out += xmlTag("HostedZoneId", hz)
	}
	return out
}

func encodeDBCluster(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DBCluster>`)
	sb.WriteString(xmlTag("DBClusterIdentifier", str(m["DBClusterIdentifier"])))
	sb.WriteString(xmlTag("DBClusterArn", str(m["DBClusterArn"])))
	sb.WriteString(xmlTag("DbClusterResourceId", str(m["DbClusterResourceId"])))
	sb.WriteString(xmlTag("Status", str(m["Status"])))
	sb.WriteString(xmlTag("Engine", str(m["Engine"])))
	sb.WriteString(xmlTag("EngineVersion", str(m["EngineVersion"])))
	sb.WriteString(xmlTag("EngineMode", str(m["EngineMode"])))
	sb.WriteString(xmlTag("MasterUsername", str(m["MasterUsername"])))
	sb.WriteString(xmlTag("DatabaseName", str(m["DatabaseName"])))
	sb.WriteString(xmlTag("Port", str(m["Port"])))
	sb.WriteString(xmlTag("BackupRetentionPeriod", str(m["BackupRetentionPeriod"])))
	sb.WriteString(xmlTag("PreferredBackupWindow", str(m["PreferredBackupWindow"])))
	sb.WriteString(xmlTag("PreferredMaintenanceWindow", str(m["PreferredMaintenanceWindow"])))
	sb.WriteString(xmlTag("StorageEncrypted", str(m["StorageEncrypted"])))
	sb.WriteString(xmlTag("KmsKeyId", str(m["KmsKeyId"])))
	sb.WriteString(xmlTag("DeletionProtection", str(m["DeletionProtection"])))
	sb.WriteString(xmlTag("CopyTagsToSnapshot", str(m["CopyTagsToSnapshot"])))
	sb.WriteString(xmlTag("MultiAZ", str(m["MultiAZ"])))
	sb.WriteString(xmlTag("StorageType", str(m["StorageType"])))
	sb.WriteString(xmlTag("Iops", str(m["Iops"])))
	sb.WriteString(xmlTag("AllocatedStorage", str(m["AllocatedStorage"])))
	sb.WriteString(xmlTag("PerformanceInsightsEnabled", str(m["PerformanceInsightsEnabled"])))
	sb.WriteString(xmlTag("PerformanceInsightsKMSKeyId", str(m["PerformanceInsightsKMSKeyId"])))
	sb.WriteString(xmlTag("PerformanceInsightsRetentionPeriod", str(m["PerformanceInsightsRetentionPeriod"])))
	sb.WriteString(xmlTag("IAMDatabaseAuthenticationEnabled", str(m["IAMDatabaseAuthenticationEnabled"])))
	sb.WriteString(xmlTag("AutoMinorVersionUpgrade", str(m["AutoMinorVersionUpgrade"])))
	sb.WriteString(xmlTag("MonitoringInterval", str(m["MonitoringInterval"])))
	sb.WriteString(xmlTag("MonitoringRoleArn", str(m["MonitoringRoleArn"])))
	sb.WriteString(xmlTag("Endpoint", str(m["Endpoint"])))
	sb.WriteString(xmlTag("ReaderEndpoint", str(m["ReaderEndpoint"])))
	sb.WriteString(xmlTag("DBClusterParameterGroup", str(m["DBClusterParameterGroup"])))
	sb.WriteString(encodeVpcSecurityGroups(m["VpcSecurityGroups"]))
	sb.WriteString(encodeStringListWithMember("AvailabilityZones", "AvailabilityZone", m["AvailabilityZones"]))
	sb.WriteString(encodeStringList("EnabledCloudwatchLogsExports", m["EnabledCloudwatchLogsExports"]))
	if sg := str(m["DBSubnetGroup"]); sg != "" {
		sb.WriteString(xmlTag("DBSubnetGroup", sg))
	}
	if roles, ok := m["AssociatedRoles"]; ok {
		sb.WriteString(encodeRDSRoles("DBClusterRole", roles))
	}
	if tags, ok := m["TagList"]; ok {
		sb.WriteString(encodeRDSTagList(tags))
	}
	sb.WriteString(`<DBClusterMembers/>`)
	sb.WriteString(`<DBClusterOptionGroupMemberships/>`)
	sb.WriteString(`</DBCluster>`)
	return sb.String()
}

func encodeDBClusterParameterGroups(v any) string {
	groups, ok := v.([]map[string]any)
	if !ok {
		return "<DBClusterParameterGroups/>"
	}
	var sb strings.Builder
	sb.WriteString("<DBClusterParameterGroups>")
	for _, g := range groups {
		sb.WriteString("<DBClusterParameterGroup>")
		sb.WriteString(xmlTag("DBClusterParameterGroupName", str(g["DBClusterParameterGroupName"])))
		sb.WriteString("</DBClusterParameterGroup>")
	}
	sb.WriteString("</DBClusterParameterGroups>")
	return sb.String()
}

func encodeStringListWithMember(element, member string, v any) string {
	var values []string
	switch list := v.(type) {
	case []string:
		values = list
	case []any:
		for _, item := range list {
			values = append(values, str(item))
		}
	}
	var sb strings.Builder
	sb.WriteString("<" + element + ">")
	for _, value := range values {
		sb.WriteString(xmlTag(member, value))
	}
	sb.WriteString("</" + element + ">")
	return sb.String()
}

func encodeDBSubnetGroup(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DBSubnetGroup>`)
	sb.WriteString(xmlTag("DBSubnetGroupName", str(m["DBSubnetGroupName"])))
	sb.WriteString(xmlTag("DBSubnetGroupDescription", str(m["DBSubnetGroupDescription"])))
	sb.WriteString(xmlTag("VpcId", str(m["VpcId"])))
	sb.WriteString(xmlTag("SubnetGroupStatus", str(m["SubnetGroupStatus"])))
	if arn := str(m["DBSubnetGroupArn"]); arn != "" {
		sb.WriteString(xmlTag("DBSubnetGroupArn", arn))
	}
	sb.WriteString(`<Subnets>`)
	if subnets, ok := m["Subnets"].([]map[string]any); ok {
		for _, subnet := range subnets {
			sb.WriteString(`<Subnet>`)
			sb.WriteString(xmlTag("SubnetIdentifier", str(subnet["SubnetIdentifier"])))
			sb.WriteString(xmlTag("SubnetStatus", str(subnet["SubnetStatus"])))
			sb.WriteString(`</Subnet>`)
		}
	}
	sb.WriteString(`</Subnets>`)
	sb.WriteString(`</DBSubnetGroup>`)
	return sb.String()
}

func encodeDBSnapshot(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	fields := []string{
		"DBSnapshotIdentifier", "DBInstanceIdentifier", "SnapshotCreateTime",
		"Engine", "AllocatedStorage", "Status", "Port", "AvailabilityZone",
		"VpcId", "InstanceCreateTime", "MasterUsername", "EngineVersion",
		"LicenseModel", "SnapshotType", "Iops", "OptionGroupName",
		"PercentProgress", "SourceRegion", "SourceDBSnapshotIdentifier",
		"StorageType", "TdeCredentialArn", "Encrypted", "KmsKeyId",
		"DBSnapshotArn", "Timezone", "IAMDatabaseAuthenticationEnabled",
		"DbiResourceId",
	}
	var sb strings.Builder
	sb.WriteString(`<DBSnapshot>`)
	for _, field := range fields {
		if value := str(m[field]); value != "" {
			sb.WriteString(xmlTag(field, value))
		}
	}
	if tags, ok := m["TagList"]; ok {
		sb.WriteString(encodeRDSTagList(tags))
	}
	sb.WriteString(`</DBSnapshot>`)
	return sb.String()
}

func encodeDBSnapshotAttributes(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<DBSnapshotAttributesResult>`)
	sb.WriteString(xmlTag("DBSnapshotIdentifier", str(m["DBSnapshotIdentifier"])))
	sb.WriteString(`<DBSnapshotAttributes>`)
	for _, attr := range mapSlice(m["DBSnapshotAttributes"]) {
		sb.WriteString(`<DBSnapshotAttribute>`)
		sb.WriteString(xmlTag("AttributeName", str(attr["AttributeName"])))
		sb.WriteString(`<AttributeValues>`)
		for _, value := range stringSlice(attr["AttributeValues"]) {
			sb.WriteString(xmlTag("AttributeValue", value))
		}
		sb.WriteString(`</AttributeValues>`)
		sb.WriteString(`</DBSnapshotAttribute>`)
	}
	sb.WriteString(`</DBSnapshotAttributes>`)
	sb.WriteString(`</DBSnapshotAttributesResult>`)
	return sb.String()
}

func encodeDBOptionGroup(v any) string {
	m, ok := v.(map[string]any)
	if !ok {
		return ""
	}
	var sb strings.Builder
	sb.WriteString(`<OptionGroup>`)
	sb.WriteString(xmlTag("OptionGroupName", str(m["OptionGroupName"])))
	sb.WriteString(xmlTag("OptionGroupDescription", str(m["OptionGroupDescription"])))
	sb.WriteString(xmlTag("EngineName", str(m["EngineName"])))
	sb.WriteString(xmlTag("MajorEngineVersion", str(m["MajorEngineVersion"])))
	sb.WriteString(xmlTag("OptionGroupArn", str(m["OptionGroupArn"])))
	sb.WriteString(xmlTag("AllowsVpcAndNonVpcInstanceMemberships", boolStr(m["AllowsVpcAndNonVpcInstanceMemberships"])))
	sb.WriteString(`<Options>`)
	for _, opt := range mapSlice(m["Options"]) {
		sb.WriteString(encodeDBOption(opt))
	}
	sb.WriteString(`</Options>`)
	sb.WriteString(`</OptionGroup>`)
	return sb.String()
}

func encodeDBOption(m map[string]any) string {
	var sb strings.Builder
	sb.WriteString(`<Option>`)
	sb.WriteString(xmlTag("OptionName", str(m["OptionName"])))
	if desc := str(m["OptionDescription"]); desc != "" {
		sb.WriteString(xmlTag("OptionDescription", desc))
	}
	sb.WriteString(xmlTag("Persistent", boolStrDefault(m["Persistent"], true)))
	sb.WriteString(xmlTag("Permanent", boolStrDefault(m["Permanent"], false)))
	if port := str(m["Port"]); port != "" {
		sb.WriteString(xmlTag("Port", port))
	}
	if version := str(m["OptionVersion"]); version != "" {
		sb.WriteString(xmlTag("OptionVersion", version))
	}
	if memberships := mapSlice(m["VpcSecurityGroupMemberships"]); len(memberships) > 0 {
		sb.WriteString(`<VpcSecurityGroupMemberships>`)
		for _, membership := range memberships {
			sb.WriteString(`<VpcSecurityGroupMembership>`)
			sb.WriteString(xmlTag("VpcSecurityGroupId", str(membership["VpcSecurityGroupId"])))
			if status := str(membership["Status"]); status != "" {
				sb.WriteString(xmlTag("Status", status))
			}
			sb.WriteString(`</VpcSecurityGroupMembership>`)
		}
		sb.WriteString(`</VpcSecurityGroupMemberships>`)
	}
	if settings := mapSlice(m["OptionSettings"]); len(settings) > 0 {
		sb.WriteString(`<OptionSettings>`)
		for _, setting := range settings {
			sb.WriteString(`<OptionSetting>`)
			sb.WriteString(xmlTag("Name", str(setting["Name"])))
			sb.WriteString(xmlTag("Value", str(setting["Value"])))
			if applyType := str(setting["ApplyType"]); applyType != "" {
				sb.WriteString(xmlTag("ApplyType", applyType))
			}
			sb.WriteString(xmlTag("IsModifiable", boolStrDefault(setting["IsModifiable"], true)))
			sb.WriteString(xmlTag("IsCollection", boolStrDefault(setting["IsCollection"], false)))
			sb.WriteString(`</OptionSetting>`)
		}
		sb.WriteString(`</OptionSettings>`)
	}
	sb.WriteString(`</Option>`)
	return sb.String()
}

func boolStrDefault(v any, def bool) string {
	switch b := v.(type) {
	case bool:
		return boolStr(b)
	case string:
		if b != "" {
			return b
		}
	}
	return boolStr(def)
}

// flattenQueryValues converts url.Values to a flat map[string]any.
func flattenQueryValues(values url.Values) map[string]any {
	params := make(map[string]any, len(values))
	for k, vs := range values {
		if len(vs) > 0 {
			params[k] = vs[0]
		}
	}
	return params
}
