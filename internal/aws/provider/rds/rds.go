// Package rds implements the RDS provider (RelationalProvider).
package rds

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"text/template"

	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// RelationalProvider handles RDS DB instances, clusters, and subnet groups.
type RelationalProvider struct {
	resources    store.ResourceStore
	endpointHost endpointHostTemplates
}

// Option customises a RelationalProvider.
type Option func(*RelationalProvider)

type endpointHostTemplates struct {
	general       string
	instance      string
	cluster       string
	clusterReader string
}

// WithEndpointHostTemplate sets the fallback endpoint host template for every
// RDS endpoint (instance, cluster writer and cluster reader) whose more
// specific template is unset. Supported placeholders: {id}/{identifier},
// {region}, and {role} (instance, writer, reader).
func WithEndpointHostTemplate(template string) Option {
	return func(p *RelationalProvider) { p.endpointHost.general = strings.TrimSpace(template) }
}

// WithInstanceEndpointHostTemplate sets the endpoint host template for DB
// instances.
func WithInstanceEndpointHostTemplate(template string) Option {
	return func(p *RelationalProvider) { p.endpointHost.instance = strings.TrimSpace(template) }
}

// WithClusterEndpointHostTemplate sets the endpoint host template for DB
// cluster writer endpoints.
func WithClusterEndpointHostTemplate(template string) Option {
	return func(p *RelationalProvider) { p.endpointHost.cluster = strings.TrimSpace(template) }
}

// WithClusterReaderEndpointHostTemplate sets the endpoint host template for DB
// cluster reader endpoints.
func WithClusterReaderEndpointHostTemplate(template string) Option {
	return func(p *RelationalProvider) { p.endpointHost.clusterReader = strings.TrimSpace(template) }
}

func New(resources store.ResourceStore, opts ...Option) *RelationalProvider {
	p := &RelationalProvider{resources: resources}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// DescribeGlobalClusters is a metadata-only view. JaisCloud does not model
// cross-region global clusters; Terraform probes it after reading an Aurora
// cluster and treats an empty list as "not a global cluster".
func (p *RelationalProvider) DescribeGlobalClusters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{"GlobalClusters": []map[string]any{}}), nil
}

func (p *RelationalProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"RDS.CreateDBInstance":       p.CreateDBInstance,
		"RDS.DescribeDBInstances":    p.DescribeDBInstances,
		"RDS.ModifyDBInstance":       p.ModifyDBInstance,
		"RDS.DeleteDBInstance":       p.DeleteDBInstance,
		"RDS.CreateDBCluster":        p.CreateDBCluster,
		"RDS.DescribeDBClusters":     p.DescribeDBClusters,
		"RDS.ModifyDBCluster":        p.ModifyDBCluster,
		"RDS.DeleteDBCluster":        p.DeleteDBCluster,
		"RDS.CreateDBSubnetGroup":    p.CreateDBSubnetGroup,
		"RDS.DescribeDBSubnetGroups": p.DescribeDBSubnetGroups,
		"RDS.DeleteDBSubnetGroup":    p.DeleteDBSubnetGroup,
		// DB Option Groups
		"RDS.CreateOptionGroup":    p.CreateOptionGroup,
		"RDS.DescribeOptionGroups": p.DescribeOptionGroups,
		"RDS.ModifyOptionGroup":    p.ModifyOptionGroup,
		"RDS.DeleteOptionGroup":    p.DeleteOptionGroup,
		// Snapshots (14.7)
		"RDS.CreateDBSnapshot":             p.CreateDBSnapshot,
		"RDS.DescribeDBSnapshots":          p.DescribeDBSnapshots,
		"RDS.DescribeDBSnapshotAttributes": p.DescribeDBSnapshotAttributes,
		"RDS.ModifyDBSnapshotAttribute":    p.ModifyDBSnapshotAttribute,
		"RDS.DeleteDBSnapshot":             p.DeleteDBSnapshot,
		"RDS.CopyDBSnapshot":               p.CopyDBSnapshot,
		// Tagging (14.7)
		"RDS.AddTagsToResource":      p.AddTagsToResource,
		"RDS.RemoveTagsFromResource": p.RemoveTagsFromResource,
		"RDS.ListTagsForResource":    p.ListTagsForResource,
		// Parameter Groups
		"RDS.CreateDBParameterGroup":           p.CreateDBParameterGroup,
		"RDS.DescribeDBParameterGroups":        p.DescribeDBParameterGroups,
		"RDS.ModifyDBParameterGroup":           p.ModifyDBParameterGroup,
		"RDS.DescribeDBParameters":             p.DescribeDBParameters,
		"RDS.ResetDBParameterGroup":            p.ResetDBParameterGroup,
		"RDS.DeleteDBParameterGroup":           p.DeleteDBParameterGroup,
		"RDS.DescribeGlobalClusters":           p.DescribeGlobalClusters,
		"RDS.CreateDBClusterParameterGroup":    p.CreateDBClusterParameterGroup,
		"RDS.DescribeDBClusterParameterGroups": p.DescribeDBClusterParameterGroups,
		"RDS.ModifyDBClusterParameterGroup":    p.ModifyDBClusterParameterGroup,
		"RDS.DescribeDBClusterParameters":      p.DescribeDBClusterParameters,
		"RDS.ResetDBClusterParameterGroup":     p.ResetDBClusterParameterGroup,
		"RDS.DeleteDBClusterParameterGroup":    p.DeleteDBClusterParameterGroup,
		// Restore
		"RDS.RestoreDBInstanceFromDBSnapshot": p.RestoreDBInstanceFromDBSnapshot,
		// Lifecycle
		"RDS.RebootDBInstance":            p.RebootDBInstance,
		"RDS.StartDBInstance":             p.StartDBInstance,
		"RDS.StopDBInstance":              p.StopDBInstance,
		"RDS.PromoteReadReplica":          p.PromoteReadReplica,
		"RDS.CreateDBInstanceReadReplica": p.CreateDBInstanceReadReplica,
		// IAM role associations
		"RDS.AddRoleToDBInstance":      p.AddRoleToDBInstance,
		"RDS.RemoveRoleFromDBInstance": p.RemoveRoleFromDBInstance,
		"RDS.AddRoleToDBCluster":       p.AddRoleToDBCluster,
		"RDS.RemoveRoleFromDBCluster":  p.RemoveRoleFromDBCluster,
	}
}

const (
	rtDBInstance              = "rds_db_instance"
	rtDBCluster               = "rds_db_cluster"
	rtDBSubnetGroup           = "rds_db_subnet_group"
	rtDBParameterGroup        = "rds_db_parameter_group"
	rtDBClusterParameterGroup = "rds_db_cluster_parameter_group"
	rtDBOptionGroup           = "rds_db_option_group"
)

func newID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return fmt.Sprintf("%X", b)
}

func newDbiResourceID() string {
	const alphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"
	b := make([]byte, 26)
	rand.Read(b)
	for i := range b {
		b[i] = alphabet[int(b[i])%len(alphabet)]
	}
	return "db-" + string(b)
}

func defaultBackupWindow() string      { return "03:00-03:30" }
func defaultMaintenanceWindow() string { return "sun:04:00-sun:04:30" }
func defaultCACertificateIdentifier() string {
	return "rds-ca-rsa2048-g1"
}

func defaultLicenseModel(engine string) string {
	switch strings.ToLower(engine) {
	case "postgres", "aurora-postgresql":
		return "postgresql-license"
	case "oracle-ee", "oracle-se2":
		return "bring-your-own-license"
	case "sqlserver-se", "sqlserver-ee", "sqlserver-ex", "sqlserver-web":
		return "license-included"
	default:
		return "general-public-license"
	}
}

func defaultStorageType(engine string) string {
	switch strings.ToLower(engine) {
	case "aurora", "aurora-mysql", "aurora-postgresql":
		return "aurora"
	default:
		return "gp2"
	}
}

// stringListParam reads a Query-protocol string list, accepting both the SDK
// v2 member name and the generic "member" shape.
func stringListParam(params map[string]any, prefixes ...string) []string {
	for _, prefix := range prefixes {
		var out []string
		for i := 1; ; i++ {
			v := strParam(params, fmt.Sprintf("%s.%d", prefix, i))
			if v == "" {
				break
			}
			out = append(out, v)
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

// boolParamWithDefault distinguishes an omitted bool from an explicit false.
func boolParamWithDefault(params map[string]any, key string, def bool) bool {
	if _, ok := params[key]; ok {
		return boolParam(params, key)
	}
	return def
}

func tagsToList(tags map[string]string) []map[string]any {
	list := make([]map[string]any, 0, len(tags))
	for k, v := range tags {
		list = append(list, map[string]any{"Key": k, "Value": v})
	}
	return list
}

// rdsRole is an IAM role association on a DB instance or DB cluster.
type rdsRole struct {
	RoleArn     string `json:"RoleArn"`
	FeatureName string `json:"FeatureName"`
	Status      string `json:"Status"`
}

func rolesToWire(roles []rdsRole) []map[string]any {
	out := make([]map[string]any, 0, len(roles))
	for _, r := range roles {
		status := r.Status
		if status == "" {
			status = "ACTIVE"
		}
		out = append(out, map[string]any{
			"RoleArn":     r.RoleArn,
			"FeatureName": r.FeatureName,
			"Status":      status,
		})
	}
	return out
}

func dbInstanceNotFoundError() *model.ProviderError {
	return &model.ProviderError{Code: "DBInstanceNotFound", Message: "DB instance not found", HTTPStatus: http.StatusNotFound}
}

// updateDBInstance performs an atomic read-modify-write of a DB instance record.
// Using UpsertAtomic for every mutation of the record (modifications, role
// associations, status transitions) prevents concurrent writes from replacing
// the record with a stale copy and losing each other's changes.
func (p *RelationalProvider) updateDBInstance(ctx context.Context, account, region, id string, mutate func(*dbInstance) error) (dbInstance, error) {
	var out dbInstance
	_, err := p.resources.UpsertAtomic(ctx, account, region, rtDBInstance, id,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return store.ResourceEntry{}, dbInstanceNotFoundError()
			}
			var inst dbInstance
			if err := json.Unmarshal(current.Data, &inst); err != nil {
				return store.ResourceEntry{}, err
			}
			if err := mutate(&inst); err != nil {
				return store.ResourceEntry{}, err
			}
			data, err := json.Marshal(inst)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			out = inst
			return store.ResourceEntry{Data: data}, nil
		})
	if err != nil {
		return dbInstance{}, err
	}
	return out, nil
}

func dbClusterNotFoundError() *model.ProviderError {
	return &model.ProviderError{Code: "DBClusterNotFoundFault", Message: "DB cluster not found", HTTPStatus: http.StatusNotFound}
}

// updateDBCluster is the cluster counterpart to updateDBInstance.
func (p *RelationalProvider) updateDBCluster(ctx context.Context, account, region, id string, mutate func(*dbCluster) error) (dbCluster, error) {
	var out dbCluster
	_, err := p.resources.UpsertAtomic(ctx, account, region, rtDBCluster, id,
		func(current store.ResourceEntry, exists bool) (store.ResourceEntry, error) {
			if !exists {
				return store.ResourceEntry{}, dbClusterNotFoundError()
			}
			var c dbCluster
			if err := json.Unmarshal(current.Data, &c); err != nil {
				return store.ResourceEntry{}, err
			}
			if err := mutate(&c); err != nil {
				return store.ResourceEntry{}, err
			}
			data, err := json.Marshal(c)
			if err != nil {
				return store.ResourceEntry{}, err
			}
			out = c
			return store.ResourceEntry{Data: data}, nil
		})
	if err != nil {
		return dbCluster{}, err
	}
	return out, nil
}

// ─── DB Instances ─────────────────────────────────────────────────────────────

type dbInstance struct {
	DBInstanceIdentifier                  string    `json:"DBInstanceIdentifier"`
	DBInstanceClass                       string    `json:"DBInstanceClass"`
	Engine                                string    `json:"Engine"`
	DBInstanceStatus                      string    `json:"DBInstanceStatus"`
	MasterUsername                        string    `json:"MasterUsername"`
	MasterUserPassword                    string    `json:"MasterUserPassword,omitempty"`
	DBName                                string    `json:"DBName"`
	AllocatedStorage                      int       `json:"AllocatedStorage"`
	MultiAZ                               bool      `json:"MultiAZ"`
	EngineVersion                         string    `json:"EngineVersion"`
	PubliclyAccessible                    bool      `json:"PubliclyAccessible"`
	Port                                  int       `json:"Port"`
	DBInstanceArn                         string    `json:"DBInstanceArn"`
	DbiResourceId                         string    `json:"DbiResourceId"`
	AvailabilityZone                      string    `json:"AvailabilityZone"`
	BackupRetentionPeriod                 int       `json:"BackupRetentionPeriod"`
	PreferredBackupWindow                 string    `json:"PreferredBackupWindow"`
	PreferredMaintenanceWindow            string    `json:"PreferredMaintenanceWindow"`
	LicenseModel                          string    `json:"LicenseModel"`
	CharacterSetName                      string    `json:"CharacterSetName"`
	NcharCharacterSetName                 string    `json:"NcharCharacterSetName"`
	Timezone                              string    `json:"Timezone"`
	StorageType                           string    `json:"StorageType"`
	Iops                                  int       `json:"Iops"`
	StorageThroughput                     int       `json:"StorageThroughput"`
	MaxAllocatedStorage                   int       `json:"MaxAllocatedStorage"`
	StorageEncrypted                      bool      `json:"StorageEncrypted"`
	KmsKeyId                              string    `json:"KmsKeyId"`
	CACertificateIdentifier               string    `json:"CACertificateIdentifier"`
	MonitoringInterval                    int       `json:"MonitoringInterval"`
	MonitoringRoleArn                     string    `json:"MonitoringRoleArn"`
	PerformanceInsightsEnabled            bool      `json:"PerformanceInsightsEnabled"`
	PerformanceInsightsKMSKeyId           string    `json:"PerformanceInsightsKMSKeyId"`
	PerformanceInsightsRetentionPeriod    int       `json:"PerformanceInsightsRetentionPeriod"`
	IAMDatabaseAuthenticationEnabled      bool      `json:"IAMDatabaseAuthenticationEnabled"`
	AutoMinorVersionUpgrade               bool      `json:"AutoMinorVersionUpgrade"`
	EnabledCloudwatchLogsExports          []string  `json:"EnabledCloudwatchLogsExports,omitempty"`
	CopyTagsToSnapshot                    bool      `json:"CopyTagsToSnapshot"`
	DeletionProtection                    bool      `json:"DeletionProtection"`
	OptionGroupName                       string    `json:"OptionGroupName"`
	DBSubnetGroupName                     string    `json:"DBSubnetGroupName"`
	DBParameterGroupName                  string    `json:"DBParameterGroupName"`
	DBClusterIdentifier                   string    `json:"DBClusterIdentifier,omitempty"`
	VpcSecurityGroupIds                   []string  `json:"VpcSecurityGroupIds,omitempty"`
	NetworkType                           string    `json:"NetworkType"`
	CustomerOwnedIpEnabled                bool      `json:"CustomerOwnedIpEnabled"`
	DedicatedLogVolume                    bool      `json:"DedicatedLogVolume"`
	EngineLifecycleSupport                string    `json:"EngineLifecycleSupport"`
	DatabaseInsightsMode                  string    `json:"DatabaseInsightsMode"`
	CustomIamInstanceProfile              string    `json:"CustomIamInstanceProfile"`
	BackupTarget                          string    `json:"BackupTarget"`
	ReadReplicaSourceDBInstanceIdentifier string    `json:"ReadReplicaSourceDBInstanceIdentifier,omitempty"`
	AssociatedRoles                       []rdsRole `json:"AssociatedRoles,omitempty"`
}

func (d dbInstance) toWire() map[string]any {
	return d.toWireWithAddress(d.endpointAddress())
}

func (d dbInstance) toWireWithAddress(address string) map[string]any {
	port := d.Port
	if port == 0 {
		port = defaultPort(d.Engine)
	}
	dbParameterGroups := []map[string]any{}
	if d.DBParameterGroupName != "" {
		dbParameterGroups = append(dbParameterGroups, map[string]any{
			"DBParameterGroupName": d.DBParameterGroupName,
			"ParameterApplyStatus": "in-sync",
		})
	}
	vpcSecurityGroups := make([]map[string]any, 0, len(d.VpcSecurityGroupIds))
	for _, id := range d.VpcSecurityGroupIds {
		vpcSecurityGroups = append(vpcSecurityGroups, map[string]any{
			"VpcSecurityGroupId": id,
			"Status":             "active",
		})
	}
	optionGroups := []map[string]any{}
	if d.OptionGroupName != "" {
		optionGroups = append(optionGroups, map[string]any{
			"OptionGroupName": d.OptionGroupName,
			"Status":          "in-sync",
		})
	}
	logs := d.EnabledCloudwatchLogsExports
	if logs == nil {
		logs = []string{}
	}
	w := map[string]any{
		"DBInstanceIdentifier":               d.DBInstanceIdentifier,
		"DBInstanceClass":                    d.DBInstanceClass,
		"Engine":                             d.Engine,
		"DBInstanceStatus":                   d.DBInstanceStatus,
		"MasterUsername":                     d.MasterUsername,
		"DBName":                             d.DBName,
		"AllocatedStorage":                   fmt.Sprintf("%d", d.AllocatedStorage),
		"MultiAZ":                            fmt.Sprintf("%v", d.MultiAZ),
		"EngineVersion":                      d.EngineVersion,
		"PubliclyAccessible":                 fmt.Sprintf("%v", d.PubliclyAccessible),
		"DBInstanceArn":                      d.DBInstanceArn,
		"DbiResourceId":                      d.DbiResourceId,
		"AvailabilityZone":                   d.AvailabilityZone,
		"DBSubnetGroupName":                  d.DBSubnetGroupName,
		"DBParameterGroups":                  dbParameterGroups,
		"VpcSecurityGroups":                  vpcSecurityGroups,
		"OptionGroupMemberships":             optionGroups,
		"BackupRetentionPeriod":              fmt.Sprintf("%d", d.BackupRetentionPeriod),
		"PreferredBackupWindow":              d.PreferredBackupWindow,
		"PreferredMaintenanceWindow":         d.PreferredMaintenanceWindow,
		"LicenseModel":                       d.LicenseModel,
		"CharacterSetName":                   d.CharacterSetName,
		"NcharCharacterSetName":              d.NcharCharacterSetName,
		"Timezone":                           d.Timezone,
		"StorageType":                        d.StorageType,
		"Iops":                               fmt.Sprintf("%d", d.Iops),
		"StorageThroughput":                  fmt.Sprintf("%d", d.StorageThroughput),
		"MaxAllocatedStorage":                fmt.Sprintf("%d", d.MaxAllocatedStorage),
		"StorageEncrypted":                   fmt.Sprintf("%v", d.StorageEncrypted),
		"KmsKeyId":                           d.KmsKeyId,
		"CACertificateIdentifier":            d.CACertificateIdentifier,
		"MonitoringInterval":                 fmt.Sprintf("%d", d.MonitoringInterval),
		"MonitoringRoleArn":                  d.MonitoringRoleArn,
		"PerformanceInsightsEnabled":         fmt.Sprintf("%v", d.PerformanceInsightsEnabled),
		"PerformanceInsightsKMSKeyId":        d.PerformanceInsightsKMSKeyId,
		"PerformanceInsightsRetentionPeriod": fmt.Sprintf("%d", d.PerformanceInsightsRetentionPeriod),
		"IAMDatabaseAuthenticationEnabled":   fmt.Sprintf("%v", d.IAMDatabaseAuthenticationEnabled),
		"AutoMinorVersionUpgrade":            fmt.Sprintf("%v", d.AutoMinorVersionUpgrade),
		"EnabledCloudwatchLogsExports":       logs,
		"CopyTagsToSnapshot":                 fmt.Sprintf("%v", d.CopyTagsToSnapshot),
		"DeletionProtection":                 fmt.Sprintf("%v", d.DeletionProtection),
		"NetworkType":                        d.NetworkType,
		"CustomerOwnedIpEnabled":             fmt.Sprintf("%v", d.CustomerOwnedIpEnabled),
		"DedicatedLogVolume":                 fmt.Sprintf("%v", d.DedicatedLogVolume),
		"EngineLifecycleSupport":             d.EngineLifecycleSupport,
		"DatabaseInsightsMode":               d.DatabaseInsightsMode,
		"CustomIamInstanceProfile":           d.CustomIamInstanceProfile,
		"BackupTarget":                       d.BackupTarget,
		"Port":                               fmt.Sprintf("%d", port),
		"Endpoint": map[string]any{
			"Address": address,
			"Port":    fmt.Sprintf("%d", port),
		},
		"AssociatedRoles": rolesToWire(d.AssociatedRoles),
	}
	if d.DBSubnetGroupName != "" {
		w["DBSubnetGroup"] = map[string]any{
			"DBSubnetGroupName":        d.DBSubnetGroupName,
			"DBSubnetGroupDescription": "",
		}
	}
	if d.DBClusterIdentifier != "" {
		w["DBClusterIdentifier"] = d.DBClusterIdentifier
	}
	if d.ReadReplicaSourceDBInstanceIdentifier != "" {
		w["ReadReplicaSourceDBInstanceIdentifier"] = d.ReadReplicaSourceDBInstanceIdentifier
	}
	return w
}

// endpointAddress returns the default DNS address for this DB instance.
// Format: <id>.<region>.rds.localhost
// The region is embedded via the dbInstance.DBInstanceArn field; however since
// we don't store region directly we parse it, or use a sensible default.
func (d dbInstance) endpointAddress() string {
	return d.DBInstanceIdentifier + "." + rdsResourceRegion(d.DBInstanceArn, "us-east-1") + ".rds.localhost"
}

func rdsResourceRegion(arn, fallback string) string {
	if arn != "" {
		parts := strings.Split(arn, ":")
		if len(parts) >= 4 && parts[3] != "" {
			return parts[3]
		}
	}
	return fallback
}

// applyEndpointHostTemplate substitutes the supported endpoint placeholders.
// Both simple token forms ({id}, ${id}, <id>) and Go text/template field forms
// ({{.Identifier}}) are accepted.
func applyEndpointHostTemplate(tmpl, id, region, role string) string {
	pairs := [][2]string{
		{"{{identifier}}", id}, {"{{id}}", id}, {"{{name}}", id},
		{"{{region}}", region}, {"{{role}}", role}, {"{{kind}}", role},
		{"${identifier}", id}, {"${id}", id}, {"${name}", id},
		{"${region}", region}, {"${role}", role}, {"${kind}", role},
		{"{identifier}", id}, {"{ID}", id}, {"{Identifier}", id},
		{"{id}", id}, {"{name}", id},
		{"{db_identifier}", id}, {"{db_id}", id},
		{"{region}", region}, {"{Region}", region},
		{"{role}", role}, {"{Role}", role}, {"{role_name}", role}, {"{kind}", role},
		{"<identifier>", id}, {"<id>", id}, {"<region>", region}, {"<role>", role},
	}
	out := tmpl
	for _, pair := range pairs {
		out = strings.ReplaceAll(out, pair[0], pair[1])
	}
	if strings.Contains(out, "{{") {
		if t, err := template.New("rds-endpoint").Parse(out); err == nil {
			var buf strings.Builder
			data := map[string]string{
				"ID": id, "Id": id, "Identifier": id, "Name": id,
				"Region": region, "Role": role, "Kind": role,
			}
			if err := t.Execute(&buf, data); err == nil {
				return buf.String()
			}
		}
	}
	return out
}

func (p *RelationalProvider) instanceEndpointAddress(d dbInstance) string {
	template := firstNonEmpty(p.endpointHost.instance, p.endpointHost.general)
	region := rdsResourceRegion(d.DBInstanceArn, "us-east-1")
	if template != "" {
		return applyEndpointHostTemplate(template, d.DBInstanceIdentifier, region, "instance")
	}
	return d.DBInstanceIdentifier + "." + region + ".rds.localhost"
}

func defaultPort(engine string) int {
	switch strings.ToLower(engine) {
	case "mysql", "mariadb", "aurora", "aurora-mysql":
		return 3306
	case "postgres", "aurora-postgresql":
		return 5432
	case "sqlserver-se", "sqlserver-ee", "sqlserver-ex", "sqlserver-web":
		return 1433
	case "oracle-ee", "oracle-se2":
		return 1521
	}
	return 3306
}

func defaultEngineVersion(engine string) string {
	switch strings.ToLower(engine) {
	case "mysql":
		return "8.0"
	case "mariadb":
		return "10.11"
	case "postgres", "aurora-postgresql":
		return "15"
	case "oracle-ee", "oracle-se2":
		return "19c"
	case "sqlserver-se", "sqlserver-ee", "sqlserver-ex", "sqlserver-web":
		return "15.0"
	default:
		return "8.0"
	}
}

func (p *RelationalProvider) instanceWire(d dbInstance) map[string]any {
	return d.toWireWithAddress(p.instanceEndpointAddress(d))
}

func (p *RelationalProvider) CreateDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	if id == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBInstanceIdentifier is required", HTTPStatus: http.StatusBadRequest}
	}
	engine := strParam(nr.Params, "Engine")
	allocStorage := intParam(nr.Params, "AllocatedStorage", 20)
	ev := strParam(nr.Params, "EngineVersion")
	if ev == "" {
		ev = defaultEngineVersion(engine)
	}
	port := intParam(nr.Params, "Port", 0)
	if port == 0 {
		port = defaultPort(engine)
	}
	az := strParam(nr.Params, "AvailabilityZone")
	if az == "" {
		az = nr.Region + "a"
	}
	storageType := strParam(nr.Params, "StorageType")
	if storageType == "" {
		storageType = defaultStorageType(engine)
	}
	licenseModel := strParam(nr.Params, "LicenseModel")
	if licenseModel == "" {
		licenseModel = defaultLicenseModel(engine)
	}
	backupWindow := strParam(nr.Params, "PreferredBackupWindow")
	if backupWindow == "" {
		backupWindow = defaultBackupWindow()
	}
	maintenanceWindow := strParam(nr.Params, "PreferredMaintenanceWindow")
	if maintenanceWindow == "" {
		maintenanceWindow = defaultMaintenanceWindow()
	}
	caCert := strParam(nr.Params, "CACertificateIdentifier")
	if caCert == "" {
		caCert = defaultCACertificateIdentifier()
	}
	optionGroup := strParam(nr.Params, "OptionGroupName")
	if optionGroup == "" {
		optionGroup = "default:" + engine
	}
	storageEncrypted := boolParamWithDefault(nr.Params, "StorageEncrypted", false)
	performanceInsights := boolParamWithDefault(nr.Params, "EnablePerformanceInsights", false)
	piRetention := intParam(nr.Params, "PerformanceInsightsRetentionPeriod", 0)
	if performanceInsights && piRetention == 0 {
		piRetention = 7
	}
	networkType := strParam(nr.Params, "NetworkType")
	if networkType == "" {
		networkType = "IPV4"
	}
	inst := dbInstance{
		DBInstanceIdentifier:               id,
		DBInstanceClass:                    strParam(nr.Params, "DBInstanceClass"),
		Engine:                             engine,
		DBInstanceStatus:                   "available",
		MasterUsername:                     strParam(nr.Params, "MasterUsername"),
		MasterUserPassword:                 strParam(nr.Params, "MasterUserPassword"),
		DBName:                             strParam(nr.Params, "DBName"),
		AllocatedStorage:                   allocStorage,
		MultiAZ:                            boolParam(nr.Params, "MultiAZ"),
		EngineVersion:                      ev,
		PubliclyAccessible:                 boolParam(nr.Params, "PubliclyAccessible"),
		Port:                               port,
		DBInstanceArn:                      nr.ResourceID("rds-instance", id),
		DbiResourceId:                      newDbiResourceID(),
		AvailabilityZone:                   az,
		BackupRetentionPeriod:              intParam(nr.Params, "BackupRetentionPeriod", 1),
		PreferredBackupWindow:              backupWindow,
		PreferredMaintenanceWindow:         maintenanceWindow,
		LicenseModel:                       licenseModel,
		CharacterSetName:                   strParam(nr.Params, "CharacterSetName"),
		NcharCharacterSetName:              strParam(nr.Params, "NcharCharacterSetName"),
		Timezone:                           strParam(nr.Params, "Timezone"),
		StorageType:                        storageType,
		Iops:                               intParam(nr.Params, "Iops", 0),
		StorageThroughput:                  intParam(nr.Params, "StorageThroughput", 0),
		MaxAllocatedStorage:                intParam(nr.Params, "MaxAllocatedStorage", 0),
		StorageEncrypted:                   storageEncrypted,
		KmsKeyId:                           strParam(nr.Params, "KmsKeyId"),
		CACertificateIdentifier:            caCert,
		MonitoringInterval:                 intParam(nr.Params, "MonitoringInterval", 0),
		MonitoringRoleArn:                  strParam(nr.Params, "MonitoringRoleArn"),
		PerformanceInsightsEnabled:         performanceInsights,
		PerformanceInsightsKMSKeyId:        strParam(nr.Params, "PerformanceInsightsKMSKeyId"),
		PerformanceInsightsRetentionPeriod: piRetention,
		IAMDatabaseAuthenticationEnabled:   boolParam(nr.Params, "EnableIAMDatabaseAuthentication"),
		AutoMinorVersionUpgrade:            boolParamWithDefault(nr.Params, "AutoMinorVersionUpgrade", true),
		EnabledCloudwatchLogsExports:       stringListParam(nr.Params, "EnableCloudwatchLogsExports.member", "EnableCloudwatchLogsExports.EnableCloudwatchLogsExport"),
		CopyTagsToSnapshot:                 boolParam(nr.Params, "CopyTagsToSnapshot"),
		DeletionProtection:                 boolParam(nr.Params, "DeletionProtection"),
		OptionGroupName:                    optionGroup,
		DBSubnetGroupName:                  strParam(nr.Params, "DBSubnetGroupName"),
		DBParameterGroupName:               strParam(nr.Params, "DBParameterGroupName"),
		DBClusterIdentifier:                strParam(nr.Params, "DBClusterIdentifier"),
		VpcSecurityGroupIds:                parseVpcSecurityGroupIds(nr.Params),
		NetworkType:                        networkType,
		CustomerOwnedIpEnabled:             boolParam(nr.Params, "CustomerOwnedIpEnabled"),
		DedicatedLogVolume:                 boolParam(nr.Params, "DedicatedLogVolume"),
		EngineLifecycleSupport:             strParam(nr.Params, "EngineLifecycleSupport"),
		DatabaseInsightsMode:               strParam(nr.Params, "DatabaseInsightsMode"),
		CustomIamInstanceProfile:           strParam(nr.Params, "CustomIamInstanceProfile"),
		BackupTarget:                       strParam(nr.Params, "BackupTarget"),
	}
	tags := extractRDSTags(nr.Params)
	data, _ := json.Marshal(inst)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBInstanceAlreadyExists", Message: "DB instance already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, inst.DBInstanceArn, tags)
	}
	wire := p.instanceWire(inst)
	wire["TagList"] = tagsToList(tags)
	return &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data:       map[string]any{"DBInstance": wire},
	}, nil
}

// parseRDSFilters parses both the SDK v2 filter shape
// (Filters.Filter.N.Name / Filters.Filter.N.Values.Value.M) and the legacy
// Filters.member.N shape.
func parseRDSFilters(params map[string]any) map[string][]string {
	filters := map[string][]string{}
	for _, shape := range []struct {
		item   string
		values string
	}{
		{"Filters.Filter", "Values.Value"},
		{"Filters.member", "Values.member"},
	} {
		found := false
		for i := 1; ; i++ {
			prefix := fmt.Sprintf("%s.%d", shape.item, i)
			name := strParam(params, prefix+".Name")
			if name == "" {
				break
			}
			found = true
			var vals []string
			for j := 1; ; j++ {
				v := strParam(params, fmt.Sprintf("%s.%s.%d", prefix, shape.values, j))
				if v == "" {
					break
				}
				vals = append(vals, v)
			}
			if len(vals) > 0 {
				filters[name] = vals
			}
		}
		if found {
			break
		}
	}
	return filters
}

func matchesAny(val string, allowed []string) bool {
	for _, a := range allowed {
		if val == a {
			return true
		}
	}
	return false
}

func (p *RelationalProvider) DescribeDBInstances(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	if id != "" {
		e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBInstance, id)
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBInstanceNotFound", Message: "DB instance not found", HTTPStatus: http.StatusNotFound}
		}
		if err != nil {
			return nil, err
		}
		var inst dbInstance
		json.Unmarshal(e.Data, &inst)
		wire := p.instanceWire(inst)
		wire["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, inst.DBInstanceArn))
		return provider.OK(map[string]any{"DBInstances": []map[string]any{wire}}), nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBInstance, "")
	if err != nil {
		return nil, err
	}

	filters := parseRDSFilters(nr.Params)
	var all []dbInstance
	for _, e := range entries {
		var inst dbInstance
		json.Unmarshal(e.Data, &inst)
		if vals, ok := filters["db-instance-id"]; ok && !matchesAny(inst.DBInstanceIdentifier, vals) {
			continue
		}
		if vals, ok := filters["engine"]; ok && !matchesAny(inst.Engine, vals) {
			continue
		}
		if vals, ok := filters["dbi-resource-id"]; ok && !matchesAny(inst.DbiResourceId, vals) {
			continue
		}
		if vals, ok := filters["db-cluster-id"]; ok && !matchesAny(inst.DBClusterIdentifier, vals) {
			continue
		}
		if vals, ok := filters["db-parameter-group-name"]; ok && !matchesAny(inst.DBParameterGroupName, vals) {
			continue
		}
		if vals, ok := filters["vpc-security-group-id"]; ok {
			found := false
			for _, id := range inst.VpcSecurityGroupIds {
				if matchesAny(id, vals) {
					found = true
					break
				}
			}
			if !found {
				continue
			}
		}
		all = append(all, inst)
	}

	maxRecords := intParam(nr.Params, "MaxRecords", 100)
	marker := strParam(nr.Params, "Marker")
	page, nextMarker, pgErr := pagination.Paginate(all, maxRecords, marker, "DescribeDBInstances")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: http.StatusBadRequest}
	}

	list := make([]map[string]any, 0, len(page))
	for _, inst := range page {
		wire := p.instanceWire(inst)
		wire["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, inst.DBInstanceArn))
		list = append(list, wire)
	}
	resp := map[string]any{"DBInstances": list}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ModifyDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")

	applyImmediately := true
	if _, ok := nr.Params["ApplyImmediately"]; ok {
		applyImmediately = boolParam(nr.Params, "ApplyImmediately")
	}
	var pendingWire map[string]any
	inst, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		pending := map[string]any{}
		setString := func(key string, dst *string) {
			if v := strParam(nr.Params, key); v != "" {
				pending[key] = v
				if applyImmediately {
					*dst = v
				}
			}
		}
		setInt := func(key string, dst *int) {
			if _, ok := nr.Params[key]; ok {
				if v := intParam(nr.Params, key, -1); v >= 0 {
					pending[key] = v
					if applyImmediately {
						*dst = v
					}
				}
			}
		}
		setBool := func(key string, dst *bool) {
			if _, ok := nr.Params[key]; ok {
				v := boolParam(nr.Params, key)
				pending[key] = v
				if applyImmediately {
					*dst = v
				}
			}
		}
		setStringList := func(key string, prefixes []string, dst *[]string) {
			for _, prefix := range prefixes {
				if _, ok := nr.Params[prefix+".1"]; !ok {
					continue
				}
				v := stringListParam(nr.Params, prefixes...)
				pending[key] = v
				if applyImmediately {
					*dst = v
				}
				return
			}
		}

		setString("DBInstanceClass", &inst.DBInstanceClass)
		setString("EngineVersion", &inst.EngineVersion)
		setInt("AllocatedStorage", &inst.AllocatedStorage)
		setBool("MultiAZ", &inst.MultiAZ)
		setInt("BackupRetentionPeriod", &inst.BackupRetentionPeriod)
		setString("DBParameterGroupName", &inst.DBParameterGroupName)
		setString("MasterUserPassword", &inst.MasterUserPassword)
		setString("StorageType", &inst.StorageType)
		setInt("Iops", &inst.Iops)
		setInt("StorageThroughput", &inst.StorageThroughput)
		setInt("MaxAllocatedStorage", &inst.MaxAllocatedStorage)
		setString("CACertificateIdentifier", &inst.CACertificateIdentifier)
		setInt("MonitoringInterval", &inst.MonitoringInterval)
		setString("MonitoringRoleArn", &inst.MonitoringRoleArn)
		setBool("EnablePerformanceInsights", &inst.PerformanceInsightsEnabled)
		setString("PerformanceInsightsKMSKeyId", &inst.PerformanceInsightsKMSKeyId)
		setInt("PerformanceInsightsRetentionPeriod", &inst.PerformanceInsightsRetentionPeriod)
		setBool("EnableIAMDatabaseAuthentication", &inst.IAMDatabaseAuthenticationEnabled)
		setBool("AutoMinorVersionUpgrade", &inst.AutoMinorVersionUpgrade)
		setStringList("EnableCloudwatchLogsExports", []string{"EnableCloudwatchLogsExports.member", "EnableCloudwatchLogsExports.EnableCloudwatchLogsExport"}, &inst.EnabledCloudwatchLogsExports)
		if enabled := stringListParam(nr.Params, "CloudwatchLogsExportConfiguration.EnableLogTypes.member"); len(enabled) > 0 {
			inst.EnabledCloudwatchLogsExports = enabled
		}
		if disabled := stringListParam(nr.Params, "CloudwatchLogsExportConfiguration.DisableLogTypes.member"); len(disabled) > 0 {
			keep := inst.EnabledCloudwatchLogsExports[:0]
			for _, existing := range inst.EnabledCloudwatchLogsExports {
				remove := false
				for _, d := range disabled {
					if existing == d {
						remove = true
						break
					}
				}
				if !remove {
					keep = append(keep, existing)
				}
			}
			inst.EnabledCloudwatchLogsExports = keep
		}
		setBool("CopyTagsToSnapshot", &inst.CopyTagsToSnapshot)
		setBool("DeletionProtection", &inst.DeletionProtection)
		setString("OptionGroupName", &inst.OptionGroupName)
		setBool("PubliclyAccessible", &inst.PubliclyAccessible)
		setString("PreferredBackupWindow", &inst.PreferredBackupWindow)
		setString("PreferredMaintenanceWindow", &inst.PreferredMaintenanceWindow)
		setString("LicenseModel", &inst.LicenseModel)
		setString("NetworkType", &inst.NetworkType)
		setBool("CustomerOwnedIpEnabled", &inst.CustomerOwnedIpEnabled)
		setBool("DedicatedLogVolume", &inst.DedicatedLogVolume)
		setString("EngineLifecycleSupport", &inst.EngineLifecycleSupport)
		setString("DatabaseInsightsMode", &inst.DatabaseInsightsMode)
		setString("CustomIamInstanceProfile", &inst.CustomIamInstanceProfile)
		setStringList("VpcSecurityGroupIds", []string{"VpcSecurityGroupIds.VpcSecurityGroupId", "VpcSecurityGroupIds.member"}, &inst.VpcSecurityGroupIds)

		pendingWire = nil
		if !applyImmediately {
			pendingWire = make(map[string]any, len(pending))
			for k, v := range pending {
				pendingWire[k] = fmt.Sprintf("%v", v)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	wireInst := p.instanceWire(inst)
	wireInst["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, inst.DBInstanceArn))
	if pendingWire != nil {
		wireInst["PendingModifiedValues"] = pendingWire
	}
	return provider.OK(map[string]any{"DBInstanceModified": wireInst}), nil
}

func (p *RelationalProvider) DeleteDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBInstance, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBInstanceNotFound", Message: "DB instance not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var inst dbInstance
	json.Unmarshal(e.Data, &inst)
	inst.DBInstanceStatus = "deleting"
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBInstance, id)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, inst.DBInstanceArn)
	return provider.OK(map[string]any{"DBInstanceDeleted": p.instanceWire(inst)}), nil
}

func (p *RelationalProvider) RebootDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	inst, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		inst.DBInstanceStatus = "available"
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBInstanceRebooted": p.instanceWire(inst)}), nil
}

func (p *RelationalProvider) StartDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	inst, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		inst.DBInstanceStatus = "available"
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBInstanceStarted": p.instanceWire(inst)}), nil
}

func (p *RelationalProvider) StopDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	inst, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		inst.DBInstanceStatus = "stopped"
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBInstanceStopped": p.instanceWire(inst)}), nil
}

func (p *RelationalProvider) PromoteReadReplica(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	inst, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		inst.ReadReplicaSourceDBInstanceIdentifier = ""
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DBInstancePromoted": p.instanceWire(inst)}), nil
}

func (p *RelationalProvider) CreateDBInstanceReadReplica(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	sourceId := strParam(nr.Params, "SourceDBInstanceIdentifier")
	srcEntry, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBInstance, sourceId)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBInstanceNotFound", Message: "Source DB instance not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var src dbInstance
	json.Unmarshal(srcEntry.Data, &src)
	replica := dbInstance{
		DBInstanceIdentifier:                  id,
		DBInstanceClass:                       firstNonEmpty(strParam(nr.Params, "DBInstanceClass"), src.DBInstanceClass),
		Engine:                                src.Engine,
		DBInstanceStatus:                      "available",
		MasterUsername:                        src.MasterUsername,
		DBName:                                src.DBName,
		AllocatedStorage:                      src.AllocatedStorage,
		EngineVersion:                         src.EngineVersion,
		DBInstanceArn:                         nr.ResourceID("rds-instance", id),
		DbiResourceId:                         newDbiResourceID(),
		AvailabilityZone:                      nr.Region + "a",
		StorageType:                           src.StorageType,
		StorageEncrypted:                      src.StorageEncrypted,
		KmsKeyId:                              src.KmsKeyId,
		CACertificateIdentifier:               src.CACertificateIdentifier,
		AutoMinorVersionUpgrade:               true,
		DBSubnetGroupName:                     src.DBSubnetGroupName,
		DBParameterGroupName:                  src.DBParameterGroupName,
		OptionGroupName:                       src.OptionGroupName,
		VpcSecurityGroupIds:                   src.VpcSecurityGroupIds,
		ReadReplicaSourceDBInstanceIdentifier: sourceId,
	}
	data, _ := json.Marshal(replica)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBInstanceAlreadyExists", Message: "DB instance already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if tags := extractRDSTags(nr.Params); len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, replica.DBInstanceArn, tags)
	}
	return provider.OK(map[string]any{"DBInstanceReadReplica": p.instanceWire(replica)}), nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// ─── IAM role associations ────────────────────────────────────────────────────

func roleKeyMatch(r rdsRole, roleArn, featureName string) bool {
	return r.RoleArn == roleArn && r.FeatureName == featureName
}

func (p *RelationalProvider) AddRoleToDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	roleArn := strParam(nr.Params, "RoleArn")
	featureName := strParam(nr.Params, "FeatureName")
	_, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		for _, r := range inst.AssociatedRoles {
			if roleKeyMatch(r, roleArn, featureName) {
				return &model.ProviderError{Code: "DBInstanceRoleAlreadyExists", Message: "The IAM role is already associated with the DB instance with the same feature name", HTTPStatus: http.StatusBadRequest}
			}
		}
		inst.AssociatedRoles = append(inst.AssociatedRoles, rdsRole{RoleArn: roleArn, FeatureName: featureName, Status: "ACTIVE"})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *RelationalProvider) RemoveRoleFromDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBInstanceIdentifier")
	roleArn := strParam(nr.Params, "RoleArn")
	featureName := strParam(nr.Params, "FeatureName")
	_, err := p.updateDBInstance(ctx, nr.AccountID, nr.Region, id, func(inst *dbInstance) error {
		idx := -1
		for i, r := range inst.AssociatedRoles {
			if roleKeyMatch(r, roleArn, featureName) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return &model.ProviderError{Code: "DBInstanceRoleNotFound", Message: "The IAM role is not associated with the DB instance for the given feature name", HTTPStatus: http.StatusBadRequest}
		}
		inst.AssociatedRoles = append(inst.AssociatedRoles[:idx], inst.AssociatedRoles[idx+1:]...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *RelationalProvider) AddRoleToDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	roleArn := strParam(nr.Params, "RoleArn")
	featureName := strParam(nr.Params, "FeatureName")
	_, err := p.updateDBCluster(ctx, nr.AccountID, nr.Region, id, func(c *dbCluster) error {
		for _, r := range c.AssociatedRoles {
			if roleKeyMatch(r, roleArn, featureName) {
				return &model.ProviderError{Code: "DBClusterRoleAlreadyExists", Message: "The IAM role is already associated with the DB cluster with the same feature name", HTTPStatus: http.StatusBadRequest}
			}
		}
		c.AssociatedRoles = append(c.AssociatedRoles, rdsRole{RoleArn: roleArn, FeatureName: featureName, Status: "ACTIVE"})
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *RelationalProvider) RemoveRoleFromDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	roleArn := strParam(nr.Params, "RoleArn")
	featureName := strParam(nr.Params, "FeatureName")
	_, err := p.updateDBCluster(ctx, nr.AccountID, nr.Region, id, func(c *dbCluster) error {
		idx := -1
		for i, r := range c.AssociatedRoles {
			if roleKeyMatch(r, roleArn, featureName) {
				idx = i
				break
			}
		}
		if idx < 0 {
			return &model.ProviderError{Code: "DBClusterRoleNotFound", Message: "The IAM role is not associated with the DB cluster for the given feature name", HTTPStatus: http.StatusBadRequest}
		}
		c.AssociatedRoles = append(c.AssociatedRoles[:idx], c.AssociatedRoles[idx+1:]...)
		return nil
	})
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

// ─── DB Clusters ──────────────────────────────────────────────────────────────

type dbCluster struct {
	DBClusterIdentifier                string    `json:"DBClusterIdentifier"`
	DBClusterArn                       string    `json:"DBClusterArn"`
	DbClusterResourceId                string    `json:"DbClusterResourceId"`
	Status                             string    `json:"Status"`
	Engine                             string    `json:"Engine"`
	EngineVersion                      string    `json:"EngineVersion"`
	EngineMode                         string    `json:"EngineMode"`
	MasterUsername                     string    `json:"MasterUsername"`
	MasterUserPassword                 string    `json:"MasterUserPassword,omitempty"`
	DatabaseName                       string    `json:"DatabaseName"`
	Port                               int       `json:"Port"`
	DBClusterParameterGroupName        string    `json:"DBClusterParameterGroupName"`
	DBSubnetGroupName                  string    `json:"DBSubnetGroupName"`
	VpcSecurityGroupIds                []string  `json:"VpcSecurityGroupIds,omitempty"`
	AvailabilityZones                  []string  `json:"AvailabilityZones,omitempty"`
	BackupRetentionPeriod              int       `json:"BackupRetentionPeriod"`
	PreferredBackupWindow              string    `json:"PreferredBackupWindow"`
	PreferredMaintenanceWindow         string    `json:"PreferredMaintenanceWindow"`
	StorageEncrypted                   bool      `json:"StorageEncrypted"`
	KmsKeyId                           string    `json:"KmsKeyId"`
	DeletionProtection                 bool      `json:"DeletionProtection"`
	CopyTagsToSnapshot                 bool      `json:"CopyTagsToSnapshot"`
	EnabledCloudwatchLogsExports       []string  `json:"EnabledCloudwatchLogsExports,omitempty"`
	MultiAZ                            bool      `json:"MultiAZ"`
	StorageType                        string    `json:"StorageType"`
	Iops                               int       `json:"Iops"`
	AllocatedStorage                   int       `json:"AllocatedStorage"`
	PerformanceInsightsEnabled         bool      `json:"PerformanceInsightsEnabled"`
	PerformanceInsightsKMSKeyId        string    `json:"PerformanceInsightsKMSKeyId"`
	PerformanceInsightsRetentionPeriod int       `json:"PerformanceInsightsRetentionPeriod"`
	IAMDatabaseAuthenticationEnabled   bool      `json:"IAMDatabaseAuthenticationEnabled"`
	AutoMinorVersionUpgrade            bool      `json:"AutoMinorVersionUpgrade"`
	MonitoringInterval                 int       `json:"MonitoringInterval"`
	MonitoringRoleArn                  string    `json:"MonitoringRoleArn"`
	AssociatedRoles                    []rdsRole `json:"AssociatedRoles,omitempty"`
}

func (c dbCluster) endpointAddress() string {
	region := rdsResourceRegion(c.DBClusterArn, "")
	if region == "" {
		return c.DBClusterIdentifier + ".rds.localhost"
	}
	return c.DBClusterIdentifier + "." + region + ".rds.localhost"
}

func (c dbCluster) readerEndpointAddress() string {
	region := rdsResourceRegion(c.DBClusterArn, "")
	if region == "" {
		return c.DBClusterIdentifier + ".cluster-ro.rds.localhost"
	}
	return c.DBClusterIdentifier + ".cluster-ro." + region + ".rds.localhost"
}

func (p *RelationalProvider) clusterEndpointAddress(c dbCluster) string {
	template := firstNonEmpty(p.endpointHost.cluster, p.endpointHost.general)
	if template == "" {
		return c.endpointAddress()
	}
	region := rdsResourceRegion(c.DBClusterArn, "us-east-1")
	return applyEndpointHostTemplate(template, c.DBClusterIdentifier, region, "writer")
}

func (p *RelationalProvider) clusterReaderEndpointAddress(c dbCluster) string {
	template := firstNonEmpty(p.endpointHost.clusterReader, p.endpointHost.cluster, p.endpointHost.general)
	if template == "" {
		return c.readerEndpointAddress()
	}
	region := rdsResourceRegion(c.DBClusterArn, "us-east-1")
	return applyEndpointHostTemplate(template, c.DBClusterIdentifier, region, "reader")
}

func (p *RelationalProvider) clusterWire(c dbCluster) map[string]any {
	return c.toWireWithEndpoints(p.clusterEndpointAddress(c), p.clusterReaderEndpointAddress(c))
}

func (c dbCluster) toWire() map[string]any {
	return c.toWireWithEndpoints(c.endpointAddress(), c.readerEndpointAddress())
}

func (c dbCluster) toWireWithEndpoints(endpoint, readerEndpoint string) map[string]any {
	vpcGroups := make([]map[string]any, 0, len(c.VpcSecurityGroupIds))
	for _, id := range c.VpcSecurityGroupIds {
		vpcGroups = append(vpcGroups, map[string]any{
			"VpcSecurityGroupId": id,
			"Status":             "active",
		})
	}
	logs := c.EnabledCloudwatchLogsExports
	if logs == nil {
		logs = []string{}
	}
	azs := c.AvailabilityZones
	if azs == nil {
		azs = []string{}
	}
	w := map[string]any{
		"DBClusterIdentifier":                c.DBClusterIdentifier,
		"DBClusterArn":                       c.DBClusterArn,
		"DbClusterResourceId":                c.DbClusterResourceId,
		"Status":                             c.Status,
		"Engine":                             c.Engine,
		"EngineVersion":                      c.EngineVersion,
		"EngineMode":                         c.EngineMode,
		"MasterUsername":                     c.MasterUsername,
		"DatabaseName":                       c.DatabaseName,
		"Port":                               fmt.Sprintf("%d", c.Port),
		"DBClusterParameterGroup":            c.DBClusterParameterGroupName,
		"VpcSecurityGroups":                  vpcGroups,
		"AvailabilityZones":                  azs,
		"BackupRetentionPeriod":              fmt.Sprintf("%d", c.BackupRetentionPeriod),
		"PreferredBackupWindow":              c.PreferredBackupWindow,
		"PreferredMaintenanceWindow":         c.PreferredMaintenanceWindow,
		"StorageEncrypted":                   fmt.Sprintf("%v", c.StorageEncrypted),
		"KmsKeyId":                           c.KmsKeyId,
		"DeletionProtection":                 fmt.Sprintf("%v", c.DeletionProtection),
		"CopyTagsToSnapshot":                 fmt.Sprintf("%v", c.CopyTagsToSnapshot),
		"EnabledCloudwatchLogsExports":       logs,
		"MultiAZ":                            fmt.Sprintf("%v", c.MultiAZ),
		"StorageType":                        c.StorageType,
		"Iops":                               fmt.Sprintf("%d", c.Iops),
		"AllocatedStorage":                   fmt.Sprintf("%d", c.AllocatedStorage),
		"PerformanceInsightsEnabled":         fmt.Sprintf("%v", c.PerformanceInsightsEnabled),
		"PerformanceInsightsKMSKeyId":        c.PerformanceInsightsKMSKeyId,
		"PerformanceInsightsRetentionPeriod": fmt.Sprintf("%d", c.PerformanceInsightsRetentionPeriod),
		"IAMDatabaseAuthenticationEnabled":   fmt.Sprintf("%v", c.IAMDatabaseAuthenticationEnabled),
		"AutoMinorVersionUpgrade":            fmt.Sprintf("%v", c.AutoMinorVersionUpgrade),
		"MonitoringInterval":                 fmt.Sprintf("%d", c.MonitoringInterval),
		"MonitoringRoleArn":                  c.MonitoringRoleArn,
		"Endpoint":                           endpoint,
		"ReaderEndpoint":                     readerEndpoint,
		"DBClusterMembers":                   []map[string]any{},
		"DBClusterOptionGroupMemberships":    []map[string]any{},
		"AssociatedRoles":                    rolesToWire(c.AssociatedRoles),
	}
	if c.DBSubnetGroupName != "" {
		w["DBSubnetGroup"] = c.DBSubnetGroupName
	}
	return w
}

func (p *RelationalProvider) CreateDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	if id == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBClusterIdentifier is required", HTTPStatus: http.StatusBadRequest}
	}
	engine := strParam(nr.Params, "Engine")
	engineVersion := strParam(nr.Params, "EngineVersion")
	if engineVersion == "" {
		engineVersion = defaultEngineVersion(engine)
	}
	port := intParam(nr.Params, "Port", 0)
	if port == 0 {
		port = defaultPort(engine)
	}
	storageType := strParam(nr.Params, "StorageType")
	if storageType == "" {
		storageType = defaultStorageType(engine)
	}
	backupWindow := strParam(nr.Params, "PreferredBackupWindow")
	if backupWindow == "" {
		backupWindow = defaultBackupWindow()
	}
	maintenanceWindow := strParam(nr.Params, "PreferredMaintenanceWindow")
	if maintenanceWindow == "" {
		maintenanceWindow = defaultMaintenanceWindow()
	}
	engineMode := strParam(nr.Params, "EngineMode")
	if engineMode == "" {
		engineMode = "provisioned"
	}
	c := dbCluster{
		DBClusterIdentifier:                id,
		DBClusterArn:                       nr.ResourceID("rds-cluster", id),
		DbClusterResourceId:                "cluster-" + newID(),
		Status:                             "available",
		Engine:                             engine,
		EngineVersion:                      engineVersion,
		EngineMode:                         engineMode,
		MasterUsername:                     strParam(nr.Params, "MasterUsername"),
		MasterUserPassword:                 strParam(nr.Params, "MasterUserPassword"),
		DatabaseName:                       strParam(nr.Params, "DatabaseName"),
		Port:                               port,
		DBClusterParameterGroupName:        strParam(nr.Params, "DBClusterParameterGroupName"),
		DBSubnetGroupName:                  strParam(nr.Params, "DBSubnetGroupName"),
		VpcSecurityGroupIds:                parseVpcSecurityGroupIds(nr.Params),
		AvailabilityZones:                  stringListParam(nr.Params, "AvailabilityZones.AvailabilityZone", "AvailabilityZones.member"),
		BackupRetentionPeriod:              intParam(nr.Params, "BackupRetentionPeriod", 1),
		PreferredBackupWindow:              backupWindow,
		PreferredMaintenanceWindow:         maintenanceWindow,
		StorageEncrypted:                   boolParam(nr.Params, "StorageEncrypted"),
		KmsKeyId:                           strParam(nr.Params, "KmsKeyId"),
		DeletionProtection:                 boolParam(nr.Params, "DeletionProtection"),
		CopyTagsToSnapshot:                 boolParam(nr.Params, "CopyTagsToSnapshot"),
		EnabledCloudwatchLogsExports:       stringListParam(nr.Params, "EnableCloudwatchLogsExports.member", "EnableCloudwatchLogsExports.EnableCloudwatchLogsExport"),
		MultiAZ:                            boolParam(nr.Params, "MultiAZ"),
		StorageType:                        storageType,
		Iops:                               intParam(nr.Params, "Iops", 0),
		AllocatedStorage:                   intParam(nr.Params, "AllocatedStorage", 0),
		PerformanceInsightsEnabled:         boolParam(nr.Params, "EnablePerformanceInsights"),
		PerformanceInsightsKMSKeyId:        strParam(nr.Params, "PerformanceInsightsKMSKeyId"),
		PerformanceInsightsRetentionPeriod: intParam(nr.Params, "PerformanceInsightsRetentionPeriod", 0),
		IAMDatabaseAuthenticationEnabled:   boolParam(nr.Params, "EnableIAMDatabaseAuthentication"),
		AutoMinorVersionUpgrade:            boolParamWithDefault(nr.Params, "AutoMinorVersionUpgrade", true),
		MonitoringInterval:                 intParam(nr.Params, "MonitoringInterval", 0),
		MonitoringRoleArn:                  strParam(nr.Params, "MonitoringRoleArn"),
	}
	if c.PerformanceInsightsEnabled && c.PerformanceInsightsRetentionPeriod == 0 {
		c.PerformanceInsightsRetentionPeriod = 7
	}
	tags := extractRDSTags(nr.Params)
	data, _ := json.Marshal(c)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBCluster, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBClusterAlreadyExistsFault", Message: "DB cluster already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, c.DBClusterArn, tags)
	}
	wire := p.clusterWire(c)
	wire["TagList"] = tagsToList(tags)
	return &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data:       map[string]any{"DBCluster": wire},
	}, nil
}

func (p *RelationalProvider) DescribeDBClusters(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	if id != "" {
		e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBCluster, id)
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBClusterNotFoundFault", Message: "DB cluster not found", HTTPStatus: http.StatusNotFound}
		}
		if err != nil {
			return nil, err
		}
		var c dbCluster
		json.Unmarshal(e.Data, &c)
		wire := p.clusterWire(c)
		wire["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, c.DBClusterArn))
		return provider.OK(map[string]any{"DBClusters": []map[string]any{wire}}), nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBCluster, "")
	if err != nil {
		return nil, err
	}

	filters := parseRDSFilters(nr.Params)
	var all []dbCluster
	for _, e := range entries {
		var c dbCluster
		json.Unmarshal(e.Data, &c)
		if vals, ok := filters["db-cluster-id"]; ok && !matchesAny(c.DBClusterIdentifier, vals) {
			continue
		}
		if vals, ok := filters["engine"]; ok && !matchesAny(c.Engine, vals) {
			continue
		}
		if vals, ok := filters["dbi-resource-id"]; ok && !matchesAny(c.DbClusterResourceId, vals) {
			continue
		}
		all = append(all, c)
	}

	maxRecords := intParam(nr.Params, "MaxRecords", 100)
	marker := strParam(nr.Params, "Marker")
	page, nextMarker, pgErr := pagination.Paginate(all, maxRecords, marker, "DescribeDBClusters")
	if pgErr != nil {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: pgErr.Error(), HTTPStatus: http.StatusBadRequest}
	}

	list := make([]map[string]any, 0, len(page))
	for _, c := range page {
		wire := p.clusterWire(c)
		wire["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, c.DBClusterArn))
		list = append(list, wire)
	}
	resp := map[string]any{"DBClusters": list}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ModifyDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	c, err := p.updateDBCluster(ctx, nr.AccountID, nr.Region, id, func(c *dbCluster) error {
		setString := func(key string, dst *string) {
			if v := strParam(nr.Params, key); v != "" {
				*dst = v
			}
		}
		setInt := func(key string, dst *int) {
			if _, ok := nr.Params[key]; ok {
				*dst = intParam(nr.Params, key, *dst)
			}
		}
		setBool := func(key string, dst *bool) {
			if _, ok := nr.Params[key]; ok {
				*dst = boolParam(nr.Params, key)
			}
		}
		setStringList := func(key string, prefixes []string, dst *[]string) {
			for _, prefix := range prefixes {
				if _, ok := nr.Params[prefix+".1"]; !ok {
					continue
				}
				*dst = stringListParam(nr.Params, prefixes...)
				return
			}
		}

		setString("EngineVersion", &c.EngineVersion)
		setString("EngineMode", &c.EngineMode)
		setInt("Port", &c.Port)
		setString("MasterUserPassword", &c.MasterUserPassword)
		setString("DBClusterParameterGroupName", &c.DBClusterParameterGroupName)
		setString("DBSubnetGroupName", &c.DBSubnetGroupName)
		setStringList("VpcSecurityGroupIds", []string{"VpcSecurityGroupIds.VpcSecurityGroupId", "VpcSecurityGroupIds.member"}, &c.VpcSecurityGroupIds)
		setInt("BackupRetentionPeriod", &c.BackupRetentionPeriod)
		setString("PreferredBackupWindow", &c.PreferredBackupWindow)
		setString("PreferredMaintenanceWindow", &c.PreferredMaintenanceWindow)
		setBool("DeletionProtection", &c.DeletionProtection)
		setBool("CopyTagsToSnapshot", &c.CopyTagsToSnapshot)
		setStringList("EnableCloudwatchLogsExports", []string{"EnableCloudwatchLogsExports.member", "EnableCloudwatchLogsExports.EnableCloudwatchLogsExport"}, &c.EnabledCloudwatchLogsExports)
		if enabled := stringListParam(nr.Params, "CloudwatchLogsExportConfiguration.EnableLogTypes.member"); len(enabled) > 0 {
			c.EnabledCloudwatchLogsExports = enabled
		}
		setBool("MultiAZ", &c.MultiAZ)
		setString("StorageType", &c.StorageType)
		setInt("Iops", &c.Iops)
		setInt("AllocatedStorage", &c.AllocatedStorage)
		setBool("EnablePerformanceInsights", &c.PerformanceInsightsEnabled)
		setString("PerformanceInsightsKMSKeyId", &c.PerformanceInsightsKMSKeyId)
		setInt("PerformanceInsightsRetentionPeriod", &c.PerformanceInsightsRetentionPeriod)
		setBool("EnableIAMDatabaseAuthentication", &c.IAMDatabaseAuthenticationEnabled)
		setBool("AutoMinorVersionUpgrade", &c.AutoMinorVersionUpgrade)
		setInt("MonitoringInterval", &c.MonitoringInterval)
		setString("MonitoringRoleArn", &c.MonitoringRoleArn)
		return nil
	})
	if err != nil {
		return nil, err
	}
	wire := p.clusterWire(c)
	wire["TagList"] = tagsToList(loadRDSTags(ctx, p.resources, nr.AccountID, nr.Region, c.DBClusterArn))
	return provider.OK(map[string]any{"DBClusterModified": wire}), nil
}

func (p *RelationalProvider) DeleteDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBCluster, id)
	if err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBClusterNotFoundFault", Message: "DB cluster not found", HTTPStatus: http.StatusNotFound}
	}
	if err != nil {
		return nil, err
	}
	var c dbCluster
	json.Unmarshal(e.Data, &c)
	c.Status = "deleting"
	p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBCluster, id)
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, c.DBClusterArn)
	return provider.OK(map[string]any{"DBClusterDeleted": p.clusterWire(c)}), nil
}

// ─── DB Subnet Groups ─────────────────────────────────────────────────────────

type dbSubnetGroup struct {
	DBSubnetGroupName        string   `json:"DBSubnetGroupName"`
	DBSubnetGroupDescription string   `json:"DBSubnetGroupDescription"`
	VpcId                    string   `json:"VpcId"`
	SubnetGroupStatus        string   `json:"SubnetGroupStatus"`
	DBSubnetGroupArn         string   `json:"DBSubnetGroupArn,omitempty"`
	SubnetIds                []string `json:"SubnetIds,omitempty"`
}

func (s dbSubnetGroup) toWire() map[string]any {
	subnets := make([]map[string]any, 0, len(s.SubnetIds))
	for _, id := range s.SubnetIds {
		subnets = append(subnets, map[string]any{
			"SubnetIdentifier": id,
			"SubnetStatus":     "Active",
		})
	}
	return map[string]any{
		"DBSubnetGroupName":        s.DBSubnetGroupName,
		"DBSubnetGroupDescription": s.DBSubnetGroupDescription,
		"VpcId":                    s.VpcId,
		"SubnetGroupStatus":        s.SubnetGroupStatus,
		"DBSubnetGroupArn":         s.DBSubnetGroupArn,
		"Subnets":                  subnets,
	}
}

func (p *RelationalProvider) CreateDBSubnetGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBSubnetGroupName")
	if name == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBSubnetGroupName is required", HTTPStatus: http.StatusBadRequest}
	}
	sg := dbSubnetGroup{
		DBSubnetGroupName:        name,
		DBSubnetGroupDescription: strParam(nr.Params, "DBSubnetGroupDescription"),
		VpcId:                    strParam(nr.Params, "VpcId"),
		SubnetGroupStatus:        "Complete",
		DBSubnetGroupArn:         nr.ResourceID("rds-subnetgroup", name),
		SubnetIds:                parseRDSSubnetIDs(nr.Params),
	}
	data, _ := json.Marshal(sg)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBSubnetGroup, ID: name, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBSubnetGroupAlreadyExists", Message: "DB subnet group already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	if tags := extractRDSTags(nr.Params); len(tags) > 0 {
		saveRDSTags(ctx, p.resources, nr.AccountID, nr.Region, sg.DBSubnetGroupArn, tags)
	}
	return &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data:       map[string]any{"DBSubnetGroup": sg.toWire()},
	}, nil
}

func (p *RelationalProvider) DescribeDBSubnetGroups(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBSubnetGroupName")
	if name != "" {
		e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtDBSubnetGroup, name)
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBSubnetGroupNotFoundFault", Message: "DB subnet group not found", HTTPStatus: http.StatusNotFound}
		}
		if err != nil {
			return nil, err
		}
		var sg dbSubnetGroup
		json.Unmarshal(e.Data, &sg)
		return provider.OK(map[string]any{"DBSubnetGroups": []map[string]any{sg.toWire()}}), nil
	}
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtDBSubnetGroup, "")
	if err != nil {
		return nil, err
	}
	list := []map[string]any{}
	for _, e := range entries {
		var sg dbSubnetGroup
		json.Unmarshal(e.Data, &sg)
		list = append(list, sg.toWire())
	}
	return provider.OK(map[string]any{"DBSubnetGroups": list}), nil
}

func (p *RelationalProvider) DeleteDBSubnetGroup(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	name := strParam(nr.Params, "DBSubnetGroupName")
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBSubnetGroup, name); err != nil {
		if err == store.ErrNotFound {
			return nil, &model.ProviderError{Code: "DBSubnetGroupNotFoundFault", Message: "DB subnet group not found", HTTPStatus: http.StatusNotFound}
		}
		return nil, err
	}
	_ = p.resources.Delete(ctx, nr.AccountID, nr.Region, rtRDSTags, nr.ResourceID("rds-subnetgroup", name))
	return provider.OK(nil), nil
}

// ─── Helpers ──────────────────────────────────────────────────────────────────

func strParam(params map[string]any, key string) string {
	if v, ok := params[key]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func intParam(params map[string]any, key string, def int) int {
	if v, ok := params[key]; ok {
		switch n := v.(type) {
		case float64:
			return int(n)
		case string:
			var i int
			fmt.Sscanf(n, "%d", &i)
			return i
		}
	}
	return def
}

func boolParam(params map[string]any, key string) bool {
	if v, ok := params[key]; ok {
		switch b := v.(type) {
		case bool:
			return b
		case string:
			return strings.EqualFold(b, "true")
		}
	}
	return false
}

// parseVpcSecurityGroupIds parses the SDK v2
// VpcSecurityGroupIds.VpcSecurityGroupId.N shape and the legacy
// VpcSecurityGroupIds.member.N shape.
func parseVpcSecurityGroupIds(params map[string]any) []string {
	var ids []string
	for _, prefix := range []string{"VpcSecurityGroupIds.VpcSecurityGroupId", "VpcSecurityGroupIds.member"} {
		for i := 1; ; i++ {
			v := strParam(params, fmt.Sprintf("%s.%d", prefix, i))
			if v == "" {
				break
			}
			ids = append(ids, v)
		}
		if len(ids) > 0 {
			break
		}
	}
	return ids
}

// parseRDSSubnetIDs parses SubnetIds.SubnetIdentifier.N and the legacy
// SubnetIds.member.N shape.
func parseRDSSubnetIDs(params map[string]any) []string {
	var ids []string
	for _, prefix := range []string{"SubnetIds.SubnetIdentifier", "SubnetIds.member"} {
		for i := 1; ; i++ {
			v := strParam(params, fmt.Sprintf("%s.%d", prefix, i))
			if v == "" {
				break
			}
			ids = append(ids, v)
		}
		if len(ids) > 0 {
			break
		}
	}
	return ids
}

var _ = newID // suppress unused warning
