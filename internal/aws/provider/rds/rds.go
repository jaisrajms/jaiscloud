// Package rds implements the RDS provider (RelationalProvider).
package rds

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

// RelationalProvider handles RDS DB instances, clusters, and subnet groups.
type RelationalProvider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *RelationalProvider {
	return &RelationalProvider{resources: resources}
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
		// Snapshots (14.7)
		"RDS.CreateDBSnapshot":    p.CreateDBSnapshot,
		"RDS.DescribeDBSnapshots": p.DescribeDBSnapshots,
		"RDS.DeleteDBSnapshot":    p.DeleteDBSnapshot,
		"RDS.CopyDBSnapshot":      p.CopyDBSnapshot,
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
	}
}

const (
	rtDBInstance              = "rds_db_instance"
	rtDBCluster               = "rds_db_cluster"
	rtDBSubnetGroup           = "rds_db_subnet_group"
	rtDBParameterGroup        = "rds_db_parameter_group"
	rtDBClusterParameterGroup = "rds_db_cluster_parameter_group"
)

func newID() string {
	b := make([]byte, 4)
	rand.Read(b)
	return fmt.Sprintf("%X", b)
}

// ─── DB Instances ─────────────────────────────────────────────────────────────

type dbInstance struct {
	DBInstanceIdentifier                  string   `json:"DBInstanceIdentifier"`
	DBInstanceClass                       string   `json:"DBInstanceClass"`
	Engine                                string   `json:"Engine"`
	DBInstanceStatus                      string   `json:"DBInstanceStatus"`
	MasterUsername                        string   `json:"MasterUsername"`
	MasterUserPassword                    string   `json:"MasterUserPassword,omitempty"`
	DBName                                string   `json:"DBName"`
	AllocatedStorage                      int      `json:"AllocatedStorage"`
	MultiAZ                               bool     `json:"MultiAZ"`
	EngineVersion                         string   `json:"EngineVersion"`
	PubliclyAccessible                    bool     `json:"PubliclyAccessible"`
	Port                                  int      `json:"Port"`
	DBInstanceArn                         string   `json:"DBInstanceArn"`
	BackupRetentionPeriod                 int      `json:"BackupRetentionPeriod"`
	DBSubnetGroupName                     string   `json:"DBSubnetGroupName"`
	DBParameterGroupName                  string   `json:"DBParameterGroupName"`
	VpcSecurityGroupIds                   []string `json:"VpcSecurityGroupIds,omitempty"`
	ReadReplicaSourceDBInstanceIdentifier string   `json:"ReadReplicaSourceDBInstanceIdentifier,omitempty"`
}

func (d dbInstance) toWire() map[string]any {
	port := d.Port
	if port == 0 {
		port = defaultPort(d.Engine)
	}
	w := map[string]any{
		"DBInstanceIdentifier":  d.DBInstanceIdentifier,
		"DBInstanceClass":       d.DBInstanceClass,
		"Engine":                d.Engine,
		"DBInstanceStatus":      d.DBInstanceStatus,
		"MasterUsername":        d.MasterUsername,
		"DBName":                d.DBName,
		"AllocatedStorage":      fmt.Sprintf("%d", d.AllocatedStorage),
		"MultiAZ":               fmt.Sprintf("%v", d.MultiAZ),
		"EngineVersion":         d.EngineVersion,
		"PubliclyAccessible":    fmt.Sprintf("%v", d.PubliclyAccessible),
		"DBInstanceArn":         d.DBInstanceArn,
		"DBSubnetGroupName":     d.DBSubnetGroupName,
		"DBParameterGroupName":  d.DBParameterGroupName,
		"BackupRetentionPeriod": fmt.Sprintf("%d", d.BackupRetentionPeriod),
		"Endpoint": map[string]any{
			"Address": d.endpointAddress(),
			"Port":    fmt.Sprintf("%d", port),
		},
	}
	if d.DBSubnetGroupName != "" {
		w["DBSubnetGroup"] = map[string]any{
			"DBSubnetGroupName":        d.DBSubnetGroupName,
			"DBSubnetGroupDescription": "",
		}
	}
	if d.ReadReplicaSourceDBInstanceIdentifier != "" {
		w["ReadReplicaSourceDBInstanceIdentifier"] = d.ReadReplicaSourceDBInstanceIdentifier
	}
	return w
}

// endpointAddress returns the DNS address for this DB instance.
// Format: <id>.<region>.rds.localhost
// The region is embedded via the dbInstance.DBInstanceArn field; however since
// we don't store region directly we fall back to parsing it, or use a sensible default.
func (d dbInstance) endpointAddress() string {
	// Extract region from ARN: arn:aws:rds:<region>:<acct>:db:<id>
	region := "us-east-1"
	if d.DBInstanceArn != "" {
		parts := strings.Split(d.DBInstanceArn, ":")
		if len(parts) >= 4 {
			region = parts[3]
		}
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
	inst := dbInstance{
		DBInstanceIdentifier:  id,
		DBInstanceClass:       strParam(nr.Params, "DBInstanceClass"),
		Engine:                engine,
		DBInstanceStatus:      "available",
		MasterUsername:        strParam(nr.Params, "MasterUsername"),
		MasterUserPassword:    strParam(nr.Params, "MasterUserPassword"),
		DBName:                strParam(nr.Params, "DBName"),
		AllocatedStorage:      allocStorage,
		EngineVersion:         ev,
		Port:                  port,
		DBInstanceArn:         nr.ResourceID("rds-instance", id),
		DBSubnetGroupName:     strParam(nr.Params, "DBSubnetGroupName"),
		DBParameterGroupName:  strParam(nr.Params, "DBParameterGroupName"),
		BackupRetentionPeriod: intParam(nr.Params, "BackupRetentionPeriod", 1),
		MultiAZ:               boolParam(nr.Params, "MultiAZ"),
		VpcSecurityGroupIds:   parseVpcSecurityGroupIds(nr.Params),
	}
	data, _ := json.Marshal(inst)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBInstanceAlreadyExists", Message: "DB instance already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	return &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data:       map[string]any{"DBInstance": inst.toWire()},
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
		return provider.OK(map[string]any{"DBInstances": []map[string]any{inst.toWire()}}), nil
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
		if vals, ok := filters["db-cluster-id"]; ok && !matchesAny(inst.DBInstanceIdentifier, vals) {
			continue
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
		list = append(list, inst.toWire())
	}
	resp := map[string]any{"DBInstances": list}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ModifyDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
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

	applyImmediately := boolParam(nr.Params, "ApplyImmediately")
	// Default ApplyImmediately to true if not explicitly set to "false"
	if _, ok := nr.Params["ApplyImmediately"]; !ok {
		applyImmediately = true
	}

	// Collect the requested changes
	pending := map[string]any{}
	if cls := strParam(nr.Params, "DBInstanceClass"); cls != "" {
		pending["DBInstanceClass"] = cls
	}
	if ev := strParam(nr.Params, "EngineVersion"); ev != "" {
		pending["EngineVersion"] = ev
	}
	if s := intParam(nr.Params, "AllocatedStorage", 0); s > 0 {
		pending["AllocatedStorage"] = s
	}
	if _, ok := nr.Params["MultiAZ"]; ok {
		pending["MultiAZ"] = boolParam(nr.Params, "MultiAZ")
	}
	if v := intParam(nr.Params, "BackupRetentionPeriod", -1); v >= 0 {
		pending["BackupRetentionPeriod"] = v
	}
	if pg := strParam(nr.Params, "DBParameterGroupName"); pg != "" {
		pending["DBParameterGroupName"] = pg
	}
	if pw := strParam(nr.Params, "MasterUserPassword"); pw != "" {
		pending["MasterUserPassword"] = pw
	}

	var pendingWire map[string]any
	if applyImmediately {
		// Apply all changes immediately
		if v, ok := pending["DBInstanceClass"]; ok {
			inst.DBInstanceClass = v.(string)
		}
		if v, ok := pending["EngineVersion"]; ok {
			inst.EngineVersion = v.(string)
		}
		if v, ok := pending["AllocatedStorage"]; ok {
			inst.AllocatedStorage = v.(int)
		}
		if v, ok := pending["MultiAZ"]; ok {
			inst.MultiAZ = v.(bool)
		}
		if v, ok := pending["BackupRetentionPeriod"]; ok {
			inst.BackupRetentionPeriod = v.(int)
		}
		if v, ok := pending["DBParameterGroupName"]; ok {
			inst.DBParameterGroupName = v.(string)
		}
		if v, ok := pending["MasterUserPassword"]; ok {
			inst.MasterUserPassword = v.(string)
		}
	} else {
		// Defer changes — build PendingModifiedValues wire map
		pendingWire = make(map[string]any, len(pending))
		for k, v := range pending {
			pendingWire[k] = fmt.Sprintf("%v", v)
		}
	}

	data, _ := json.Marshal(inst)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data})

	wireInst := inst.toWire()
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
	return provider.OK(map[string]any{"DBInstanceDeleted": inst.toWire()}), nil
}

func (p *RelationalProvider) RebootDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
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
	inst.DBInstanceStatus = "rebooting"
	data, _ := json.Marshal(inst)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data})
	inst.DBInstanceStatus = "available"
	data, _ = json.Marshal(inst)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data})
	return provider.OK(map[string]any{"DBInstanceRebooted": inst.toWire()}), nil
}

func (p *RelationalProvider) StartDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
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
	inst.DBInstanceStatus = "available"
	data, _ := json.Marshal(inst)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data})
	return provider.OK(map[string]any{"DBInstanceStarted": inst.toWire()}), nil
}

func (p *RelationalProvider) StopDBInstance(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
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
	inst.DBInstanceStatus = "stopped"
	data, _ := json.Marshal(inst)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data})
	return provider.OK(map[string]any{"DBInstanceStopped": inst.toWire()}), nil
}

func (p *RelationalProvider) PromoteReadReplica(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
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
	inst.ReadReplicaSourceDBInstanceIdentifier = ""
	data, _ := json.Marshal(inst)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data})
	return provider.OK(map[string]any{"DBInstancePromoted": inst.toWire()}), nil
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
		ReadReplicaSourceDBInstanceIdentifier: sourceId,
	}
	data, _ := json.Marshal(replica)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBInstance, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBInstanceAlreadyExists", Message: "DB instance already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	return provider.OK(map[string]any{"DBInstanceReadReplica": replica.toWire()}), nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// ─── DB Clusters ──────────────────────────────────────────────────────────────

type dbCluster struct {
	DBClusterIdentifier         string `json:"DBClusterIdentifier"`
	DBClusterArn                string `json:"DBClusterArn"`
	Status                      string `json:"Status"`
	Engine                      string `json:"Engine"`
	EngineVersion               string `json:"EngineVersion"`
	MasterUsername              string `json:"MasterUsername"`
	DatabaseName                string `json:"DatabaseName"`
	Port                        int    `json:"Port"`
	DBClusterParameterGroupName string `json:"DBClusterParameterGroupName"`
}

func (c dbCluster) toWire() map[string]any {
	return map[string]any{
		"DBClusterIdentifier":         c.DBClusterIdentifier,
		"DBClusterArn":                c.DBClusterArn,
		"Status":                      c.Status,
		"Engine":                      c.Engine,
		"EngineVersion":               c.EngineVersion,
		"MasterUsername":              c.MasterUsername,
		"DatabaseName":                c.DatabaseName,
		"Endpoint":                    c.DBClusterIdentifier + ".cluster.jaiscloud.local",
		"ReaderEndpoint":              c.DBClusterIdentifier + ".cluster-ro.jaiscloud.local",
		"Port":                        fmt.Sprintf("%d", c.Port),
		"DBClusterParameterGroupName": c.DBClusterParameterGroupName,
	}
}

func (p *RelationalProvider) CreateDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	id := strParam(nr.Params, "DBClusterIdentifier")
	if id == "" {
		return nil, &model.ProviderError{Code: "InvalidParameterValue", Message: "DBClusterIdentifier is required", HTTPStatus: http.StatusBadRequest}
	}
	engine := strParam(nr.Params, "Engine")
	c := dbCluster{
		DBClusterIdentifier:         id,
		DBClusterArn:                nr.ResourceID("rds-cluster", id),
		Status:                      "available",
		Engine:                      engine,
		EngineVersion:               strParam(nr.Params, "EngineVersion"),
		MasterUsername:              strParam(nr.Params, "MasterUsername"),
		DatabaseName:                strParam(nr.Params, "DatabaseName"),
		Port:                        defaultPort(engine),
		DBClusterParameterGroupName: strParam(nr.Params, "DBClusterParameterGroupName"),
	}
	if c.EngineVersion == "" {
		c.EngineVersion = "8.0"
	}
	data, _ := json.Marshal(c)
	if err := p.resources.Create(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBCluster, ID: id, Data: data}); err != nil {
		if err == store.ErrAlreadyExists {
			return nil, &model.ProviderError{Code: "DBClusterAlreadyExistsFault", Message: "DB cluster already exists", HTTPStatus: http.StatusBadRequest}
		}
		return nil, err
	}
	return &model.ProviderResponse{
		HTTPStatus: http.StatusOK,
		Data:       map[string]any{"DBCluster": c.toWire()},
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
		return provider.OK(map[string]any{"DBClusters": []map[string]any{c.toWire()}}), nil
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
		list = append(list, c.toWire())
	}
	resp := map[string]any{"DBClusters": list}
	if nextMarker != "" {
		resp["Marker"] = nextMarker
	}
	return provider.OK(resp), nil
}

func (p *RelationalProvider) ModifyDBCluster(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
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
	if v := strParam(nr.Params, "MasterUserPassword"); v != "" {
		// accepted but not stored
	}
	data, _ := json.Marshal(c)
	p.resources.Update(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtDBCluster, ID: id, Data: data})
	return provider.OK(map[string]any{"DBClusterModified": c.toWire()}), nil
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
	return provider.OK(map[string]any{"DBClusterDeleted": c.toWire()}), nil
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
	if err := p.resources.Delete(ctx, nr.AccountID, nr.Region, rtDBSubnetGroup, name); err == store.ErrNotFound {
		return nil, &model.ProviderError{Code: "DBSubnetGroupNotFoundFault", Message: "DB subnet group not found", HTTPStatus: http.StatusNotFound}
	}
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
