package athena

import (
	"context"
	"fmt"
	"net/http"
	"sort"
	"strings"

	"jaiscloud/internal/aws/catalogstore"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/pagination"
	"jaiscloud/internal/provider"
)

// ddlError is a failed DDL statement. Athena reports these asynchronously on
// the query execution, not from StartQueryExecution itself.
type ddlError struct{ msg string }

func (e ddlError) Error() string { return e.msg }

func athMetadataErr(format string, args ...any) error {
	return model.NewProviderError("MetadataException", fmt.Sprintf(format, args...), http.StatusBadRequest)
}

func validateCatalog(nr *model.NormalizedRequest) error {
	if name := str(nr.Params, "CatalogName"); name != "" && name != "AwsDataCatalog" {
		return athMetadataErr("Catalog %s not found", name)
	}
	return nil
}

func displayDatabaseName(db catalogstore.Database) string {
	if db.OriginalName != "" {
		return db.OriginalName
	}
	return db.Name
}

func athenaDatabaseWire(db catalogstore.Database) map[string]any {
	out := map[string]any{
		"Name":       displayDatabaseName(db),
		"CreateTime": db.CreateTime.Unix(),
	}
	if db.Description != "" {
		out["Description"] = db.Description
	}
	if len(db.Parameters) > 0 {
		out["Parameters"] = db.Parameters
	}
	return out
}

func athenaTableWire(t catalogstore.Table) map[string]any {
	name := t.OriginalName
	if name == "" {
		name = t.Name
	}
	out := map[string]any{
		"Name":       name,
		"CreateTime": float64(t.CreateTime.UnixNano()) / 1e9,
	}
	if t.TableType != "" {
		out["TableType"] = t.TableType
	}
	if len(t.Parameters) > 0 {
		out["Parameters"] = t.Parameters
	}
	if len(t.PartitionKeys) > 0 {
		out["PartitionKeys"] = t.PartitionKeys
	}
	if t.StorageDescriptor != nil {
		if cols, ok := t.StorageDescriptor["Columns"]; ok {
			out["Columns"] = cols
		}
	}
	return out
}

// applyDDL translates a parsed statement onto the shared Glue catalog. A nil
// return means the statement succeeded (CREATE TABLE is an accepted no-op).
func (p *Provider) applyDDL(ctx context.Context, nr *model.NormalizedRequest, ddl ddlStatement) error {
	switch ddl.Kind {
	case ddlCreateDatabase:
		if _, exists := catalogstore.LoadDatabase(ctx, p.resources, nr.AccountID, nr.Region, ddl.Name); exists {
			if ddl.IfNotExists {
				return nil
			}
			return ddlError{msg: fmt.Sprintf("Database %s already exists.", ddl.Name)}
		}
		db := catalogstore.Database{
			Name:         strings.ToLower(ddl.Name),
			OriginalName: ddl.Name,
			Description:  ddl.Comment,
			LocationUri:  ddl.Location,
			Parameters:   ddl.Properties,
			CreateTime:   clock.Now(),
		}
		return catalogstore.SaveDatabase(ctx, p.resources, nr.AccountID, nr.Region, db)
	case ddlDropDatabase:
		db, exists := catalogstore.LoadDatabase(ctx, p.resources, nr.AccountID, nr.Region, ddl.Name)
		if !exists {
			if ddl.IfExists {
				return nil
			}
			return ddlError{msg: fmt.Sprintf("Database %s does not exist.", ddl.Name)}
		}
		count, err := catalogstore.TableCount(ctx, p.resources, nr.AccountID, nr.Region, ddl.Name)
		if err != nil {
			return err
		}
		if count > 0 && !ddl.Cascade {
			return ddlError{msg: fmt.Sprintf("Database %s is not empty. Either delete the tables and then delete the database, or use CASCADE.", displayDatabaseName(db))}
		}
		return catalogstore.DeleteDatabase(ctx, p.resources, nr.AccountID, nr.Region, ddl.Name)
	case ddlCreateTable:
		return nil
	default:
		return nil
	}
}

// ─── Catalog API ─────────────────────────────────────────────────────────────

func (p *Provider) GetDatabase(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := validateCatalog(nr); err != nil {
		return nil, err
	}
	name := str(nr.Params, "DatabaseName")
	if name == "" {
		return nil, athErr("InvalidRequestException", "DatabaseName is required")
	}
	db, ok := catalogstore.LoadDatabase(ctx, p.resources, nr.AccountID, nr.Region, name)
	if !ok {
		return nil, athMetadataErr("Database %s not found", name)
	}
	return provider.OK(map[string]any{"Database": athenaDatabaseWire(db)}), nil
}

func (p *Provider) ListDatabases(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := validateCatalog(nr); err != nil {
		return nil, err
	}
	dbs, err := catalogstore.ListDatabases(ctx, p.resources, nr.AccountID, nr.Region)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(dbs))
	for _, db := range dbs {
		list = append(list, athenaDatabaseWire(db))
	}
	sort.Slice(list, func(i, j int) bool {
		return fmt.Sprint(list[i]["Name"]) < fmt.Sprint(list[j]["Name"])
	})
	maxResults := 50
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(list, maxResults, token, "ListDatabases")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidRequestException", pgErr.Error(), http.StatusBadRequest)
	}
	data := map[string]any{"DatabaseList": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func (p *Provider) GetTableMetadata(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := validateCatalog(nr); err != nil {
		return nil, err
	}
	dbName := str(nr.Params, "DatabaseName")
	tableName := str(nr.Params, "TableName")
	if dbName == "" || tableName == "" {
		return nil, athErr("InvalidRequestException", "DatabaseName and TableName are required")
	}
	if _, ok := catalogstore.LoadDatabase(ctx, p.resources, nr.AccountID, nr.Region, dbName); !ok {
		return nil, athMetadataErr("Database %s not found", dbName)
	}
	table, ok := catalogstore.LoadTable(ctx, p.resources, nr.AccountID, nr.Region, dbName, tableName)
	if !ok {
		return nil, athMetadataErr("Table %s not found in database %s", tableName, dbName)
	}
	return provider.OK(map[string]any{"TableMetadata": athenaTableWire(table)}), nil
}

func (p *Provider) ListTableMetadata(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := validateCatalog(nr); err != nil {
		return nil, err
	}
	dbName := str(nr.Params, "DatabaseName")
	if dbName == "" {
		return nil, athErr("InvalidRequestException", "DatabaseName is required")
	}
	if _, ok := catalogstore.LoadDatabase(ctx, p.resources, nr.AccountID, nr.Region, dbName); !ok {
		return nil, athMetadataErr("Database %s not found", dbName)
	}
	tables, err := catalogstore.ListTables(ctx, p.resources, nr.AccountID, nr.Region, dbName)
	if err != nil {
		return nil, err
	}
	list := make([]map[string]any, 0, len(tables))
	for _, table := range tables {
		list = append(list, athenaTableWire(table))
	}
	sort.Slice(list, func(i, j int) bool {
		return fmt.Sprint(list[i]["Name"]) < fmt.Sprint(list[j]["Name"])
	})
	maxResults := 50
	if v, ok := nr.Params["MaxResults"].(float64); ok && v > 0 {
		maxResults = int(v)
	}
	token, _ := nr.Params["NextToken"].(string)
	page, next, pgErr := pagination.Paginate(list, maxResults, token, "ListTableMetadata")
	if pgErr != nil {
		return nil, model.NewProviderError("InvalidRequestException", pgErr.Error(), http.StatusBadRequest)
	}
	data := map[string]any{"TableMetadataList": page}
	if next != "" {
		data["NextToken"] = next
	}
	return provider.OK(data), nil
}

func dataCatalogWire() map[string]any {
	return map[string]any{
		"Name":       "AwsDataCatalog",
		"Type":       "GLUE",
		"Parameters": map[string]string{},
	}
}

func (p *Provider) GetDataCatalog(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	if err := validateCatalog(nr); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"DataCatalog": dataCatalogWire()}), nil
}

func (p *Provider) ListDataCatalogs(_ context.Context, _ *model.NormalizedRequest) (*model.ProviderResponse, error) {
	return provider.OK(map[string]any{
		"DataCatalogsSummary": []map[string]any{
			{"CatalogName": "AwsDataCatalog", "Type": "GLUE"},
		},
	}), nil
}
