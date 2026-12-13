// Package catalogstore holds the Glue/Athena catalog records and the storage
// helpers both services use. It is a library, not a provider: Glue and Athena
// expose the same databases and tables under the same resource-store keys.
package catalogstore

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"jaiscloud/internal/store"
)

const (
	rtDatabase  = "glue_database"
	rtTable     = "glue_table"
	rtPartition = "glue_partition"
)

// Database is a Glue/Athena catalog database record.
type Database struct {
	Name         string            `json:"Name"`
	OriginalName string            `json:"OriginalName,omitempty"` // preserves caller's casing
	Description  string            `json:"Description,omitempty"`
	LocationUri  string            `json:"LocationUri,omitempty"`
	Parameters   map[string]string `json:"Parameters,omitempty"`
	CreateTime   time.Time         `json:"CreateTime"`
}

// Table is a Glue/Athena catalog table record.
type Table struct {
	DatabaseName                  string            `json:"DatabaseName"`
	OriginalDatabaseName          string            `json:"OriginalDatabaseName,omitempty"` // preserves caller's casing
	Name                          string            `json:"Name"`
	OriginalName                  string            `json:"OriginalName,omitempty"` // preserves caller's casing
	Description                   string            `json:"Description,omitempty"`
	Owner                         string            `json:"Owner,omitempty"`
	TableType                     string            `json:"TableType,omitempty"`
	Parameters                    map[string]string `json:"Parameters,omitempty"`
	StorageDescriptor             map[string]any    `json:"StorageDescriptor,omitempty"`
	PartitionKeys                 []map[string]any  `json:"PartitionKeys,omitempty"`
	CreateTime                    time.Time         `json:"CreateTime"`
	UpdateTime                    time.Time         `json:"UpdateTime"`
	IsRegisteredWithLakeFormation bool              `json:"IsRegisteredWithLakeFormation,omitempty"`
}

func DBID(name string) string         { return strings.ToLower(name) }
func TableID(db, table string) string { return strings.ToLower(db) + "/" + strings.ToLower(table) }

// LoadDatabase returns the catalog database and whether it exists.
func LoadDatabase(ctx context.Context, rs store.ResourceStore, account, region, name string) (Database, bool) {
	e, err := rs.Get(ctx, account, region, rtDatabase, DBID(name))
	if err != nil {
		return Database{}, false
	}
	var db Database
	if json.Unmarshal(e.Data, &db) != nil {
		return Database{}, false
	}
	return db, true
}

// SaveDatabase upserts a catalog database.
func SaveDatabase(ctx context.Context, rs store.ResourceStore, account, region string, db Database) error {
	data, _ := json.Marshal(db)
	return rs.Upsert(ctx, account, region, store.ResourceEntry{Type: rtDatabase, ID: DBID(db.Name), Data: data})
}

// ListDatabases returns every catalog database in the account/region.
func ListDatabases(ctx context.Context, rs store.ResourceStore, account, region string) ([]Database, error) {
	entries, err := rs.List(ctx, account, region, rtDatabase, "")
	if err != nil {
		return nil, err
	}
	out := make([]Database, 0, len(entries))
	for _, e := range entries {
		var db Database
		if json.Unmarshal(e.Data, &db) == nil {
			out = append(out, db)
		}
	}
	return out, nil
}

// DeleteDatabase removes a database and, like Glue's cascade, all of its tables
// and partitions.
func DeleteDatabase(ctx context.Context, rs store.ResourceStore, account, region, name string) error {
	partEntries, _ := rs.List(ctx, account, region, rtPartition, "")
	for _, pe := range partEntries {
		var part struct {
			DatabaseName string `json:"DatabaseName"`
		}
		if json.Unmarshal(pe.Data, &part) == nil && strings.EqualFold(part.DatabaseName, name) {
			_ = rs.Delete(ctx, account, region, rtPartition, pe.ID)
		}
	}
	tableEntries, _ := rs.List(ctx, account, region, rtTable, TableID(name, ""))
	for _, te := range tableEntries {
		var t Table
		if json.Unmarshal(te.Data, &t) == nil && strings.EqualFold(t.DatabaseName, name) {
			_ = rs.Delete(ctx, account, region, rtTable, te.ID)
		}
	}
	return rs.Delete(ctx, account, region, rtDatabase, DBID(name))
}

// TableCount returns how many tables belong to a database.
func TableCount(ctx context.Context, rs store.ResourceStore, account, region, name string) (int, error) {
	entries, err := rs.List(ctx, account, region, rtTable, TableID(name, ""))
	if err != nil {
		return 0, err
	}
	count := 0
	for _, e := range entries {
		var t Table
		if json.Unmarshal(e.Data, &t) == nil && strings.EqualFold(t.DatabaseName, name) {
			count++
		}
	}
	return count, nil
}

// LoadTable returns the catalog table and whether it exists.
func LoadTable(ctx context.Context, rs store.ResourceStore, account, region, db, name string) (Table, bool) {
	e, err := rs.Get(ctx, account, region, rtTable, TableID(db, name))
	if err != nil {
		return Table{}, false
	}
	var t Table
	if json.Unmarshal(e.Data, &t) != nil {
		return Table{}, false
	}
	return t, true
}

// ListTables returns every table in a database.
func ListTables(ctx context.Context, rs store.ResourceStore, account, region, db string) ([]Table, error) {
	entries, err := rs.List(ctx, account, region, rtTable, TableID(db, ""))
	if err != nil {
		return nil, err
	}
	out := make([]Table, 0, len(entries))
	for _, e := range entries {
		var t Table
		if json.Unmarshal(e.Data, &t) == nil && strings.EqualFold(t.DatabaseName, db) {
			out = append(out, t)
		}
	}
	return out, nil
}
