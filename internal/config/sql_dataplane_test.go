package config_test

import (
	"strings"
	"testing"

	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
)

func clearSQLDataPlaneEnv(t *testing.T) {
	t.Helper()
	for _, k := range []string{
		"JAISCLOUD_EPHEMERAL", "JAISCLOUD_DSN", "JAISCLOUD_EXECUTOR_MODE", "JAISCLOUD_ALLOYDB_EXECUTOR_MODE",
		"JAISCLOUD_SQL_DATA_PLANE", "JAISCLOUD_SQL_POSTGRES_VERSION",
		"JAISCLOUD_ALLOYDB_IMAGE", "JAISCLOUD_ALLOYDB_HOST", "JAISCLOUD_ALLOYDB_PORT",
		"JAISCLOUD_ALLOYDB_READY_TIMEOUT", "JAISCLOUD_ALLOYDB_PGDATA",
	} {
		t.Setenv(k, "")
	}
}

func TestSQLDataPlaneDefaults(t *testing.T) {
	clearSQLDataPlaneEnv(t)
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SQLDataPlane != "off" || cfg.SQLPostgresVersion != 18 {
		t.Fatalf("defaults = mode=%q version=%d, want off/18", cfg.SQLDataPlane, cfg.SQLPostgresVersion)
	}
	if cfg.AlloyDBHost != "127.0.0.1" || cfg.AlloyDBPort != 5432 || cfg.AlloyDBPgdata != "/var/lib/postgresql/data" || cfg.AlloyDBReadyTimeout <= 0 {
		t.Fatalf("unexpected data-plane defaults: %+v", cfg)
	}
}

func TestSQLDataPlaneValidSharedDocker(t *testing.T) {
	clearSQLDataPlaneEnv(t)
	t.Setenv("JAISCLOUD_EXECUTOR_MODE", "docker")
	t.Setenv("JAISCLOUD_SQL_DATA_PLANE", "shared")
	t.Setenv("JAISCLOUD_SQL_POSTGRES_VERSION", "16")
	t.Setenv("JAISCLOUD_ALLOYDB_READY_TIMEOUT", "45s")
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.SQLDataPlane != "shared" || cfg.SQLPostgresVersion != 16 || cfg.ExecutorMode != "docker" || cfg.AlloyDBReadyTimeout.Seconds() != 45 {
		t.Fatalf("unexpected cfg: %+v", cfg)
	}
}

func TestSQLDataPlaneErrorConditions(t *testing.T) {
	cases := []struct {
		name string
		env  map[string]string
		want string
	}{
		{"invalid mode", map[string]string{"JAISCLOUD_SQL_DATA_PLANE": "bogus"}, "invalid sql_data_plane"},
		{"invalid version low", map[string]string{"JAISCLOUD_SQL_POSTGRES_VERSION": "12"}, "invalid sql_postgres_version"},
		{"invalid version high", map[string]string{"JAISCLOUD_SQL_POSTGRES_VERSION": "19"}, "invalid sql_postgres_version"},
		{"invalid port", map[string]string{"JAISCLOUD_ALLOYDB_PORT": "70000"}, "invalid alloydb_port"},
		{"invalid timeout", map[string]string{"JAISCLOUD_ALLOYDB_READY_TIMEOUT": "nope"}, "invalid alloydb_ready_timeout"},
		{"ephemeral rejected", map[string]string{"JAISCLOUD_SQL_DATA_PLANE": "shared", "JAISCLOUD_EXECUTOR_MODE": "docker", "JAISCLOUD_EPHEMERAL": "true"}, "requires persistent mode"},
		{"missing executor mode", map[string]string{"JAISCLOUD_SQL_DATA_PLANE": "shared"}, "requires executor mode docker or k8s"},
		{"mock executor rejected", map[string]string{"JAISCLOUD_SQL_DATA_PLANE": "shared", "JAISCLOUD_EXECUTOR_MODE": "mock"}, "requires executor mode docker or k8s"},
		{"isolated not implemented", map[string]string{"JAISCLOUD_SQL_DATA_PLANE": "isolated", "JAISCLOUD_EXECUTOR_MODE": "docker"}, "not implemented"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			clearSQLDataPlaneEnv(t)
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			_, err := config.Load(model.CloudGCP)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("Load error = %v, want substring %q", err, tc.want)
			}
		})
	}
}

func TestSQLDataPlanePerServiceExecutorOverride(t *testing.T) {
	clearSQLDataPlaneEnv(t)
	t.Setenv("JAISCLOUD_EXECUTOR_MODE", "mock")
	t.Setenv("JAISCLOUD_ALLOYDB_EXECUTOR_MODE", "k8s")
	t.Setenv("JAISCLOUD_SQL_DATA_PLANE", "shared")
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ExecutorMode != "mock" || cfg.AlloyDBExecutorMode != "k8s" {
		t.Fatalf("modes global=%q alloydb=%q", cfg.ExecutorMode, cfg.AlloyDBExecutorMode)
	}
}
