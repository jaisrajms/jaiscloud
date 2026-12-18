package main

import (
	"testing"

	"github.com/spf13/viper"

	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
)

func TestRDSHostTemplateFlagsRegisteredAndApplied(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)

	cmd := startCmd()
	for _, name := range []string{
		"rds-endpoint-host-template",
		"rds-instance-endpoint-host-template",
		"rds-cluster-endpoint-host-template",
		"rds-cluster-reader-endpoint-host-template",
	} {
		f := cmd.Flags().Lookup(name)
		if f == nil {
			t.Errorf("flag --%s not registered", name)
			continue
		}
		if f.DefValue != "" {
			t.Errorf("flag --%s default = %q, want empty", name, f.DefValue)
		}
	}

	if err := cmd.Flags().Parse([]string{
		"--rds-endpoint-host-template={id}.{role}.{region}.postgres.svc.cluster.local",
		"--rds-instance-endpoint-host-template={id}.db.svc.cluster.local",
	}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	bindFlags(cmd)
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if cfg.RDSEndpointHostTemplate != "{id}.{role}.{region}.postgres.svc.cluster.local" {
		t.Errorf("RDSEndpointHostTemplate = %q", cfg.RDSEndpointHostTemplate)
	}
	if cfg.RDSInstanceEndpointHostTemplate != "{id}.db.svc.cluster.local" {
		t.Errorf("RDSInstanceEndpointHostTemplate = %q", cfg.RDSInstanceEndpointHostTemplate)
	}
}
