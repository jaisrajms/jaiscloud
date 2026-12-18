package config_test

import (
	"testing"

	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
)

func TestConfig_RDSEndpointHostTemplates(t *testing.T) {
	for _, k := range []string{
		"JAISCLOUD_RDS_ENDPOINT_HOST_TEMPLATE",
		"JAISCLOUD_RDS_HOST_TEMPLATE",
		"JAISCLOUD_RDS_ENDPOINT_HOST",
		"JAISCLOUD_RDS_INSTANCE_ENDPOINT_HOST_TEMPLATE",
		"JAISCLOUD_RDS_INSTANCE_HOST_TEMPLATE",
		"JAISCLOUD_RDS_CLUSTER_ENDPOINT_HOST_TEMPLATE",
		"JAISCLOUD_RDS_CLUSTER_HOST_TEMPLATE",
		"JAISCLOUD_RDS_CLUSTER_READER_ENDPOINT_HOST_TEMPLATE",
		"JAISCLOUD_RDS_CLUSTER_READER_HOST_TEMPLATE",
		"JAISCLOUD_RDS_READER_ENDPOINT_HOST_TEMPLATE",
	} {
		t.Setenv(k, "")
	}
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.RDSEndpointHostTemplate != "" ||
		cfg.RDSInstanceEndpointHostTemplate != "" ||
		cfg.RDSClusterEndpointHostTemplate != "" ||
		cfg.RDSClusterReaderEndpointHostTemplate != "" {
		t.Fatalf("RDS host templates must default empty: %+v", cfg)
	}

	t.Setenv("JAISCLOUD_RDS_ENDPOINT_HOST_TEMPLATE", "{id}.{region}.svc.cluster.local")
	t.Setenv("JAISCLOUD_RDS_INSTANCE_ENDPOINT_HOST_TEMPLATE", "{id}.db.svc.cluster.local")
	t.Setenv("JAISCLOUD_RDS_CLUSTER_ENDPOINT_HOST_TEMPLATE", "{id}.rw.svc.cluster.local")
	t.Setenv("JAISCLOUD_RDS_CLUSTER_READER_ENDPOINT_HOST_TEMPLATE", "{id}.ro.svc.cluster.local")
	cfg, err = config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.RDSEndpointHostTemplate != "{id}.{region}.svc.cluster.local" ||
		cfg.RDSInstanceEndpointHostTemplate != "{id}.db.svc.cluster.local" ||
		cfg.RDSClusterEndpointHostTemplate != "{id}.rw.svc.cluster.local" ||
		cfg.RDSClusterReaderEndpointHostTemplate != "{id}.ro.svc.cluster.local" {
		t.Fatalf("RDS host templates not read from env: %+v", cfg)
	}

	// Cloud isolation: GCP load must not carry AWS RDS config.
	gcp, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load(gcp): %v", err)
	}
	if gcp.RDSEndpointHostTemplate != "" ||
		gcp.RDSInstanceEndpointHostTemplate != "" ||
		gcp.RDSClusterEndpointHostTemplate != "" ||
		gcp.RDSClusterReaderEndpointHostTemplate != "" {
		t.Fatalf("GCP load must not set AWS RDS config: %+v", gcp)
	}
}
