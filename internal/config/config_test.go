package config_test

import (
	"os"
	"testing"
	"time"

	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
)

func TestConfig_DefaultIsNotEphemeral(t *testing.T) {
	t.Setenv("JAISCLOUD_EPHEMERAL", "")
	t.Setenv("JAISCLOUD_DSN", "")

	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if cfg.Ephemeral {
		t.Error("expected Ephemeral=false by default")
	}
}

func TestConfig_EphemeralFromEnv(t *testing.T) {
	t.Setenv("JAISCLOUD_EPHEMERAL", "true")
	t.Setenv("JAISCLOUD_DSN", "")

	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load() error: %v", err)
	}
	if !cfg.Ephemeral {
		t.Error("expected Ephemeral=true when JAISCLOUD_EPHEMERAL=true")
	}
}

func TestConfig_EphemeralAndDSNRejected(t *testing.T) {
	t.Setenv("JAISCLOUD_EPHEMERAL", "true")
	t.Setenv("JAISCLOUD_DSN", "postgres://localhost/test")

	_, err := config.Load(model.CloudAWS)
	if err == nil {
		t.Error("expected error when both JAISCLOUD_EPHEMERAL and JAISCLOUD_DSN are set")
	}
}

func TestConfig_CloudSpecificIsolation(t *testing.T) {
	// GCP load must not populate AWS-specific fields.
	gcp, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load(gcp): %v", err)
	}
	if gcp.ProjectID == "" {
		t.Error("expected GCP ProjectID to be set")
	}
	if gcp.IMDSEnabled || gcp.S3VirtualHostBases != nil || gcp.AWSEmulatorEndpoint != "" {
		t.Errorf("GCP load must not set AWS-specific config: imds=%v s3vhb=%v aws_ep=%q",
			gcp.IMDSEnabled, gcp.S3VirtualHostBases, gcp.AWSEmulatorEndpoint)
	}

	// AWS load must not populate GCP-specific fields.
	aws, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(aws): %v", err)
	}
	if aws.GCPServiceAccount != "" || aws.GCPMetadataEnabled || aws.ProjectID != "" {
		t.Errorf("AWS load must not set GCP-specific config: sa=%q metadata=%v project=%q",
			aws.GCPServiceAccount, aws.GCPMetadataEnabled, aws.ProjectID)
	}
}

func TestConfig_KMSMasterKeyBothClouds(t *testing.T) {
	const key = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff"
	t.Setenv("JAISCLOUD_KMS_MASTER_KEY", key)
	for _, cloud := range []model.Cloud{model.CloudAWS, model.CloudGCP} {
		cfg, err := config.Load(cloud)
		if err != nil {
			t.Fatalf("Load(%s): %v", cloud, err)
		}
		if cfg.KMSMasterKey != key {
			t.Errorf("Load(%s).KMSMasterKey = %q, want %q", cloud, cfg.KMSMasterKey, key)
		}
	}
}

func unsetEnv(t *testing.T, key string) {
	t.Helper()
	old, ok := os.LookupEnv(key)
	if err := os.Unsetenv(key); err != nil {
		t.Fatalf("unset %s: %v", key, err)
	}
	t.Cleanup(func() {
		if ok {
			_ = os.Setenv(key, old)
		} else {
			_ = os.Unsetenv(key)
		}
	})
}

func TestConfig_HTTPSPortDefault(t *testing.T) {
	unsetEnv(t, "JAISCLOUD_HTTPS_PORT")

	for _, cloud := range []model.Cloud{model.CloudAWS, model.CloudGCP} {
		cfg, err := config.Load(cloud)
		if err != nil {
			t.Fatalf("Load(%s): %v", cloud, err)
		}
		if cfg.HTTPSPort != 443 {
			t.Errorf("Load(%s): HTTPSPort = %d, want 443", cloud, cfg.HTTPSPort)
		}
		if cfg.HTTPSPortConfigured {
			t.Errorf("Load(%s): HTTPSPortConfigured = true, want false", cloud)
		}
	}
}

func TestConfig_HTTPSPortExplicit(t *testing.T) {
	tests := []struct {
		name      string
		value     string
		wantPort  int
		wantError bool
	}{
		{name: "custom port", value: "8443", wantPort: 8443},
		{name: "disabled with zero", value: "0", wantPort: 0},
		{name: "disabled with empty", value: "", wantPort: 0},
		{name: "negative rejected", value: "-1", wantError: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("JAISCLOUD_HTTPS_PORT", tt.value)
			cfg, err := config.Load(model.CloudAWS)
			if tt.wantError {
				if err == nil {
					t.Fatal("expected an error")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load(): %v", err)
			}
			if cfg.HTTPSPort != tt.wantPort {
				t.Errorf("HTTPSPort = %d, want %d", cfg.HTTPSPort, tt.wantPort)
			}
			if !cfg.HTTPSPortConfigured {
				t.Error("HTTPSPortConfigured = false, want true")
			}
		})
	}
}

func TestConfig_AWSAuthFlagsDefaultFalse(t *testing.T) {
	for _, k := range []string{
		"JAISCLOUD_AWS_VALIDATE_SIGNATURES",
		"JAISCLOUD_AWS_IAM_ENFORCEMENT",
		"JAISCLOUD_AWS_IAM_SOFT_MODE",
	} {
		t.Setenv(k, "")
	}
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.AWSValidateSignatures || cfg.AWSIAMEnforcement || cfg.AWSIAMSoftMode {
		t.Errorf("AWS auth flags must default false: validate=%v enforcement=%v soft=%v",
			cfg.AWSValidateSignatures, cfg.AWSIAMEnforcement, cfg.AWSIAMSoftMode)
	}
}

func TestConfig_AWSAuthFlagsFromEnv(t *testing.T) {
	t.Setenv("JAISCLOUD_AWS_VALIDATE_SIGNATURES", "true")
	t.Setenv("JAISCLOUD_AWS_IAM_ENFORCEMENT", "true")
	t.Setenv("JAISCLOUD_AWS_IAM_SOFT_MODE", "true")
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if !cfg.AWSValidateSignatures || !cfg.AWSIAMEnforcement || !cfg.AWSIAMSoftMode {
		t.Errorf("AWS auth flags not read from env: validate=%v enforcement=%v soft=%v",
			cfg.AWSValidateSignatures, cfg.AWSIAMEnforcement, cfg.AWSIAMSoftMode)
	}
	if gcp, err := config.Load(model.CloudGCP); err != nil {
		t.Fatalf("Load(gcp): %v", err)
	} else if gcp.AWSValidateSignatures || gcp.AWSIAMEnforcement || gcp.AWSIAMSoftMode {
		t.Errorf("GCP load must not set AWS auth flags: %+v", gcp)
	}
}

func TestConfig_AWSAuthSoftModeRequiresEnforcement(t *testing.T) {
	for _, k := range []string{
		"JAISCLOUD_AWS_VALIDATE_SIGNATURES",
		"JAISCLOUD_AWS_IAM_ENFORCEMENT",
		"JAISCLOUD_AWS_IAM_SOFT_MODE",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("JAISCLOUD_AWS_IAM_SOFT_MODE", "true")
	if _, err := config.Load(model.CloudAWS); err == nil {
		t.Fatal("expected error when aws_iam_soft_mode is set without aws_iam_enforcement")
	}

	t.Setenv("JAISCLOUD_AWS_IAM_ENFORCEMENT", "true")
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load() with enforcement+soft mode: %v", err)
	}
	if !cfg.AWSIAMEnforcement || !cfg.AWSIAMSoftMode {
		t.Errorf("flags not set: enforcement=%v soft=%v", cfg.AWSIAMEnforcement, cfg.AWSIAMSoftMode)
	}
}

func TestConfig_AWSIAMSeedDeployerFlag(t *testing.T) {
	t.Setenv("JAISCLOUD_AWS_IAM_SEED_DEPLOYER", "")
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.AWSIAMSeedDeployer {
		t.Error("aws_iam_seed_deployer must default false")
	}
	t.Setenv("JAISCLOUD_AWS_IAM_SEED_DEPLOYER", "true")
	cfg, err = config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if !cfg.AWSIAMSeedDeployer {
		t.Error("aws_iam_seed_deployer must be read from env")
	}
	if gcp, err := config.Load(model.CloudGCP); err != nil {
		t.Fatalf("Load(gcp): %v", err)
	} else if gcp.AWSIAMSeedDeployer {
		t.Error("GCP load must not set AWS deployer seed flag")
	}
}

func TestConfig_GCPAuthFlagsDefaultFalse(t *testing.T) {
	for _, k := range []string{
		"JAISCLOUD_GCP_VALIDATE_CREDENTIALS",
		"JAISCLOUD_GCP_IAM_ENFORCEMENT",
		"JAISCLOUD_GCP_IAM_SOFT_MODE",
		"JAISCLOUD_GCP_IAM_SEED_ADMIN",
	} {
		t.Setenv(k, "")
	}
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.GCPValidateCredentials || cfg.GCPIAMEnforcement || cfg.GCPIAMSoftMode || cfg.GCPIAMSeedAdmin {
		t.Errorf("GCP auth flags must default false: validate=%v enforcement=%v soft=%v seed=%v",
			cfg.GCPValidateCredentials, cfg.GCPIAMEnforcement, cfg.GCPIAMSoftMode, cfg.GCPIAMSeedAdmin)
	}
	if aws, err := config.Load(model.CloudAWS); err != nil {
		t.Fatalf("Load(aws): %v", err)
	} else if aws.GCPValidateCredentials || aws.GCPIAMEnforcement || aws.GCPIAMSoftMode || aws.GCPIAMSeedAdmin {
		t.Errorf("AWS load must not set GCP auth flags: %+v", aws)
	}
}

func TestConfig_GCPAuthFlagsFromEnv(t *testing.T) {
	t.Setenv("JAISCLOUD_GCP_VALIDATE_CREDENTIALS", "true")
	t.Setenv("JAISCLOUD_GCP_IAM_ENFORCEMENT", "true")
	t.Setenv("JAISCLOUD_GCP_IAM_SOFT_MODE", "true")
	t.Setenv("JAISCLOUD_GCP_IAM_SEED_ADMIN", "true")
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if !cfg.GCPValidateCredentials || !cfg.GCPIAMEnforcement || !cfg.GCPIAMSoftMode || !cfg.GCPIAMSeedAdmin {
		t.Errorf("GCP auth flags not read from env: validate=%v enforcement=%v soft=%v seed=%v",
			cfg.GCPValidateCredentials, cfg.GCPIAMEnforcement, cfg.GCPIAMSoftMode, cfg.GCPIAMSeedAdmin)
	}
}

func TestConfig_SparkJobTTL(t *testing.T) {
	t.Setenv("JAISCLOUD_SPARK_JOB_TTL", "")
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.SparkJobTTL != time.Hour {
		t.Errorf("default SparkJobTTL = %v, want 1h", cfg.SparkJobTTL)
	}

	t.Setenv("JAISCLOUD_SPARK_JOB_TTL", "15m")
	cfg, err = config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.SparkJobTTL != 15*time.Minute {
		t.Errorf("SparkJobTTL = %v, want 15m", cfg.SparkJobTTL)
	}

	t.Setenv("JAISCLOUD_SPARK_JOB_TTL", "0s")
	cfg, err = config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("Load(): %v", err)
	}
	if cfg.SparkJobTTL != 0 {
		t.Errorf("SparkJobTTL (disabled) = %v, want 0", cfg.SparkJobTTL)
	}

	for _, bad := range []string{"-1s", "500ms", "not-a-duration"} {
		t.Setenv("JAISCLOUD_SPARK_JOB_TTL", bad)
		if _, err := config.Load(model.CloudAWS); err == nil {
			t.Errorf("Load() with spark_job_ttl=%q succeeded, want error", bad)
		}
	}
}

func TestConfig_GCPAuthSoftModeRequiresEnforcement(t *testing.T) {
	for _, k := range []string{
		"JAISCLOUD_GCP_VALIDATE_CREDENTIALS",
		"JAISCLOUD_GCP_IAM_ENFORCEMENT",
		"JAISCLOUD_GCP_IAM_SOFT_MODE",
	} {
		t.Setenv(k, "")
	}
	t.Setenv("JAISCLOUD_GCP_IAM_SOFT_MODE", "true")
	if _, err := config.Load(model.CloudGCP); err == nil {
		t.Fatal("expected error when gcp_iam_soft_mode is set without gcp_iam_enforcement")
	}
	t.Setenv("JAISCLOUD_GCP_IAM_ENFORCEMENT", "true")
	cfg, err := config.Load(model.CloudGCP)
	if err != nil {
		t.Fatalf("Load() with enforcement+soft mode: %v", err)
	}
	if !cfg.GCPIAMEnforcement || !cfg.GCPIAMSoftMode {
		t.Errorf("flags not set: enforcement=%v soft=%v", cfg.GCPIAMEnforcement, cfg.GCPIAMSoftMode)
	}
}
