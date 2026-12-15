package main

import (
	"context"
	"errors"
	"testing"

	"github.com/spf13/viper"

	"jaiscloud/internal/aws/authz"
	keyprovider "jaiscloud/internal/aws/key"
	acmpcaprovider "jaiscloud/internal/aws/provider/acmpca"
	backupprovider "jaiscloud/internal/aws/provider/backup"
	"jaiscloud/internal/aws/provider/catalog"
	ecrprovider "jaiscloud/internal/aws/provider/ecr"
	iamprovider "jaiscloud/internal/aws/provider/iam"
	objectprovider "jaiscloud/internal/aws/provider/object"
	secretprovider "jaiscloud/internal/aws/secret"
	ecrstore "jaiscloud/internal/aws/store/ecr"
	s3impl "jaiscloud/internal/aws/store/s3"
	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

// TestEffectiveLambdaMode locks the docker-mode daemon probe: a docker mode
// with no reachable daemon degrades to mock (as GCP Cloud Run/Dataproc do),
// while every other mode passes through untouched and never probes.
func TestEffectiveLambdaMode(t *testing.T) {
	reachable := func(context.Context) error { return nil }
	unreachable := func(context.Context) error {
		return errors.New("dial unix /var/run/docker.sock: connect: no such file or directory")
	}

	cases := []struct {
		name string
		mode string
		ping func(context.Context) error
		want string
	}{
		{"mock passes through", "mock", reachable, "mock"},
		{"empty passes through", "", reachable, ""},
		{"k8s passes through without probing", "k8s", unreachable, "k8s"},
		{"docker with a reachable daemon stays docker", "docker", reachable, "docker"},
		{"docker with no daemon degrades to mock", "docker", unreachable, "mock"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := effectiveLambdaMode(tc.mode, tc.ping); got != tc.want {
				t.Fatalf("effectiveLambdaMode(%q) = %q, want %q", tc.mode, got, tc.want)
			}
		})
	}
}

func TestAuthStatusBanner(t *testing.T) {
	cases := []struct {
		name string
		cfg  *config.Config
		want string
	}{
		{
			"default off",
			&config.Config{},
			"AWS auth: signature validation disabled; IAM policy enforcement disabled; deployer seed disabled",
		},
		{
			"signatures only",
			&config.Config{AWSValidateSignatures: true},
			"AWS auth: signature validation enabled; IAM policy enforcement disabled; deployer seed disabled",
		},
		{
			"enforcement",
			&config.Config{AWSIAMEnforcement: true},
			"AWS auth: signature validation disabled; IAM policy enforcement enabled; deployer seed disabled; warning: IAM enforcement without signature validation does not verify caller credentials",
		},
		{
			"soft mode with seed",
			&config.Config{AWSValidateSignatures: true, AWSIAMEnforcement: true, AWSIAMSoftMode: true, AWSIAMSeedDeployer: true},
			"AWS auth: signature validation enabled; IAM policy enforcement enabled (soft mode); deployer seed enabled",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := authStatusBanner(tc.cfg); got != tc.want {
				t.Fatalf("authStatusBanner() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestAWSAuthFlagsRegistered(t *testing.T) {
	cmd := startCmd()
	for _, name := range []string{"aws-validate-signatures", "aws-iam-enforcement", "aws-iam-soft-mode"} {
		f := cmd.Flags().Lookup(name)
		if f == nil {
			t.Errorf("flag --%s not registered", name)
			continue
		}
		if f.DefValue != "false" {
			t.Errorf("flag --%s default = %q, want false", name, f.DefValue)
		}
	}
}

func TestAWSAuthFlagOverridesEnv(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)
	t.Setenv("JAISCLOUD_AWS_IAM_ENFORCEMENT", "false")
	t.Setenv("JAISCLOUD_AWS_VALIDATE_SIGNATURES", "true")

	cmd := startCmd()
	if err := cmd.Flags().Parse([]string{"--aws-iam-enforcement=true", "--aws-validate-signatures=false"}); err != nil {
		t.Fatalf("parse flags: %v", err)
	}
	bindFlags(cmd)
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if !cfg.AWSIAMEnforcement {
		t.Error("--aws-iam-enforcement=true must override env false")
	}
	if cfg.AWSValidateSignatures {
		t.Error("--aws-validate-signatures=false must override env true")
	}
}

func TestAWSAuthEnvUsedWhenFlagNotSet(t *testing.T) {
	viper.Reset()
	t.Cleanup(viper.Reset)
	t.Setenv("JAISCLOUD_AWS_IAM_ENFORCEMENT", "true")
	t.Setenv("JAISCLOUD_AWS_IAM_SOFT_MODE", "true")

	cmd := startCmd()
	bindFlags(cmd)
	cfg, err := config.Load(model.CloudAWS)
	if err != nil {
		t.Fatalf("config.Load: %v", err)
	}
	if !cfg.AWSIAMEnforcement || !cfg.AWSIAMSoftMode {
		t.Errorf("env flags not applied: enforcement=%v soft=%v", cfg.AWSIAMEnforcement, cfg.AWSIAMSoftMode)
	}
}

func TestAWSIAMSeedDeployerFlagRegistered(t *testing.T) {
	cmd := startCmd()
	f := cmd.Flags().Lookup("aws-iam-seed-deployer")
	if f == nil {
		t.Fatal("flag --aws-iam-seed-deployer not registered")
	}
	if f.DefValue != "false" {
		t.Fatalf("flag --aws-iam-seed-deployer default = %q, want false", f.DefValue)
	}
}

func TestBuildIAMEnforcementFilterWiresResolversAndPassRole(t *testing.T) {
	keyP := keyprovider.New(keyprovider.NewMemoryKeyStore(), nil, []byte("01234567890123456789012345678901"))
	secretP := secretprovider.New(secretprovider.NewMemorySecretStore(), nil)
	iamP := iamprovider.New(store.NewMemoryResourceStore())
	app := &AppContext{IAMP: iamP, KeyP: keyP, SecretP: secretP}
	filter, err := buildIAMEnforcementFilter(&config.Config{AWSIAMSoftMode: true}, app)
	if err != nil {
		t.Fatalf("buildIAMEnforcementFilter: %v", err)
	}
	if filter == nil || filter.Resolver == nil {
		t.Fatal("missing filter/resolver")
	}
	if filter.Resolver.KMSKeyResolver != keyP {
		t.Fatalf("KMSKeyResolver = %#v, want KeyProvider", filter.Resolver.KMSKeyResolver)
	}
	if filter.Resolver.SecretResolver != secretP {
		t.Fatalf("SecretResolver = %#v, want SecretProvider", filter.Resolver.SecretResolver)
	}
	if _, ok := filter.Policies.(*iamprovider.IAMProvider); !ok {
		t.Fatalf("Policies = %T, want IAM provider", filter.Policies)
	}
	if filter.PassRole == nil || filter.PassRole.Resolver != filter.Resolver || filter.PassRole.Policies != iamP {
		t.Fatalf("PassRole wiring = %+v", filter.PassRole)
	}
	if !filter.SoftMode {
		t.Fatal("soft mode not wired")
	}
	// Compile-time sanity that the resolver interfaces are wired.
	var _ authz.KMSKeyResolver = filter.Resolver.KMSKeyResolver
	var _ authz.SecretARNResolver = filter.Resolver.SecretResolver
}

func TestBuildIAMEnforcementFilterWiresStoredPolicyProviders(t *testing.T) {
	rs := store.NewMemoryResourceStore()
	app := &AppContext{
		ObjectP: objectprovider.New(s3impl.NewMemoryS3ObjectMetaStore(), blobfs.NewMemoryBlobStore()).WithResourceStore(rs),
		GlueP:   catalog.New(rs),
		ECRP:    ecrprovider.New(ecrstore.NewMemoryECRStore()).WithResourceStore(rs),
		BackupP: backupprovider.New(rs),
		ACMPCAP: acmpcaprovider.New(rs),
	}
	filter, err := buildIAMEnforcementFilter(&config.Config{}, app)
	if err != nil {
		t.Fatalf("buildIAMEnforcementFilter: %v", err)
	}
	reg, ok := filter.ResourcePolicies.(*authz.ResourcePolicyRegistry)
	if !ok {
		t.Fatalf("ResourcePolicies = %T, want *authz.ResourcePolicyRegistry", filter.ResourcePolicies)
	}
	for _, ns := range []string{"s3", "ecr", "glue", "backup", "acm-pca"} {
		if !reg.HasResourcePolicy(ns) {
			t.Errorf("stored resource-policy provider not registered for namespace %q", ns)
		}
	}
}

func TestAsyncDestinationDetailType(t *testing.T) {
	if got := asyncDestinationDetailType(true); got != "Lambda Function Invocation Result - Success" {
		t.Fatalf("success DetailType = %q", got)
	}
	if got := asyncDestinationDetailType(false); got != "Lambda Function Invocation Result - Failure" {
		t.Fatalf("failure DetailType = %q", got)
	}
}
