package main

import (
	"context"
	"errors"
	"testing"

	"github.com/spf13/viper"

	"jaiscloud/internal/config"
	"jaiscloud/internal/model"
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
			"AWS auth: signature validation disabled; IAM policy enforcement disabled",
		},
		{
			"signatures only",
			&config.Config{AWSValidateSignatures: true},
			"AWS auth: signature validation enabled; IAM policy enforcement disabled",
		},
		{
			"enforcement",
			&config.Config{AWSIAMEnforcement: true},
			"AWS auth: signature validation disabled; IAM policy enforcement enabled",
		},
		{
			"soft mode",
			&config.Config{AWSValidateSignatures: true, AWSIAMEnforcement: true, AWSIAMSoftMode: true},
			"AWS auth: signature validation enabled; IAM policy enforcement enabled (soft mode)",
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
