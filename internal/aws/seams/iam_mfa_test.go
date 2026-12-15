package seams_test

import (
	"context"
	"errors"
	"testing"

	"jaiscloud/internal/aws/seams"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
)

type mfaSeamProvider struct {
	checkCalls   int
	consumeCalls int
	lastAccount  string
	lastSerial   string
	lastCode     string
	userName     string
	checkErr     error
}

func (p *mfaSeamProvider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"IAM.CheckMFACode": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			p.checkCalls++
			p.lastAccount = nr.AccountID
			p.lastSerial, _ = nr.Params["SerialNumber"].(string)
			p.lastCode, _ = nr.Params["TokenCode"].(string)
			if p.checkErr != nil {
				return nil, p.checkErr
			}
			return provider.OK(map[string]any{"UserName": p.userName}), nil
		},
		"IAM.ConsumeMFACode": func(_ context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
			p.consumeCalls++
			p.lastAccount = nr.AccountID
			p.lastSerial, _ = nr.Params["SerialNumber"].(string)
			p.lastCode, _ = nr.Params["TokenCode"].(string)
			return provider.OK(nil), nil
		},
	}
}

func TestMFADeviceVerifierSeamDispatchesThroughRegistry(t *testing.T) {
	reg := provider.NewRegistry()
	prov := &mfaSeamProvider{userName: "alice"}
	reg.Register(prov)
	set := seams.NewSet(reg, func(service string) string {
		if service == "iam" {
			return "IAM"
		}
		return service
	}, seams.Scope{Account: "123456789012", Region: "us-east-1", Clock: clock.RealClock{}, Port: 4566})

	verifier := set.MFADeviceVerifier()
	user, err := verifier.CheckMFACode(context.Background(), "123456789012", "arn:aws:iam::123456789012:mfa/team/alice", "123456")
	if err != nil || user != "alice" {
		t.Fatalf("CheckMFACode = %q, %v; want alice", user, err)
	}
	if prov.checkCalls != 1 || prov.lastAccount != "123456789012" ||
		prov.lastSerial != "arn:aws:iam::123456789012:mfa/team/alice" || prov.lastCode != "123456" {
		t.Fatalf("check dispatch = %+v", prov)
	}
	if err := verifier.ConsumeMFACode(context.Background(), "123456789012", "arn:aws:iam::123456789012:mfa/team/alice", "123456"); err != nil {
		t.Fatalf("ConsumeMFACode: %v", err)
	}
	if prov.consumeCalls != 1 || prov.lastCode != "123456" {
		t.Fatalf("consume dispatch = %+v", prov)
	}

	boomed := &mfaSeamProvider{checkErr: model.NewProviderError("NoSuchEntity", "missing", 404)}
	reg2 := provider.NewRegistry()
	reg2.Register(boomed)
	set2 := seams.NewSet(reg2, func(service string) string { return "IAM" }, seams.Scope{})
	_, err = set2.MFADeviceVerifier().CheckMFACode(context.Background(), "123456789012", "missing", "123456")
	var pe *model.ProviderError
	if !errors.As(err, &pe) || pe.Code != "NoSuchEntity" {
		t.Fatalf("CheckMFACode error = %v, want NoSuchEntity", err)
	}
}
