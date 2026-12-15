package main

import (
	"testing"

	"jaiscloud/internal/aws/authz"
	apigwprovider "jaiscloud/internal/aws/provider/apigw"
	"jaiscloud/internal/config"
	"jaiscloud/internal/store"
)

func TestBuildIAMEnforcementFilterWiresAPIGatewayConditionResolvers(t *testing.T) {
	apigwP := apigwprovider.New(store.NewMemoryResourceStore())
	filter, err := buildIAMEnforcementFilter(&config.Config{}, &AppContext{APIGWP: apigwP})
	if err != nil {
		t.Fatalf("buildIAMEnforcementFilter: %v", err)
	}
	if filter == nil || filter.Resolver == nil {
		t.Fatal("missing filter/resolver")
	}
	if filter.Resolver.ServiceResourceConditionResolver != apigwP {
		t.Fatalf("ServiceResourceConditionResolver = %#v, want GatewayProvider", filter.Resolver.ServiceResourceConditionResolver)
	}
	if filter.Resolver.ExecuteAPIDomainResolver != apigwP {
		t.Fatalf("ExecuteAPIDomainResolver = %#v, want GatewayProvider", filter.Resolver.ExecuteAPIDomainResolver)
	}
	var _ authz.ServiceResourceConditionResolver = filter.Resolver.ServiceResourceConditionResolver
	var _ authz.ExecuteAPIDomainResolver = filter.Resolver.ExecuteAPIDomainResolver
}
