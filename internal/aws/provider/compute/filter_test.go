package compute

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestMatchVpcFilters(t *testing.T) {
	vpc := ec2Vpc{
		VpcId:     "vpc-1",
		CidrBlock: "10.0.0.0/16",
		IsDefault: true,
		State:     "available",
		Tags:      map[string]string{"env": "prod"},
	}

	assert.True(t, matchVpc(vpc, map[string][]string{"cidr": {"10.0.0.0/16"}}))
	assert.False(t, matchVpc(vpc, map[string][]string{"cidr": {"10.1.0.0/16"}}))
	assert.True(t, matchVpc(vpc, map[string][]string{"is-default": {"true"}}))
	assert.False(t, matchVpc(vpc, map[string][]string{"is-default": {"false"}}))
	assert.True(t, matchVpc(vpc, map[string][]string{"tag:env": {"prod"}}))
	assert.False(t, matchVpc(vpc, map[string][]string{"tag:env": {"dev"}}))
	assert.True(t, matchVpc(vpc, map[string][]string{"tag-key": {"env"}}))
}

func TestMatchSubnetFilters(t *testing.T) {
	subnet := ec2Subnet{
		SubnetId:         "subnet-1",
		VpcId:            "vpc-1",
		CidrBlock:        "10.0.1.0/24",
		AvailabilityZone: "us-east-1a",
		State:            "available",
		IsDefault:        true,
		Tags:             map[string]string{"env": "prod"},
	}

	assert.True(t, matchSubnet(subnet, map[string][]string{"cidr-block": {"10.0.1.0/24"}}))
	assert.False(t, matchSubnet(subnet, map[string][]string{"cidr-block": {"10.0.2.0/24"}}))
	assert.True(t, matchSubnet(subnet, map[string][]string{
		"vpc-id":            {"vpc-1"},
		"availability-zone": {"us-east-1a"},
	}))
	assert.False(t, matchSubnet(subnet, map[string][]string{
		"vpc-id":            {"vpc-1"},
		"availability-zone": {"us-east-1b"},
	}))
	assert.True(t, matchSubnet(subnet, map[string][]string{"default-for-az": {"true"}}))
}

func TestMatchSecurityGroupFilters(t *testing.T) {
	group := securityGroup{
		GroupId:     "sg-1",
		GroupName:   "web",
		VpcId:       "vpc-1",
		Description: "web servers",
		Tags:        map[string]string{"env": "prod"},
	}

	assert.True(t, matchSecurityGroup(group, compileEC2Filters([]ec2Filter{{Name: "group-name", Values: []string{"web"}}})))
	assert.False(t, matchSecurityGroup(group, compileEC2Filters([]ec2Filter{{Name: "group-name", Values: []string{"db"}}})))
	assert.True(t, matchSecurityGroup(group, compileEC2Filters([]ec2Filter{{Name: "group-id", Values: []string{"sg-1"}}})))
	assert.True(t, matchSecurityGroup(group, compileEC2Filters([]ec2Filter{{Name: "tag:env", Values: []string{"prod"}}})))
}

func TestValidateFilterNamesRejectsUnknown(t *testing.T) {
	err := validateFilterNames(map[string][]string{"not-a-filter": {"x"}}, "vpc-id")
	assert.Error(t, err)
}
