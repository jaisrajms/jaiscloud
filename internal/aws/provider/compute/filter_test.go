package compute

import (
	"testing"

	"github.com/stretchr/testify/assert"
)

func testFilters(filters ...ec2Filter) []ec2FilterMatcher {
	return compileEC2Filters(filters)
}

func TestMatchVpcFilters(t *testing.T) {
	vpc := ec2Vpc{
		VpcId:     "vpc-1",
		CidrBlock: "10.0.0.0/16",
		IsDefault: true,
		State:     "available",
		Tags:      map[string]string{"env": "prod"},
	}

	assert.True(t, matchVpc(vpc, testFilters(ec2Filter{Name: "cidr", Values: []string{"10.0.0.0/16"}})))
	assert.False(t, matchVpc(vpc, testFilters(ec2Filter{Name: "cidr", Values: []string{"10.1.0.0/16"}})))
	assert.True(t, matchVpc(vpc, testFilters(ec2Filter{Name: "is-default", Values: []string{"true"}})))
	assert.False(t, matchVpc(vpc, testFilters(ec2Filter{Name: "is-default", Values: []string{"false"}})))
	assert.True(t, matchVpc(vpc, testFilters(ec2Filter{Name: "tag:env", Values: []string{"prod"}})))
	assert.False(t, matchVpc(vpc, testFilters(ec2Filter{Name: "tag:env", Values: []string{"dev"}})))
	assert.True(t, matchVpc(vpc, testFilters(ec2Filter{Name: "tag-key", Values: []string{"env"}})))
	assert.True(t, matchVpc(vpc, testFilters(ec2Filter{Name: "vpc-id", Values: []string{"vpc-*"}})))
	assert.True(t, matchVpc(vpc, testFilters(ec2Filter{Name: "tag:env", Values: []string{"pr*"}})))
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

	assert.True(t, matchSubnet(subnet, testFilters(ec2Filter{Name: "cidr-block", Values: []string{"10.0.1.0/24"}})))
	assert.False(t, matchSubnet(subnet, testFilters(ec2Filter{Name: "cidr-block", Values: []string{"10.0.2.0/24"}})))
	assert.True(t, matchSubnet(subnet, testFilters(
		ec2Filter{Name: "vpc-id", Values: []string{"vpc-1"}},
		ec2Filter{Name: "availability-zone", Values: []string{"us-east-1a"}},
	)))
	assert.False(t, matchSubnet(subnet, testFilters(
		ec2Filter{Name: "vpc-id", Values: []string{"vpc-1"}},
		ec2Filter{Name: "availability-zone", Values: []string{"us-east-1b"}},
	)))
	assert.True(t, matchSubnet(subnet, testFilters(ec2Filter{Name: "default-for-az", Values: []string{"true"}})))
	assert.True(t, matchSubnet(subnet, testFilters(ec2Filter{Name: "availability-zone", Values: []string{"us-east-1*"}})))
}

func TestMatchSecurityGroupFilters(t *testing.T) {
	group := securityGroup{
		GroupId:     "sg-1",
		GroupName:   "web",
		VpcId:       "vpc-1",
		Description: "web servers",
		Tags:        map[string]string{"env": "prod"},
	}

	assert.True(t, matchSecurityGroup(group, testFilters(ec2Filter{Name: "group-name", Values: []string{"web"}})))
	assert.False(t, matchSecurityGroup(group, testFilters(ec2Filter{Name: "group-name", Values: []string{"db"}})))
	assert.True(t, matchSecurityGroup(group, testFilters(ec2Filter{Name: "group-id", Values: []string{"sg-1"}})))
	assert.True(t, matchSecurityGroup(group, testFilters(ec2Filter{Name: "tag:env", Values: []string{"prod"}})))
}

func TestMatchInstanceWildcardFilters(t *testing.T) {
	inst := ec2Instance{
		InstanceId:   "i-1",
		InstanceType: "t3.micro",
		VpcId:        "vpc-1",
		SubnetId:     "subnet-1",
		State:        "running",
		Tags:         map[string]string{"Name": "app-1", "env": "prod"},
	}

	assert.True(t, matchInstance(inst, testFilters(ec2Filter{Name: "tag:Name", Values: []string{"app-*"}})))
	assert.True(t, matchInstance(inst, testFilters(ec2Filter{Name: "instance-type", Values: []string{"t3.*"}})))
	assert.True(t, matchInstance(inst, testFilters(ec2Filter{Name: "instance-state-name", Values: []string{"run*"}})))
	assert.False(t, matchInstance(inst, testFilters(ec2Filter{Name: "instance-state-name", Values: []string{"stopped"}})))
}

func TestValidateEC2FilterListRejectsUnknown(t *testing.T) {
	err := validateEC2FilterList([]ec2Filter{{Name: "not-a-filter", Values: []string{"x"}}}, "vpc-id")
	assert.Error(t, err)
}
