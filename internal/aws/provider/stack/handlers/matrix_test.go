package handlers_test

import (
	"context"
	"strings"
	"testing"

	stackprovider "jaiscloud/internal/aws/provider/stack"
	"jaiscloud/internal/aws/provider/stack/handlers"
	"jaiscloud/internal/model"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordedCall struct {
	key    string
	params map[string]any
}

type fakeInvoker struct {
	calls []recordedCall
}

func (f *fakeInvoker) call(_ context.Context, key string, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	params := map[string]any{}
	for k, v := range nr.Params {
		params[k] = v
	}
	f.calls = append(f.calls, recordedCall{key: key, params: params})
	var data map[string]any
	switch key {
	case "Compute.CreateVpc":
		data = map[string]any{"Vpc": map[string]any{"VpcId": "vpc-new"}}
	case "Compute.CreateSubnet":
		data = map[string]any{"Subnet": map[string]any{"SubnetId": "subnet-new"}}
	case "Compute.CreateSecurityGroup":
		data = map[string]any{"GroupId": "sg-new"}
	case "Compute.CreateRouteTable":
		data = map[string]any{"RouteTable": map[string]any{"RouteTableId": "rtb-new"}}
	case "IAM.CreateInstanceProfile":
		data = map[string]any{"InstanceProfile": map[string]any{"Arn": "arn:aws:iam::000000000000:instance-profile/p"}}
	case "ECS.CreateCluster":
		data = map[string]any{"cluster": map[string]any{"clusterArn": "arn:aws:ecs:us-east-1:000000000000:cluster/c"}}
	case "EventBridge.CreateEventBus":
		data = map[string]any{"EventBusArn": "arn:aws:events:us-east-1:000000000000:event-bus/b"}
	case "Object.CreateBucket":
		data = map[string]any{"Location": "/b"}
	case "Gateway.CreateDeployment":
		data = map[string]any{"id": "dep-1"}
	case "Gateway.CreateStage":
		data = map[string]any{"stageName": "s"}
	case "Queue.CreateQueue":
		data = map[string]any{"QueueUrl": "http://localhost:4566/000000000000/q"}
	default:
		data = map[string]any{}
	}
	return &model.ProviderResponse{HTTPStatus: 200, Data: data}, nil
}

func (f *fakeInvoker) last(key string) recordedCall {
	for i := len(f.calls) - 1; i >= 0; i-- {
		if f.calls[i].key == key {
			return f.calls[i]
		}
	}
	return recordedCall{}
}

func (f *fakeInvoker) called(key string) bool {
	return f.last(key).key == key
}

func matrixNR() *model.NormalizedRequest {
	return &model.NormalizedRequest{
		Service:   "cloudformation",
		Region:    "us-east-1",
		AccountID: "000000000000",
		Params:    map[string]any{},
		ResourceID: func(resourceType, name string) string {
			return "arn:aws:" + resourceType + ":" + name
		},
	}
}

func tagProps() []any {
	return []any{
		map[string]any{"Key": "env", "Value": "prod"},
		map[string]any{"Key": "team", "Value": "platform"},
	}
}

// TestCFNPropertyMatrix exercises the 11 property-parity findings: each handler
// creates the resource with its CloudFormation properties (including Tags and
// the previously missing properties), updates it, and deletes it. The fake
// invoker records the provider calls so the test asserts the exact mapping.
func TestCFNPropertyMatrix(t *testing.T) {
	ctx := context.Background()

	t.Run("S3 Bucket", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewS3BucketHandler(inv.call)
		create := map[string]any{
			"BucketName":         "my-bucket",
			"LocationConstraint": "us-west-2",
			"Tags":               tagProps(),
		}
		id, attrs, err := h.Create(ctx, "Bucket", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "my-bucket", id)
		call := inv.last("Object.CreateBucket")
		assert.Equal(t, "my-bucket", call.params["_bucket"])
		assert.Equal(t, "us-west-2", call.params["LocationConstraint"])
		tagCall := inv.last("Object.PutBucketTagging")
		body, _ := tagCall.params["_body"].([]byte)
		assert.Contains(t, string(body), "<Key>env</Key><Value>prod</Value>")
		assert.Contains(t, string(body), "<Key>team</Key><Value>platform</Value>")
		assert.Equal(t, "arn:aws:s3-bucket:my-bucket", attrs["Arn"])

		updated := map[string]any{"BucketName": "my-bucket", "LocationConstraint": "us-west-2",
			"Tags": []any{map[string]any{"Key": "env", "Value": "staging"}}}
		_, _, replace, err := h.Update(ctx, "Bucket", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		tagCall = inv.last("Object.PutBucketTagging")
		body, _ = tagCall.params["_body"].([]byte)
		assert.Contains(t, string(body), "<Value>staging</Value>")
		assert.NotContains(t, string(body), "team")

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Object.DeleteBucket"))
	})

	t.Run("SQS Queue", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewSQSQueueHandler(inv.call)
		create := map[string]any{
			"QueueName":         "jobs",
			"VisibilityTimeout": "30",
			"Tags":              tagProps(),
		}
		id, attrs, err := h.Create(ctx, "Queue", create, matrixNR())
		require.NoError(t, err)
		assert.NotEmpty(t, id)
		call := inv.last("Queue.CreateQueue")
		assert.Equal(t, "jobs", call.params["QueueName"])
		assert.Equal(t, map[string]string{"env": "prod", "team": "platform"}, call.params["Tags"])
		assert.NotEmpty(t, attrs["Arn"])

		updated := map[string]any{
			"QueueName":         "jobs",
			"VisibilityTimeout": "45",
			"Tags":              []any{map[string]any{"Key": "env", "Value": "staging"}},
		}
		_, _, replace, err := h.Update(ctx, "Queue", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("Queue.SetQueueAttributes"))
		assert.True(t, inv.called("Queue.UntagQueue"))
		tag := inv.last("Queue.TagQueue")
		assert.Equal(t, map[string]string{"env": "staging"}, tag.params["Tags"])

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Queue.DeleteQueue"))
	})

	t.Run("IAM InstanceProfile", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewIAMInstanceProfileHandler(inv.call)
		create := map[string]any{
			"InstanceProfileName": "web",
			"Path":                "/apps/",
			"Tags":                tagProps(),
		}
		id, attrs, err := h.Create(ctx, "Profile", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "web", id)
		call := inv.last("IAM.CreateInstanceProfile")
		assert.Equal(t, "/apps/", call.params["Path"])
		assert.Len(t, call.params["Tags"], 2)
		assert.Contains(t, attrs["Arn"], "instance-profile")

		updated := map[string]any{
			"InstanceProfileName": "web",
			"Path":                "/apps/",
			"Tags":                []any{map[string]any{"Key": "env", "Value": "staging"}},
		}
		_, _, replace, err := h.Update(ctx, "Profile", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("IAM.UntagInstanceProfile"))
		assert.True(t, inv.called("IAM.TagInstanceProfile"))

		// A Path change replaces the profile.
		_, _, replace, err = h.Update(ctx, "Profile", id, create,
			map[string]any{"InstanceProfileName": "web", "Path": "/new/"}, matrixNR())
		require.NoError(t, err)
		assert.True(t, replace, "Path is a replacement property")

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("IAM.DeleteInstanceProfile"))
	})

	t.Run("EventBridge EventBus", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewEventsEventBusHandler(inv.call)
		create := map[string]any{
			"Name":        "orders",
			"Description": "orders bus",
			"Tags":        tagProps(),
		}
		id, attrs, err := h.Create(ctx, "Bus", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "orders", id)
		call := inv.last("EventBridge.CreateEventBus")
		assert.Equal(t, "orders", call.params["Name"])
		assert.Equal(t, "orders bus", call.params["Description"])
		assert.Len(t, call.params["Tags"], 2)
		assert.NotEmpty(t, attrs["Arn"])

		updated := map[string]any{
			"Name":        "orders",
			"Description": "orders bus",
			"Tags":        []any{map[string]any{"Key": "env", "Value": "staging"}},
		}
		_, _, replace, err := h.Update(ctx, "Bus", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("EventBridge.UntagResource"))
		assert.True(t, inv.called("EventBridge.TagResource"))

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("EventBridge.DeleteEventBus"))
	})

	t.Run("ECS Cluster", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewECSClusterHandler(inv.call)
		create := map[string]any{"ClusterName": "app", "Tags": tagProps()}
		id, attrs, err := h.Create(ctx, "Cluster", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "app", id)
		call := inv.last("ECS.CreateCluster")
		tags, ok := call.params["tags"].([]any)
		require.True(t, ok, "ECS expects lowercase key/value tags")
		require.Len(t, tags, 2)
		assert.Equal(t, "env", tags[0].(map[string]any)["key"])
		assert.NotEmpty(t, attrs["Arn"])

		updated := map[string]any{"ClusterName": "app",
			"Tags": []any{map[string]any{"Key": "env", "Value": "staging"}}}
		_, _, replace, err := h.Update(ctx, "Cluster", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("ECS.UntagResource"))
		assert.True(t, inv.called("ECS.TagResource"))

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("ECS.DeleteCluster"))
	})

	t.Run("EC2 VPC", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewEC2VPCHandler(inv.call)
		create := map[string]any{
			"CidrBlock":       "10.0.0.0/16",
			"InstanceTenancy": "dedicated",
			"Tags":            tagProps(),
		}
		id, attrs, err := h.Create(ctx, "VPC", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "vpc-new", id)
		call := inv.last("Compute.CreateVpc")
		assert.Equal(t, "10.0.0.0/16", call.params["CidrBlock"])
		assert.Equal(t, "dedicated", call.params["InstanceTenancy"])
		assert.Equal(t, "env", call.params["TagSpecification.1.Tag.1.Key"])
		assert.Equal(t, "prod", call.params["TagSpecification.1.Tag.1.Value"])
		assert.Equal(t, "10.0.0.0/16", attrs["CidrBlock"])

		updated := map[string]any{
			"CidrBlock":       "10.0.0.0/16",
			"InstanceTenancy": "dedicated",
			"Tags":            []any{map[string]any{"Key": "env", "Value": "staging"}},
		}
		_, _, replace, err := h.Update(ctx, "VPC", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("Compute.DeleteTags"))
		add := inv.last("Compute.CreateTags")
		assert.Equal(t, "env", add.params["Tag.1.Key"])
		assert.Equal(t, "staging", add.params["Tag.1.Value"])

		_, _, replace, err = h.Update(ctx, "VPC", id, create,
			map[string]any{"CidrBlock": "10.1.0.0/16"}, matrixNR())
		require.NoError(t, err)
		assert.True(t, replace, "CidrBlock is a replacement property")

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Compute.DeleteVpc"))
	})

	t.Run("EC2 Subnet", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewEC2SubnetHandler(inv.call)
		create := map[string]any{
			"VpcId":               "vpc-new",
			"CidrBlock":           "10.0.1.0/24",
			"AvailabilityZone":    "us-east-1a",
			"MapPublicIpOnLaunch": true,
			"Tags":                tagProps(),
		}
		id, attrs, err := h.Create(ctx, "Subnet", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "subnet-new", id)
		call := inv.last("Compute.CreateSubnet")
		assert.Equal(t, "true", call.params["MapPublicIpOnLaunch"])
		assert.Equal(t, "env", call.params["TagSpecification.1.Tag.1.Key"])
		assert.Equal(t, "vpc-new", attrs["VpcId"])

		updated := map[string]any{
			"VpcId":               "vpc-new",
			"CidrBlock":           "10.0.1.0/24",
			"AvailabilityZone":    "us-east-1a",
			"MapPublicIpOnLaunch": false,
			"Tags":                tagProps(),
		}
		_, _, replace, err := h.Update(ctx, "Subnet", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		mod := inv.last("Compute.ModifySubnetAttribute")
		assert.Equal(t, "false", mod.params["MapPublicIpOnLaunch.Value"])

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Compute.DeleteSubnet"))
	})

	t.Run("EC2 SecurityGroup", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewEC2SecurityGroupHandler(inv.call)
		create := map[string]any{
			"GroupName":        "web",
			"GroupDescription": "web sg",
			"VpcId":            "vpc-new",
			"Tags":             tagProps(),
		}
		id, _, err := h.Create(ctx, "SG", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "sg-new", id)
		call := inv.last("Compute.CreateSecurityGroup")
		assert.Equal(t, "env", call.params["TagSpecification.1.Tag.1.Key"])

		updated := map[string]any{
			"GroupName":        "web",
			"GroupDescription": "web sg",
			"VpcId":            "vpc-new",
			"Tags":             []any{map[string]any{"Key": "env", "Value": "staging"}},
		}
		_, _, replace, err := h.Update(ctx, "SG", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("Compute.CreateTags"))

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Compute.DeleteSecurityGroup"))
	})

	t.Run("EC2 RouteTable", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewEC2RouteTableHandler(inv.call)
		create := map[string]any{"VpcId": "vpc-new", "Tags": tagProps()}
		id, attrs, err := h.Create(ctx, "RT", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "rtb-new", id)
		call := inv.last("Compute.CreateRouteTable")
		assert.Equal(t, "vpc-new", call.params["VpcId"])
		assert.Equal(t, "env", call.params["TagSpecification.1.Tag.1.Key"])
		assert.Equal(t, "rtb-new", attrs["RouteTableId"])

		updated := map[string]any{"VpcId": "vpc-new",
			"Tags": []any{map[string]any{"Key": "env", "Value": "staging"}}}
		_, _, replace, err := h.Update(ctx, "RT", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		assert.True(t, inv.called("Compute.DeleteTags"))
		assert.True(t, inv.called("Compute.CreateTags"))

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Compute.DeleteRouteTable"))
	})

	t.Run("ApiGateway Deployment", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewAPIGatewayDeploymentHandler(inv.call)
		create := map[string]any{
			"RestApiId":   "api-1",
			"StageName":   "prod",
			"Description": "release 1",
		}
		id, attrs, err := h.Create(ctx, "Deployment", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "dep-1", id)
		call := inv.last("Gateway.CreateDeployment")
		assert.Equal(t, "api-1", call.params["restApiId"])
		assert.Equal(t, "prod", call.params["stageName"])
		assert.Equal(t, "release 1", call.params["description"])
		assert.Equal(t, "dep-1", attrs["DeploymentId"])

		updated := map[string]any{"RestApiId": "api-1", "StageName": "prod", "Description": "release 2"}
		_, _, replace, err := h.Update(ctx, "Deployment", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.True(t, replace, "a deployment description change is a replacement")

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Gateway.DeleteDeployment"))
	})

	t.Run("ApiGateway Stage", func(t *testing.T) {
		inv := &fakeInvoker{}
		h := handlers.NewAPIGatewayStageHandler(inv.call)
		create := map[string]any{
			"RestApiId":    "api-1",
			"StageName":    "prod",
			"DeploymentId": "dep-1",
			"Description":  "production stage",
			"Variables":    map[string]any{"baseUrl": "https://example.test"},
			"Tags":         tagProps(),
		}
		id, attrs, err := h.Create(ctx, "Stage", create, matrixNR())
		require.NoError(t, err)
		assert.Equal(t, "api-1/prod", id)
		call := inv.last("Gateway.CreateStage")
		assert.Equal(t, "production stage", call.params["description"])
		assert.Equal(t, map[string]string{"baseUrl": "https://example.test"}, call.params["variables"])
		assert.Equal(t, map[string]string{"env": "prod", "team": "platform"}, call.params["tags"])
		assert.NotEmpty(t, attrs["StageArn"])

		updated := map[string]any{
			"RestApiId":    "api-1",
			"StageName":    "prod",
			"DeploymentId": "dep-1",
			"Description":  "v2 stage",
			"Variables":    map[string]any{"baseUrl": "https://v2.example.test"},
			"Tags":         []any{map[string]any{"Key": "env", "Value": "staging"}},
		}
		_, _, replace, err := h.Update(ctx, "Stage", id, create, updated, matrixNR())
		require.NoError(t, err)
		assert.False(t, replace)
		upd := inv.last("Gateway.UpdateStage")
		ops, ok := upd.params["patchOperations"].([]any)
		require.True(t, ok, "a description change is a patchOperation")
		require.Len(t, ops, 1)
		assert.Equal(t, "/description", ops[0].(map[string]any)["path"])
		assert.Equal(t, map[string]string{"baseUrl": "https://v2.example.test"}, upd.params["variables"])
		assert.Equal(t, map[string]string{"env": "staging"}, upd.params["tags"])

		require.NoError(t, h.Delete(ctx, id, updated))
		assert.True(t, inv.called("Gateway.DeleteStage"))
	})
}

var _ = strings.Contains
var _ stackprovider.ResourceHandler
