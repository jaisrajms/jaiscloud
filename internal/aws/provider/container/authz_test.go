package container

import (
	"context"
	"testing"

	"jaiscloud/internal/model"
	"jaiscloud/internal/store"
)

func TestRolesForTaskDefinition(t *testing.T) {
	p := New(store.NewMemoryResourceStore())
	nr := &model.NormalizedRequest{
		AccountID: "123456789012",
		Region:    "us-east-1",
		Params: map[string]any{
			"family":           "web",
			"taskRoleArn":      "arn:aws:iam::123456789012:role/task",
			"executionRoleArn": "arn:aws:iam::123456789012:role/exec",
			"containerDefinitions": []any{
				map[string]any{"name": "app", "image": "nginx"},
			},
		},
		ResourceID: func(resourceType, name string) string {
			if resourceType == "ecs-task-definition" {
				return "arn:aws:ecs:us-east-1:123456789012:task-definition/" + name
			}
			return name
		},
	}
	resp, err := p.RegisterTaskDefinition(context.Background(), nr)
	if err != nil {
		t.Fatalf("RegisterTaskDefinition: %v", err)
	}
	tdWire := resp.Data["taskDefinition"].(map[string]any)
	if tdWire["taskRoleArn"] != "arn:aws:iam::123456789012:role/task" ||
		tdWire["executionRoleArn"] != "arn:aws:iam::123456789012:role/exec" {
		t.Fatalf("taskDefinition wire missing role fields: %+v", tdWire)
	}
	desc, err := p.DescribeTaskDefinition(context.Background(), &model.NormalizedRequest{
		AccountID: "123456789012", Region: "us-east-1",
		Params: map[string]any{"taskDefinition": "web:1"},
	})
	if err != nil {
		t.Fatalf("DescribeTaskDefinition: %v", err)
	}
	descTD := desc.Data["taskDefinition"].(map[string]any)
	if descTD["taskRoleArn"] != "arn:aws:iam::123456789012:role/task" ||
		descTD["executionRoleArn"] != "arn:aws:iam::123456789012:role/exec" {
		t.Fatalf("DescribeTaskDefinition wire missing role fields: %+v", descTD)
	}
	roles, found, err := p.RolesForTaskDefinition(context.Background(), "123456789012", "us-east-1", "web:1")
	if err != nil || !found || len(roles) != 2 {
		t.Fatalf("RolesForTaskDefinition = %v, found=%v, err=%v", roles, found, err)
	}
	roles, found, err = p.RolesForTaskDefinition(context.Background(), "123456789012", "us-east-1",
		"arn:aws:ecs:us-east-1:123456789012:task-definition/web:1")
	if err != nil || !found || len(roles) != 2 {
		t.Fatalf("RolesForTaskDefinition ARN = %v, found=%v, err=%v", roles, found, err)
	}
	if _, found, err := p.RolesForTaskDefinition(context.Background(), "123456789012", "us-east-1", "missing:1"); err != nil || found {
		t.Fatalf("missing task definition found=%v err=%v", found, err)
	}
}
