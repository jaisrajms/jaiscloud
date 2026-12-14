package handlers

import (
	"context"

	stackprovider "jaiscloud/internal/aws/provider/stack"
	"jaiscloud/internal/model"
)

// NewECSClusterHandler returns a ResourceHandler for AWS::ECS::Cluster.
func NewECSClusterHandler(call Invoker) stackprovider.ResourceHandler {
	return stackprovider.ResourceHandler{
		Create: func(ctx context.Context, logicalID string, props map[string]any, nr *model.NormalizedRequest) (string, map[string]any, error) {
			name := propStr(props, "ClusterName", logicalID)
			params := map[string]any{"clusterName": name}
			if tags := propECSTags(props); len(tags) > 0 {
				params["tags"] = tags
			}
			resp, err := call(ctx, "ECS.CreateCluster", child(nr, params))
			if err != nil {
				return "", nil, err
			}
			arn := ""
			if cm, ok := resp.Data["cluster"].(map[string]any); ok {
				arn, _ = cm["clusterArn"].(string)
			}
			return name, map[string]any{"Arn": arn}, nil
		},
		Update: func(ctx context.Context, logicalID, physicalID string, oldProps, newProps map[string]any, nr *model.NormalizedRequest) (string, map[string]any, bool, error) {
			if propStr(oldProps, "ClusterName", logicalID) != propStr(newProps, "ClusterName", logicalID) {
				return "", nil, true, nil
			}
			if err := syncECSTags(ctx, call, nr, physicalID, oldProps, newProps); err != nil {
				return "", nil, false, err
			}
			arn := nr.ResourceID("ecs-cluster", physicalID)
			return physicalID, map[string]any{"Arn": arn}, false, nil
		},
		Delete: func(ctx context.Context, physicalID string, _ map[string]any) error {
			_, err := call(ctx, "ECS.DeleteCluster", &model.NormalizedRequest{Params: map[string]any{"cluster": physicalID}})
			return err
		},
		GetAttAttrs: []string{"Arn"},
		ReplacementRules: stackprovider.ReplacementRules{
			RequireReplacement: []string{"ClusterName"},
			RequireUpdate:      []string{"Tags"},
		},
	}
}
