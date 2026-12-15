package container

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
)

// RolesForTaskDefinition resolves an ECS task definition ARN, family:revision
// or family to the IAM role ARNs referenced by its taskRoleArn and
// executionRoleArn fields. It implements the PassRole task-definition lookup
// hook.
func (p *ContainerProvider) RolesForTaskDefinition(ctx context.Context, account, region, identifier string) ([]string, bool, error) {
	if p == nil || p.resources == nil || strings.TrimSpace(identifier) == "" {
		return nil, false, nil
	}
	if region == "" {
		region = "us-east-1"
	}
	id := resolveTaskDefID(identifier)
	family := id
	revision := 0
	if i := strings.LastIndexByte(id, ':'); i > 0 {
		if n, err := strconv.Atoi(id[i+1:]); err == nil {
			family = id[:i]
			revision = n
		}
	}
	var td taskDefinition
	found := false
	if e, err := p.resources.Get(ctx, account, region, rtTaskDefinition, id); err == nil {
		if json.Unmarshal(e.Data, &td) == nil {
			found = true
		}
	}
	if !found {
		entries, err := p.resources.List(ctx, account, region, rtTaskDefinition, family)
		if err != nil {
			return nil, false, err
		}
		for _, e := range entries {
			var candidate taskDefinition
			if json.Unmarshal(e.Data, &candidate) != nil {
				continue
			}
			if candidate.Family != family && candidate.TaskDefinitionArn != identifier {
				continue
			}
			if revision > 0 && candidate.Revision != revision {
				continue
			}
			if !found || candidate.Revision > td.Revision {
				td = candidate
				found = true
			}
		}
	}
	if !found {
		return nil, false, nil
	}
	var roles []string
	if td.TaskRoleArn != "" {
		roles = append(roles, td.TaskRoleArn)
	}
	if td.ExecutionRoleArn != "" && td.ExecutionRoleArn != td.TaskRoleArn {
		roles = append(roles, td.ExecutionRoleArn)
	}
	return roles, true, nil
}
