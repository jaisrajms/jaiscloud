package iamauth

import (
	"context"
	"strings"

	pubsubpb "cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newPubSubAdapter() Adapter {
	t := NewTableAdapter("pubsub", pubsubRESTOperations())
	pubsubWithGRPC(t)
	return t
}

func parsePubSubResource(project, name, kind string) (Resource, bool) {
	full := strings.TrimPrefix(strings.TrimSpace(name), "/")
	if full == "" {
		return Resource{}, false
	}
	if !strings.HasPrefix(full, "projects/") {
		full = resource.ProjectPrefix + project + "/" + full
	}
	parts := strings.Split(full, "/")
	if len(parts) != 4 || parts[0] != "projects" || parts[1] == "" {
		return Resource{}, false
	}
	switch kind {
	case "topic":
		if parts[2] != "topics" || parts[3] == "" {
			return Resource{}, false
		}
		res := PolicyResource("pubsub", "topic", full, parts[1], PolicyTypeTopic, parts[3])
		res.Attributes["topic"] = parts[3]
		return res, true
	case "subscription":
		if parts[2] != "subscriptions" || parts[3] == "" {
			return Resource{}, false
		}
		res := PolicyResource("pubsub", "subscription", full, parts[1], PolicyTypeSubscription, parts[3])
		res.Attributes["subscription"] = parts[3]
		return res, true
	case "snapshot":
		if parts[2] != "snapshots" || parts[3] == "" {
			return Resource{}, false
		}
		res := ScopedResource("pubsub", "snapshot", full, parts[1])
		res.Attributes["snapshot"] = parts[3]
		return res, true
	}
	return Resource{}, false
}

func pubsubRESTRes(perm, kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("pubsub", project), nil
		}
		name := StringParam(nr, "name")
		if name == "" {
			if body := BodyMap(nr); body != nil {
				name, _ = body["name"].(string)
			}
		}
		if name == "" {
			return Resource{}, evalErr("pubsub request has no resource name", nil)
		}
		res, ok := parsePubSubResource(project, name, kind)
		if !ok {
			return Resource{}, evalErr("invalid pubsub resource name", nil)
		}
		return res, nil
	}
}

func pubsubRESTOperations() map[string]TableSpec {
	ops := map[string]struct {
		perm string
		kind string
	}{
		"TopicCreate":                    {"pubsub.topics.create", "project"},
		"TopicGet":                       {"pubsub.topics.get", "topic"},
		"TopicUpdate":                    {"pubsub.topics.update", "topic"},
		"TopicDelete":                    {"pubsub.topics.delete", "topic"},
		"TopicList":                      {"pubsub.topics.list", "project"},
		"TopicPublish":                   {"pubsub.topics.publish", "topic"},
		"TopicGetIamPolicy":              {"pubsub.topics.getIamPolicy", "topic"},
		"TopicSetIamPolicy":              {"pubsub.topics.setIamPolicy", "topic"},
		"TopicTestIamPermissions":        {"pubsub.topics.testIamPermissions", "topic"},
		"SubscriptionCreate":             {"pubsub.subscriptions.create", "project"},
		"SubscriptionGet":                {"pubsub.subscriptions.get", "subscription"},
		"SubscriptionUpdate":             {"pubsub.subscriptions.update", "subscription"},
		"SubscriptionDelete":             {"pubsub.subscriptions.delete", "subscription"},
		"SubscriptionDetach":             {"pubsub.topics.detachSubscription", "subscription"},
		"SubscriptionList":               {"pubsub.subscriptions.list", "project"},
		"SubscriptionPull":               {"pubsub.subscriptions.consume", "subscription"},
		"SubscriptionAcknowledge":        {"pubsub.subscriptions.consume", "subscription"},
		"SubscriptionModifyAckDeadline":  {"pubsub.subscriptions.consume", "subscription"},
		"SubscriptionSeek":               {"pubsub.subscriptions.consume", "subscription"},
		"SubscriptionModifyPushConfig":   {"pubsub.subscriptions.modifyPushConfig", "subscription"},
		"SubscriptionGetIamPolicy":       {"pubsub.subscriptions.getIamPolicy", "subscription"},
		"SubscriptionSetIamPolicy":       {"pubsub.subscriptions.setIamPolicy", "subscription"},
		"SubscriptionTestIamPermissions": {"pubsub.subscriptions.testIamPermissions", "subscription"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: pubsubRESTRes(spec.perm, spec.kind)}
	}
	return out
}

func pubsubGRPCRes(env *AdapterEnv, project, name, kind string) (Resource, error) {
	if project == "" {
		project = strings.TrimPrefix(project, "projects/")
	}
	if project == "" && env != nil {
		project = env.DefaultProject
	}
	res, ok := parsePubSubResource(project, name, kind)
	if !ok {
		return Resource{}, evalErr("invalid pubsub resource name", nil)
	}
	return res, nil
}

func pubsubWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	projectOp := func(method, perm string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "pubsub", Permissions: []string{perm}, ResourceType: "project"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				parent := protoString(req, "Parent")
				name := protoNestedString(req, "Topic", "Name")
				if name == "" {
					name = protoNestedString(req, "Subscription", "Name")
				}
				if name == "" {
					name = protoString(req, "Name")
				}
				project := strings.TrimPrefix(parent, "projects/")
				if project == "" && strings.HasPrefix(name, "projects/") {
					parts := strings.Split(name, "/")
					if len(parts) >= 2 {
						project = parts[1]
					}
				}
				if project == "" && env != nil {
					project = env.DefaultProject
				}
				return []Check{{Permission: perm, Resource: ProjectResource("pubsub", project)}}, nil
			},
		}
	}
	resOp := func(method, perm, kind, field string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "pubsub", Permissions: []string{perm}, ResourceType: kind},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, field)
				if name == "" {
					if kind == "topic" {
						name = protoNestedString(req, "Topic", "Name")
					} else {
						name = protoNestedString(req, "Subscription", "Name")
					}
				}
				r, err := pubsubGRPCRes(env, "", name, kind)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: r}}, nil
			},
		}
	}
	projectOp(pubsubpb.Publisher_CreateTopic_FullMethodName, "pubsub.topics.create")
	projectOp(pubsubpb.Publisher_ListTopics_FullMethodName, "pubsub.topics.list")
	resOp(pubsubpb.Publisher_GetTopic_FullMethodName, "pubsub.topics.get", "topic", "Topic")
	resOp(pubsubpb.Publisher_UpdateTopic_FullMethodName, "pubsub.topics.update", "topic", "Topic")
	resOp(pubsubpb.Publisher_DeleteTopic_FullMethodName, "pubsub.topics.delete", "topic", "Topic")
	resOp(pubsubpb.Publisher_Publish_FullMethodName, "pubsub.topics.publish", "topic", "Topic")
	resOp(pubsubpb.Publisher_ListTopicSubscriptions_FullMethodName, "pubsub.topics.get", "topic", "Topic")
	resOp(pubsubpb.Publisher_ListTopicSnapshots_FullMethodName, "pubsub.topics.get", "topic", "Topic")
	resOp(pubsubpb.Publisher_DetachSubscription_FullMethodName, "pubsub.topics.detachSubscription", "subscription", "Subscription")
	projectOp(pubsubpb.Subscriber_CreateSubscription_FullMethodName, "pubsub.subscriptions.create")
	projectOp(pubsubpb.Subscriber_ListSubscriptions_FullMethodName, "pubsub.subscriptions.list")
	resOp(pubsubpb.Subscriber_GetSubscription_FullMethodName, "pubsub.subscriptions.get", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_UpdateSubscription_FullMethodName, "pubsub.subscriptions.update", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_DeleteSubscription_FullMethodName, "pubsub.subscriptions.delete", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_Pull_FullMethodName, "pubsub.subscriptions.consume", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_Acknowledge_FullMethodName, "pubsub.subscriptions.consume", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_ModifyAckDeadline_FullMethodName, "pubsub.subscriptions.consume", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_ModifyPushConfig_FullMethodName, "pubsub.subscriptions.modifyPushConfig", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_Seek_FullMethodName, "pubsub.subscriptions.consume", "subscription", "Subscription")
	resOp(pubsubpb.Subscriber_StreamingPull_FullMethodName, "pubsub.subscriptions.consume", "subscription", "Subscription")
	// Snapshot methods.
	snapshotOp := func(method, perm, field string, projectScoped bool) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "pubsub", Permissions: []string{perm}, ResourceType: "snapshot"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				name := protoString(req, field)
				if name == "" {
					name = protoNestedString(req, "Snapshot", "Name")
				}
				project := ""
				if strings.HasPrefix(name, "projects/") {
					parts := strings.Split(name, "/")
					if len(parts) >= 2 {
						project = parts[1]
					}
				}
				if project == "" && env != nil {
					project = env.DefaultProject
				}
				if projectScoped {
					return []Check{{Permission: perm, Resource: ProjectResource("pubsub", project)}}, nil
				}
				r, err := pubsubGRPCRes(env, project, name, "snapshot")
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: r}}, nil
			},
		}
	}
	snapshotOp(pubsubpb.Subscriber_CreateSnapshot_FullMethodName, "pubsub.snapshots.create", "Name", true)
	snapshotOp(pubsubpb.Subscriber_ListSnapshots_FullMethodName, "pubsub.snapshots.list", "Parent", true)
	snapshotOp(pubsubpb.Subscriber_GetSnapshot_FullMethodName, "pubsub.snapshots.get", "Name", false)
	snapshotOp(pubsubpb.Subscriber_UpdateSnapshot_FullMethodName, "pubsub.snapshots.update", "Snapshot", false)
	snapshotOp(pubsubpb.Subscriber_DeleteSnapshot_FullMethodName, "pubsub.snapshots.delete", "Name", false)
	a.WithGRPC(methods)
}
