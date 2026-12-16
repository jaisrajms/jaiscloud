package iamauth

import (
	"context"
	"strings"

	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newEventarcAdapter() Adapter {
	t := NewTableAdapter("eventarc", eventarcRESTOperations())
	eventarcWithGRPC(t)
	return t
}

func newFunctionsAdapter() Adapter {
	t := NewTableAdapter("functions", functionsRESTOperations())
	functionsWithGRPC(t)
	return t
}

// ─── Eventarc ────────────────────────────────────────────────────────────────

func eventarcRes(project, kind, location, id string) Resource {
	collection := "triggers"
	pt := PolicyTypeEventarcTrg
	if kind == "channel" {
		collection = "channels"
		pt = PolicyTypeEventarcCh
	}
	if kind == "provider" {
		full := resource.ProjectPrefix + project + "/locations/" + location + "/providers/" + id
		return ScopedResource("eventarc", "provider", full, project)
	}
	full := resource.ProjectPrefix + project + "/locations/" + location + "/" + collection + "/" + id
	return PolicyResource("eventarc", kind, full, project, pt, location+"/"+id)
}

func parseEventarcName(name string, kind string) (project, location, id string, ok bool) {
	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(name), "/"), "/")
	if len(parts) == 6 && parts[0] == "projects" && parts[2] == "locations" {
		collection := "triggers"
		if kind == "channel" {
			collection = "channels"
		}
		if kind == "provider" {
			collection = "providers"
		}
		if parts[4] == collection {
			return parts[1], parts[3], parts[5], true
		}
	}
	return "", "", "", false
}

func eventarcRESTRes(kind string, action string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("eventarc", project), nil
		}
		location := StringParam(nr, "location")
		id := StringParam(nr, "triggerId", "channelId", "providerId", "name", "iamName")
		if s := StringParam(nr, "name", "iamName"); s != "" {
			if p, l, idd, ok := parseEventarcName(s, kind); ok {
				return eventarcRes(p, kind, l, idd), nil
			}
			// relative names: locations/{l}/{collection}/{id}
			parts := strings.Split(strings.TrimPrefix(s, "/"), "/")
			for i := 0; i+1 < len(parts); i++ {
				if parts[i] == "locations" {
					location = parts[i+1]
				}
				if parts[i] == "triggers" || parts[i] == "channels" || parts[i] == "providers" {
					id = parts[i+1]
				}
			}
		}
		if id == "" {
			return ProjectResource("eventarc", project), nil
		}
		return eventarcRes(project, kind, location, id), nil
	}
}

func eventarcRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"CreateTrigger":             {"eventarc.triggers.create", "project"},
		"GetTrigger":                {"eventarc.triggers.get", "trigger"},
		"ListTriggers":              {"eventarc.triggers.list", "project"},
		"UpdateTrigger":             {"eventarc.triggers.update", "trigger"},
		"DeleteTrigger":             {"eventarc.triggers.delete", "trigger"},
		"CreateChannel":             {"eventarc.channels.create", "project"},
		"GetChannel":                {"eventarc.channels.get", "channel"},
		"ListChannels":              {"eventarc.channels.list", "project"},
		"UpdateChannel":             {"eventarc.channels.update", "channel"},
		"DeleteChannel":             {"eventarc.channels.delete", "channel"},
		"ListProviders":             {"eventarc.providers.list", "project"},
		"GetProvider":               {"eventarc.providers.get", "project"},
		"ListOperations":            {"eventarc.operations.list", "project"},
		"GetOperation":              {"eventarc.operations.get", "project"},
		"DeleteOperation":           {"eventarc.operations.delete", "project"},
		"CancelOperation":           {"eventarc.operations.cancel", "project"},
		"TriggerGetIamPolicy":       {"eventarc.triggers.getIamPolicy", "trigger"},
		"TriggerSetIamPolicy":       {"eventarc.triggers.setIamPolicy", "trigger"},
		"TriggerTestIamPermissions": {"eventarc.triggers.testIamPermissions", "trigger"},
		"ChannelGetIamPolicy":       {"eventarc.channels.getIamPolicy", "channel"},
		"ChannelSetIamPolicy":       {"eventarc.channels.setIamPolicy", "channel"},
		"ChannelTestIamPermissions": {"eventarc.channels.testIamPermissions", "channel"},
	}
	out := make(map[string]TableSpec, len(ops)+30)
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: eventarcRESTRes(spec.kind, action)}
	}
	for _, family := range []struct{ proto, listAction string }{
		{"MessageBus", "ListMessageBuses"},
		{"Enrollment", "ListEnrollments"},
		{"Pipeline", "ListPipelines"},
		{"GoogleApiSource", "ListGoogleApiSources"},
		{"ChannelConnection", "ListChannelConnections"},
	} {
		proto, listAction := family.proto, family.listAction
		for _, action := range []string{
			"Create" + proto, "Get" + proto, listAction, "Update" + proto, "Delete" + proto,
			proto + "GetIamPolicy", proto + "SetIamPolicy", proto + "TestIamPermissions",
		} {
			out[action] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "advanced Eventarc surface policy mapping is not modelled (triggers/channels/providers/operations are mapped)"}}
		}
	}
	for _, action := range []string{"ListMessageBusEnrollments", "GetGoogleChannelConfig", "UpdateGoogleChannelConfig"} {
		out[action] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "advanced Eventarc surface policy mapping is not modelled (triggers/channels/providers/operations are mapped)"}}
	}
	return out
}

func eventarcGRPCRes(env *AdapterEnv, req any, kind string) (Resource, error) {
	project := ""
	if env != nil {
		project = env.DefaultProject
	}
	for _, f := range []string{"Name", "Parent"} {
		if s := protoString(req, f); s != "" {
			if strings.HasPrefix(s, "projects/") {
				if p, l, id, ok := parseEventarcName(s, kind); ok {
					return eventarcRes(p, kind, l, id), nil
				}
			}
			if strings.HasPrefix(s, "projects/") {
				parts := strings.Split(s, "/")
				if len(parts) >= 2 {
					project = parts[1]
				}
			}
		}
	}
	return ProjectResource("eventarc", project), nil
}

func eventarcWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm, kind string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "eventarc", Permissions: []string{perm}, ResourceType: kind},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := eventarcGRPCRes(env, req, kind)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	add("/google.cloud.eventarc.v1.Eventarc/CreateTrigger", "eventarc.triggers.create", "project")
	add("/google.cloud.eventarc.v1.Eventarc/GetTrigger", "eventarc.triggers.get", "trigger")
	add("/google.cloud.eventarc.v1.Eventarc/ListTriggers", "eventarc.triggers.list", "project")
	add("/google.cloud.eventarc.v1.Eventarc/UpdateTrigger", "eventarc.triggers.update", "trigger")
	add("/google.cloud.eventarc.v1.Eventarc/DeleteTrigger", "eventarc.triggers.delete", "trigger")
	add("/google.cloud.eventarc.v1.Eventarc/CreateChannel", "eventarc.channels.create", "project")
	add("/google.cloud.eventarc.v1.Eventarc/GetChannel", "eventarc.channels.get", "channel")
	add("/google.cloud.eventarc.v1.Eventarc/ListChannels", "eventarc.channels.list", "project")
	add("/google.cloud.eventarc.v1.Eventarc/UpdateChannel", "eventarc.channels.update", "channel")
	add("/google.cloud.eventarc.v1.Eventarc/DeleteChannel", "eventarc.channels.delete", "channel")
	add("/google.cloud.eventarc.v1.Eventarc/ListProviders", "eventarc.providers.list", "project")
	add("/google.cloud.eventarc.v1.Eventarc/GetProvider", "eventarc.providers.get", "project")
	for _, method := range []string{
		"/google.cloud.eventarc.v1.Eventarc/CreateMessageBus", "/google.cloud.eventarc.v1.Eventarc/GetMessageBus",
		"/google.cloud.eventarc.v1.Eventarc/ListMessageBuses", "/google.cloud.eventarc.v1.Eventarc/UpdateMessageBus",
		"/google.cloud.eventarc.v1.Eventarc/DeleteMessageBus", "/google.cloud.eventarc.v1.Eventarc/CreatePipeline",
		"/google.cloud.eventarc.v1.Eventarc/GetPipeline", "/google.cloud.eventarc.v1.Eventarc/ListPipelines",
		"/google.cloud.eventarc.v1.Eventarc/UpdatePipeline", "/google.cloud.eventarc.v1.Eventarc/DeletePipeline",
		"/google.cloud.eventarc.v1.Eventarc/CreateEnrollment", "/google.cloud.eventarc.v1.Eventarc/GetEnrollment",
		"/google.cloud.eventarc.v1.Eventarc/ListEnrollments", "/google.cloud.eventarc.v1.Eventarc/UpdateEnrollment",
		"/google.cloud.eventarc.v1.Eventarc/DeleteEnrollment", "/google.cloud.eventarc.v1.Eventarc/CreateGoogleApiSource",
		"/google.cloud.eventarc.v1.Eventarc/GetGoogleApiSource", "/google.cloud.eventarc.v1.Eventarc/ListGoogleApiSources",
		"/google.cloud.eventarc.v1.Eventarc/UpdateGoogleApiSource", "/google.cloud.eventarc.v1.Eventarc/DeleteGoogleApiSource",
		"/google.cloud.eventarc.v1.Eventarc/CreateChannelConnection", "/google.cloud.eventarc.v1.Eventarc/GetChannelConnection",
		"/google.cloud.eventarc.v1.Eventarc/ListChannelConnections", "/google.cloud.eventarc.v1.Eventarc/DeleteChannelConnection",
		"/google.cloud.eventarc.v1.Eventarc/GetGoogleChannelConfig", "/google.cloud.eventarc.v1.Eventarc/UpdateGoogleChannelConfig",
		"/google.cloud.eventarc.v1.Eventarc/ListMessageBusEnrollments",
	} {
		methods[method] = GRPCSpec{Operation: Operation{Service: "eventarc", KnownUnmapped: true, Reason: "advanced Eventarc message bus/pipeline/enrollment surface is not implemented in the emulator"}}
	}
	a.WithGRPC(methods)
}

// ─── Cloud Functions ─────────────────────────────────────────────────────────

func functionsRes(project, location, id string) Resource {
	full := resource.ProjectPrefix + project + "/locations/" + location + "/functions/" + id
	res := PolicyResource("functions", "function", full, project, PolicyTypeFunction, location+"/"+id)
	res.Attributes["location"] = location
	return res
}

func parseFunctionsName(name, defaultProject string) (project, location, id string, ok bool) {
	parts := strings.Split(strings.TrimPrefix(strings.TrimSpace(name), "/"), "/")
	if len(parts) >= 2 && parts[0] == "projects" {
		project = parts[1]
	}
	for i := 0; i+1 < len(parts); i++ {
		if parts[i] == "locations" {
			location = parts[i+1]
		}
		if parts[i] == "functions" && i+1 < len(parts) {
			id = parts[i+1]
		}
	}
	if project == "" {
		project = defaultProject
	}
	if project == "" || location == "" || id == "" {
		return "", "", "", false
	}
	return project, location, id, true
}

func functionsRESTRes(kind string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(_ context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		project := ProjectOf(nr, env)
		if kind == "project" {
			return ProjectResource("functions", project), nil
		}
		location := StringParam(nr, "location")
		name := ResourceNameOf(nr)
		if p, l, idd, ok := parseFunctionsName(name, project); ok {
			return functionsRes(p, l, idd), nil
		}
		id := ""
		if id == "" {
			id = StringParam(nr, "function", "functionId")
			if loc := StringParam(nr, "location"); loc != "" {
				location = loc
			}
			if body := BodyMap(nr); body != nil {
				if n, _ := body["name"].(string); n != "" {
					if p, loc, i, ok := parseFunctionsName(n, project); ok {
						project, location, id = p, loc, i
					}
				}
			}
		}
		if id == "" {
			return ProjectResource("functions", project), nil
		}
		return functionsRes(project, location, id), nil
	}
}

func functionsRESTOperations() map[string]TableSpec {
	ops := map[string]struct{ perm, kind string }{
		"CreateFunction":                 {"cloudfunctions.functions.create", "project"},
		"GetFunction":                    {"cloudfunctions.functions.get", "function"},
		"ListFunctions":                  {"cloudfunctions.functions.list", "project"},
		"UpdateFunction":                 {"cloudfunctions.functions.update", "function"},
		"DeleteFunction":                 {"cloudfunctions.functions.delete", "function"},
		"ListRuntimes":                   {"cloudfunctions.runtimes.list", "project"},
		"GenerateUploadUrl":              {"cloudfunctions.functions.generateUploadUrl", "project"},
		"GenerateDownloadUrl":            {"cloudfunctions.functions.get", "function"},
		"ListLocations":                  {"cloudfunctions.locations.list", "project"},
		"GetLocation":                    {"cloudfunctions.locations.list", "project"},
		"FunctionGetIamPolicy":           {"cloudfunctions.functions.getIamPolicy", "function"},
		"FunctionSetIamPolicy":           {"cloudfunctions.functions.setIamPolicy", "function"},
		"FunctionTestIamPermissions":     {"cloudfunctions.functions.testIamPermissions", "function"},
		"GetOperation":                   {"cloudfunctions.operations.get", "project"},
		"ListOperations":                 {"cloudfunctions.operations.list", "project"},
		"WaitOperation":                  {"cloudfunctions.operations.get", "project"},
		"CancelOperation":                {"cloudfunctions.operations.get", "project"},
		"DeleteOperation":                {"cloudfunctions.operations.get", "project"},
		"SetupFunctionUpgradeConfig":     {"cloudfunctions.functions.update", "function"},
		"RedirectFunctionUpgradeTraffic": {"cloudfunctions.functions.update", "function"},
		"RollbackFunctionUpgradeTraffic": {"cloudfunctions.functions.update", "function"},
		"CommitFunctionUpgrade":          {"cloudfunctions.functions.update", "function"},
		"CommitFunctionUpgradeAsGen2":    {"cloudfunctions.functions.update", "function"},
		"AbortFunctionUpgrade":           {"cloudfunctions.functions.update", "function"},
		"DetachFunction":                 {"cloudfunctions.functions.update", "function"},
	}
	out := make(map[string]TableSpec, len(ops)+2)
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.kind}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		out[action] = TableSpec{Operation: op, Resource: functionsRESTRes(spec.kind)}
	}
	out["CallFunction"] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "Cloud Functions data-plane invocation is out of scope (GIM30)"}}
	out["InvokeTrigger"] = TableSpec{Operation: Operation{KnownUnmapped: true, Reason: "Cloud Functions trigger invocation is out of scope (GIM30)"}}
	return out
}

func functionsGRPCRes(env *AdapterEnv, req any, kind string) (Resource, error) {
	project := ""
	if env != nil {
		project = env.DefaultProject
	}
	name := ""
	for _, f := range []string{"Name", "Parent"} {
		if s := protoString(req, f); s != "" {
			name = s
			break
		}
	}
	if name == "" {
		name = protoNestedString(req, "Function", "Name")
	}
	if p, l, id, ok := parseFunctionsName(name, project); ok {
		if kind == "function" {
			return functionsRes(p, l, id), nil
		}
		return ProjectResource("functions", p), nil
	}
	if strings.HasPrefix(name, "projects/") {
		parts := strings.Split(name, "/")
		if len(parts) >= 2 {
			project = parts[1]
		}
	}
	return ProjectResource("functions", project), nil
}

func functionsWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm, kind string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "functions", Permissions: []string{perm}, ResourceType: kind},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := functionsGRPCRes(env, req, kind)
				if err != nil {
					return nil, err
				}
				return []Check{{Permission: perm, Resource: res}}, nil
			},
		}
	}
	for _, prefix := range []string{"/google.cloud.functions.v1.CloudFunctionsService/", "/google.cloud.functions.v2.FunctionService/"} {
		add(prefix+"CreateFunction", "cloudfunctions.functions.create", "project")
		add(prefix+"GetFunction", "cloudfunctions.functions.get", "function")
		add(prefix+"ListFunctions", "cloudfunctions.functions.list", "project")
		add(prefix+"UpdateFunction", "cloudfunctions.functions.update", "function")
		add(prefix+"DeleteFunction", "cloudfunctions.functions.delete", "function")
		add(prefix+"GenerateUploadUrl", "cloudfunctions.functions.generateUploadUrl", "project")
		add(prefix+"GenerateDownloadUrl", "cloudfunctions.functions.get", "function")
	}
	add("/google.cloud.functions.v2.FunctionService/ListRuntimes", "cloudfunctions.runtimes.list", "project")
	add("/google.cloud.functions.v1.CloudFunctionsService/CallFunction", "cloudfunctions.functions.invoke", "function")
	for method, verb := range map[string]string{
		"/google.cloud.functions.v1.CloudFunctionsService/GetIamPolicy":       "getIamPolicy",
		"/google.cloud.functions.v1.CloudFunctionsService/SetIamPolicy":       "setIamPolicy",
		"/google.cloud.functions.v1.CloudFunctionsService/TestIamPermissions": "testIamPermissions",
	} {
		v := verb
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "functions", Permissions: []string{"cloudfunctions.functions." + v}, ResourceType: "function", FilterPermissions: v == "testIamPermissions"},
			Resolve: func(_ context.Context, env *AdapterEnv, req any) ([]Check, error) {
				res, err := functionsGRPCRes(env, req, "function")
				if err != nil {
					return nil, err
				}
				if v == "testIamPermissions" {
					return []Check{{Resource: res}}, nil
				}
				return []Check{{Permission: "cloudfunctions.functions." + v, Resource: res}}, nil
			},
		}
	}
	a.WithGRPC(methods)
}
