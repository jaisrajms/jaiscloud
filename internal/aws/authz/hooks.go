package authz

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

func registerDefaultResourceHooks(r *Resolver) {
	r.RegisterHook("sqs", ResourceHookFunc(hookSQS))
	r.RegisterHook("sns", ResourceHookFunc(hookSNS))
	r.RegisterHook("dynamodb", ResourceHookFunc(hookDynamoDB))
	r.RegisterHook("dynamodbstreams", ResourceHookFunc(hookDynamoDB))
	r.RegisterHook("kinesis", ResourceHookFunc(hookKinesis))
	r.RegisterHook("secretsmanager", ResourceHookFunc(hookSecretsManager))
	r.RegisterHook("ssm", ResourceHookFunc(hookSSM))
	r.RegisterHook("iam", ResourceHookFunc(hookIAM))
	r.RegisterHook("kms", ResourceHookFunc(hookKMS))
	r.RegisterHook("lambda", ResourceHookFunc(hookLambda))
	r.RegisterHook("logs", ResourceHookFunc(hookLogs))
	r.RegisterHook("cloudwatch", ResourceHookFunc(hookCloudWatch))
	r.RegisterHook("monitoring", ResourceHookFunc(hookCloudWatch))
	r.RegisterHook("ecr", ResourceHookFunc(hookECR))
	r.RegisterHook("events", ResourceHookFunc(hookEvents))
	r.RegisterHook("states", ResourceHookFunc(hookStepFunctions))
	r.RegisterHook("glue", ResourceHookFunc(hookGlue))
	r.RegisterHook("ecs", ResourceHookFunc(hookECS))
	r.RegisterHook("s3", ResourceHookFunc(hookS3))
	r.RegisterHook("sts", ResourceHookFunc(hookSTS))
}

func rawParamString(m *Members, keys ...string) string {
	if m == nil {
		return ""
	}
	params := m.RawParams()
	if params == nil {
		return ""
	}
	for _, key := range keys {
		if v, ok := params[key].(string); ok && v != "" {
			return v
		}
	}
	for _, key := range keys {
		for k, v := range params {
			if strings.EqualFold(k, key) {
				if s, ok := v.(string); ok && s != "" {
					return s
				}
			}
		}
	}
	return ""
}

func rawParamStrings(m *Members, key string) []string {
	if m == nil {
		return nil
	}
	params := m.RawParams()
	if params == nil {
		return nil
	}
	for k, v := range params {
		if !strings.EqualFold(k, key) {
			continue
		}
		switch x := v.(type) {
		case string:
			if x != "" {
				return []string{x}
			}
		case []string:
			return append([]string(nil), x...)
		case []any:
			var out []string
			for _, item := range x {
				if s, ok := item.(string); ok && s != "" {
					out = append(out, s)
				}
			}
			return out
		}
	}
	return nil
}

func res(arn, typ, ns string) ResolvedResource {
	return resourceFromARN(arn, typ, ns)
}

func memberValues(ctx ResourceContext, paths ...string) []string {
	var out []string
	for _, p := range paths {
		out = append(out, ctx.Members.Values(p, locationFor(ctx.Mapping, p))...)
		out = append(out, ctx.Members.ValuesAny(p)...)
	}
	return dedupeStrings(out)
}

func memberValue(ctx ResourceContext, paths ...string) string {
	vals := memberValues(ctx, paths...)
	if len(vals) == 0 {
		return ""
	}
	return vals[0]
}

func isARN(s string) bool { return strings.HasPrefix(s, "arn:") }

// ─── IAM ──────────────────────────────────────────────────────────────────────

func hookIAM(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	_ = region
	var out []ResolvedResource
	add := func(arn, typ string) {
		if arn == "" {
			return
		}
		out = append(out, res(arn, typ, "iam"))
	}

	switch ctx.Operation {
	case "CreateOpenIDConnectProvider":
		url := rawParamString(ctx.Members, "Url")
		if url == "" {
			return nil, false
		}
		host := strings.TrimPrefix(url, "https://")
		host = strings.TrimPrefix(host, "http://")
		add(fmt.Sprintf("arn:%s:iam::%s:oidc-provider/%s", part, account, host), "oidc-provider")
		return dedupeResources(out), true
	case "CreateServiceLinkedRole":
		service := rawParamString(ctx.Members, "AWSServiceName")
		if service == "" {
			return nil, false
		}
		suffix := rawParamString(ctx.Members, "CustomSuffix")
		if ctx.IAMSLRResolver != nil {
			if arn, err := ctx.IAMSLRResolver.ResolveServiceLinkedRoleARN(ctx.Context, account, part, service, suffix); err == nil && arn != "" {
				add(arn, "role")
				return dedupeResources(out), true
			}
		}
		if suffix != "" {
			add(fmt.Sprintf("arn:%s:iam::%s:role/aws-service-role/%s/*_%s", part, account, service, suffix), "role")
		} else {
			add(fmt.Sprintf("arn:%s:iam::%s:role/aws-service-role/%s/*", part, account, service), "role")
		}
		return dedupeResources(out), true
	case "GetServiceLinkedRoleDeletionStatus":
		taskID := rawParamString(ctx.Members, "DeletionTaskId")
		if taskID == "" {
			return nil, false
		}
		if ctx.IAMDeletionResolver != nil {
			if arn, err := ctx.IAMDeletionResolver.ResolveDeletionTaskARN(ctx.Context, account, taskID); err == nil && arn != "" {
				add(arn, "role")
				return dedupeResources(out), true
			}
		}
		name := strings.TrimPrefix(taskID, "task/")
		if ctx.IAMResolver != nil && !strings.Contains(name, "/") {
			if arn, err := ctx.IAMResolver.ResolveEntityARN(ctx.Context, account, "role", name); err == nil && arn != "" {
				add(arn, "role")
				return dedupeResources(out), true
			}
		}
		if name != "" {
			add(fmt.Sprintf("arn:%s:iam::%s:role/%s", part, account, strings.TrimPrefix(name, "/")), "role")
		} else {
			add(fmt.Sprintf("arn:%s:iam::%s:role/*", part, account), "role")
		}
		return dedupeResources(out), true
	case "SimulatePrincipalPolicy":
		value := rawParamString(ctx.Members, "PolicySourceArn")
		if value == "" {
			return nil, false
		}
		if isARN(value) {
			typ := iamResourceTypeFromARN(value)
			if typ == "" {
				typ = "role"
			}
			add(value, typ)
			return dedupeResources(out), true
		}
		if ctx.IAMResolver != nil {
			for _, typ := range []string{"role", "user", "group"} {
				if arn, err := ctx.IAMResolver.ResolveEntityARN(ctx.Context, account, typ, value); err == nil && arn != "" {
					add(arn, typ)
					return dedupeResources(out), true
				}
			}
		}
		return nil, false
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}

	recognized := false
	for _, ref := range ctx.Mapping.Resources {
		switch ref.Type {
		case "role", "user", "group", "policy", "instance-profile":
		default:
			continue
		}
		recognized = true
		values := []string{}
		for _, member := range ref.Members {
			values = append(values, memberValues(ctx, member)...)
		}
		values = dedupeStrings(values)
		if len(values) == 0 {
			continue
		}
		unresolved := false
		for _, v := range values {
			if isARN(v) {
				add(v, ref.Type)
				continue
			}
			if ctx.IAMResolver != nil {
				if arn, err := ctx.IAMResolver.ResolveEntityARN(ctx.Context, account, ref.Type, v); err == nil && arn != "" {
					add(arn, ref.Type)
					continue
				}
			}
			unresolved = true
		}
		if unresolved {
			out = append(out, resolveResourceRef(ctx, ref, part, region, account)...)
		}
	}
	if len(out) > 0 {
		return dedupeResources(out), true
	}
	if recognized && ctx.IAMResolver != nil {
		return nil, false
	}
	return nil, false
}

func iamResourceTypeFromARN(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "iam" {
		return ""
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "role/"):
		return "role"
	case strings.HasPrefix(resource, "user/"):
		return "user"
	case strings.HasPrefix(resource, "group/"):
		return "group"
	case strings.HasPrefix(resource, "policy/"):
		return "policy"
	case strings.HasPrefix(resource, "instance-profile/"):
		return "instance-profile"
	}
	return ""
}

// ─── SQS ─────────────────────────────────────────────────────────────────────

func hookSQS(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	var values []string
	switch ctx.Operation {
	case "StartMessageMoveTask", "ListMessageMoveTasks":
		values = memberValues(ctx, "SourceArn", "QueueUrl", "QueueName")
	default:
		values = memberValues(ctx, "QueueUrl", "QueueName")
	}
	if len(values) == 0 && ctx.Members != nil && ctx.Request != nil {
		if path := strings.Trim(ctx.Request.Path, "/"); path != "" {
			segs := strings.Split(path, "/")
			if len(segs) >= 2 && looksLikeAccountID(segs[len(segs)-2]) {
				values = []string{segs[len(segs)-2] + "/" + segs[len(segs)-1]}
			} else if len(segs) > 0 {
				values = []string{segs[len(segs)-1]}
			}
		}
	}
	if len(values) == 0 {
		return nil, false
	}
	out := sqsResources(ctx, values)
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

func sqsResources(ctx ResourceContext, values []string) []ResolvedResource {
	part := ctx.Request.partition()
	defaultRegion, defaultAccount := ctx.Request.region(), ctx.Request.account()
	var out []ResolvedResource
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if isARN(v) {
			out = append(out, res(v, "queue", "sqs"))
			continue
		}
		name, region, account := sqsQueueRef(v, defaultRegion, defaultAccount)
		if name == "" {
			continue
		}
		if region == "" || region == "*" {
			region = defaultRegion
		}
		if account == "" || account == "*" {
			account = defaultAccount
		}
		arn := fmt.Sprintf("arn:%s:sqs:%s:%s:%s", part, region, account, name)
		out = append(out, res(arn, "queue", "sqs"))
	}
	return dedupeResources(out)
}

// sqsQueueRef parses a QueueUrl (including local path-style /<account>/<queue>
// and regional SQS hosts) into queue name, region and account. Missing parts
// fall back to the caller defaults.
func sqsQueueRef(value, defaultRegion, defaultAccount string) (name, region, account string) {
	value = strings.TrimSpace(value)
	region, account = defaultRegion, defaultAccount
	if value == "" {
		return "", region, account
	}
	if strings.Contains(value, "://") {
		if u, err := url.Parse(value); err == nil {
			host := u.Hostname()
			if host != "" {
				parts := strings.Split(host, ".")
				if len(parts) >= 2 && strings.EqualFold(parts[0], "sqs") && parts[1] != "" {
					region = parts[1]
				}
			}
			path := strings.Trim(u.Path, "/")
			if path != "" {
				segs := strings.Split(path, "/")
				if len(segs) >= 2 {
					if looksLikeAccountID(segs[len(segs)-2]) {
						account = segs[len(segs)-2]
					}
					name = segs[len(segs)-1]
					return name, region, account
				}
				name = segs[len(segs)-1]
				return name, region, account
			}
		}
	}
	if i := strings.IndexAny(value, "?#"); i >= 0 {
		value = value[:i]
	}
	value = strings.Trim(value, "/")
	segs := strings.Split(value, "/")
	if len(segs) >= 2 {
		if looksLikeAccountID(segs[len(segs)-2]) {
			account = segs[len(segs)-2]
		}
		name = segs[len(segs)-1]
		return name, region, account
	}
	return value, region, account
}

func looksLikeAccountID(value string) bool {
	if len(value) != 12 {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < '0' || value[i] > '9' {
			return false
		}
	}
	return true
}

// ─── SNS ─────────────────────────────────────────────────────────────────────

func hookSNS(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	values := memberValues(ctx, "TopicArn", "TargetArn", "ResourceArn")
	names := memberValues(ctx, "Name", "TopicName")
	var out []ResolvedResource
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	for _, v := range values {
		if isARN(v) {
			out = append(out, res(v, "topic", "sns"))
		} else if v != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:sns:%s:%s:%s", part, region, account, v), "topic", "sns"))
		}
	}
	for _, n := range names {
		if isARN(n) {
			out = append(out, res(n, "topic", "sns"))
			continue
		}
		if n != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:sns:%s:%s:%s", part, region, account, n), "topic", "sns"))
		}
	}
	// Subscription operations name a subscription ARN; IAM authorizes these on
	// the owning topic resource.
	for _, sub := range memberValues(ctx, "SubscriptionArn") {
		if topicARN, ok := snsTopicARNFromSubscription(sub); ok {
			out = append(out, res(topicARN, "topic", "sns"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

func snsTopicARNFromSubscription(sub string) (string, bool) {
	if !isARN(sub) {
		return "", false
	}
	parts := strings.SplitN(sub, ":", 6)
	if len(parts) != 6 || !strings.EqualFold(parts[2], "sns") {
		return "", false
	}
	resource := parts[5]
	if i := strings.LastIndexByte(resource, ':'); i > 0 {
		resource = resource[:i]
	}
	topic := strings.Join(parts[:5], ":") + ":" + resource
	return topic, true
}

// ─── DynamoDB / Streams ──────────────────────────────────────────────────────

func hookDynamoDB(ctx ResourceContext) ([]ResolvedResource, bool) {
	if ctx.Operation == "ListTables" {
		return []ResolvedResource{{ARN: "*", Type: "*"}}, true
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	if ctx.Operation == "GetRecords" && ctx.DynamoDBStreamResolver != nil {
		if iter := memberValue(ctx, "ShardIterator"); iter != "" {
			if streamARN, err := ctx.DynamoDBStreamResolver.ResolveStreamARNForIterator(ctx.Context, iter, account, region); err == nil && isARN(streamARN) {
				out = append(out, res(streamARN, "stream", ctx.Namespace))
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	}
	addARN := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			return
		}
		if isARN(raw) {
			typ := "table"
			resource := raw
			if p := strings.SplitN(raw, ":", 6); len(p) == 6 {
				resource = p[5]
			}
			switch {
			case strings.Contains(resource, "/stream/"):
				typ = "stream"
			case strings.Contains(resource, "/index/"):
				typ = "index"
			case strings.HasPrefix(resource, "global-table/"):
				typ = "global-table"
			case strings.HasPrefix(resource, "bulk-operation/"):
				typ = "bulk-operation"
			case strings.Contains(resource, "/backup/"):
				typ = "backup"
			case strings.Contains(resource, "/export/"):
				typ = "export"
			case strings.Contains(resource, "/import/"):
				typ = "import"
			}
			out = append(out, res(raw, typ, ctx.Namespace))
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s", part, region, account, raw), "table", ctx.Namespace))
	}
	addTableName := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if isARN(name) {
			addARN(name)
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s", part, region, account, name), "table", ctx.Namespace))
	}
	for _, v := range memberValues(ctx, "StreamArn", "StreamARN") {
		addARN(v)
	}
	tableVals := memberValues(ctx, "TableName", "TableArn", "TargetTableName", "SourceTableName", "SourceTableArn", "ResourceArn", "ResourceARN")
	for _, v := range tableVals {
		addTableName(v)
	}
	// Transaction and batch APIs may carry TableName inside entries.
	for _, name := range collectNamedStrings(ctx.Members.RawParams(), "TableName") {
		addTableName(name)
	}
	for _, v := range memberValues(ctx, "GlobalTableName") {
		if v != "" {
			if isARN(v) {
				addARN(v)
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:dynamodb::%s:global-table/%s", part, account, v), "global-table", ctx.Namespace))
			}
		}
	}
	indexNames := memberValues(ctx, "IndexName")
	if len(indexNames) > 0 && len(tableVals) > 0 {
		table := tableVals[0]
		if !isARN(table) {
			for _, index := range indexNames {
				if index == "" {
					continue
				}
				out = append(out, res(fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s/index/%s", part, region, account, table, index), "index", ctx.Namespace))
			}
		}
	}
	// BatchGetItem/BatchWriteItem address tables through RequestItems map keys.
	for _, table := range memberMapKeys(ctx, "RequestItems", "RequestItems[]") {
		addTableName(table)
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

func collectNamedStrings(v any, want string) []string {
	var out []string
	var walk func(any)
	walk = func(x any) {
		switch m := x.(type) {
		case map[string]any:
			for k, val := range m {
				if strings.EqualFold(k, want) {
					if s, ok := val.(string); ok && s != "" {
						out = append(out, s)
					}
				}
				walk(val)
			}
		case map[string]string:
			for k, val := range m {
				if strings.EqualFold(k, want) && val != "" {
					out = append(out, val)
				}
			}
		case []any:
			for _, item := range m {
				walk(item)
			}
		case []map[string]any:
			for _, item := range m {
				walk(item)
			}
		}
	}
	walk(v)
	return dedupeStrings(out)
}

func memberMapKeys(ctx ResourceContext, keys ...string) []string {
	if ctx.Members == nil {
		return nil
	}
	params := ctx.Members.RawParams()
	if params == nil {
		return nil
	}
	var out []string
	for _, key := range keys {
		for k, v := range params {
			if !strings.EqualFold(k, key) {
				continue
			}
			switch m := v.(type) {
			case map[string]any:
				for name := range m {
					if name != "" {
						out = append(out, name)
					}
				}
			case map[string]string:
				for name := range m {
					if name != "" {
						out = append(out, name)
					}
				}
			case map[string][]any:
				for name := range m {
					if name != "" {
						out = append(out, name)
					}
				}
			}
		}
	}
	return uniqueStringsSorted(out)
}

// ─── Kinesis ─────────────────────────────────────────────────────────────────

func hookKinesis(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	if ctx.Operation == "GetRecords" && ctx.KinesisStreamResolver != nil {
		if iter := memberValue(ctx, "ShardIterator"); iter != "" {
			if streamARN, err := ctx.KinesisStreamResolver.ResolveStreamARNForIterator(ctx.Context, iter, account, region); err == nil && isARN(streamARN) {
				out = append(out, res(streamARN, "stream", "kinesis"))
			}
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	}
	addARN := func(raw string) {
		raw = strings.TrimSpace(raw)
		if raw == "" || !isARN(raw) {
			return
		}
		typ := "stream"
		resource := raw
		if p := strings.SplitN(raw, ":", 6); len(p) == 6 {
			resource = p[5]
		}
		switch {
		case strings.Contains(resource, "/consumer/"):
			typ = "consumer"
		case strings.HasPrefix(resource, "queue/"):
			typ = "queue"
		case strings.HasPrefix(resource, "channel/"):
			typ = "channel"
		}
		out = append(out, res(raw, typ, "kinesis"))
	}
	for _, v := range memberValues(ctx, "StreamARN", "StreamArn", "ResourceARN", "ResourceArn", "ConsumerARN", "QueueARN", "ChannelARN") {
		addARN(v)
	}
	for _, v := range memberValues(ctx, "StreamName") {
		if isARN(v) {
			addARN(v)
		} else if v != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:kinesis:%s:%s:stream/%s", part, region, account, v), "stream", "kinesis"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// ─── Secrets Manager ─────────────────────────────────────────────────────────

func hookSecretsManager(ctx ResourceContext) ([]ResolvedResource, bool) {
	if ctx.Operation == "BatchGetSecretValue" {
		// BatchGetSecretValue is authorized on "*" as a whole; each secret it
		// reads is checked as GetSecretValue by the handler so a denied secret
		// is returned in Errors beside the readable ones.
		return nil, false
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	if ctx.Operation == "CreateSecret" {
		out := secretsManagerCreateResources(ctx, memberValues(ctx, "Name"))
		if len(out) == 0 {
			return nil, false
		}
		return out, true
	}
	values := memberValues(ctx, "SecretId")
	if len(values) == 0 {
		return nil, false
	}
	out := secretsManagerResources(ctx, values)
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// secretsManagerCreateResources maps CreateSecret names without consulting the
// secret store: the secret does not exist yet, so AWS authorizes the wildcard
// ARN shape secret:<Name>-?????? rather than resolving an existing secret.
func secretsManagerCreateResources(ctx ResourceContext, values []string) []ResolvedResource {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		out = append(out, res(fmt.Sprintf("arn:%s:secretsmanager:%s:%s:secret:%s-??????", part, region, account, v), "Secret", "secretsmanager"))
	}
	return dedupeResources(out)
}

func secretsManagerResources(ctx ResourceContext, values []string) []ResolvedResource {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if isARN(v) {
			if ctx.SecretResolver != nil {
				if arn, err := ctx.SecretResolver.ResolveSecretARN(ctx.Context, account, region, v); err == nil && isARN(arn) {
					out = append(out, res(arn, "Secret", "secretsmanager"))
					continue
				}
			}
			out = append(out, res(v, "Secret", "secretsmanager"))
			continue
		}
		if ctx.SecretResolver != nil {
			if arn, err := ctx.SecretResolver.ResolveSecretARN(ctx.Context, account, region, v); err == nil && isARN(arn) {
				out = append(out, res(arn, "Secret", "secretsmanager"))
				continue
			}
		}
		// A bare secret name still names the secret ARN, which carries a
		// 6-character random suffix in AWS/provider ARNs.
		out = append(out, res(fmt.Sprintf("arn:%s:secretsmanager:%s:%s:secret:%s-??????", part, region, account, v), "Secret", "secretsmanager"))
	}
	return dedupeResources(out)
}

// ─── SSM ─────────────────────────────────────────────────────────────────────

func hookSSM(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	hasParameter := false
	for _, rt := range ctx.Mapping.ResourceTypes {
		if rt == "parameter" {
			hasParameter = true
			break
		}
	}
	if !hasParameter {
		return nil, false
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	addParam := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		if isARN(v) {
			if idx := strings.Index(v, ":parameter/"); idx > 0 {
				prefix := v[:idx+len(":parameter/")]
				rest := stripSSMParameterSelector(v[idx+len(":parameter/"):])
				v = prefix + rest
			}
			typ := "parameter"
			resource := ""
			if p := strings.SplitN(v, ":", 6); len(p) == 6 {
				resource = p[5]
			}
			if idx := strings.IndexByte(resource, '/'); idx > 0 {
				typ = resource[:idx]
			} else if idx := strings.IndexByte(resource, ':'); idx > 0 {
				typ = resource[:idx]
			}
			if typ != "parameter" && typ != "document" && typ != "opsitem" && typ != "opsitemgroup" && typ != "maintenancewindow" && typ != "association" {
				typ = "parameter"
			}
			out = append(out, res(v, typ, "ssm"))
			return
		}
		name := stripSSMParameterSelector(v)
		out = append(out, res(fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/%s", part, region, account, strings.TrimPrefix(name, "/")), "parameter", "ssm"))
	}
	if ctx.Operation == "GetParametersByPath" {
		paths := memberValues(ctx, "Path", "Name")
		if len(paths) == 0 {
			// No path names the root collection.
			out = append(out, res(fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/*", part, region, account), "parameter", "ssm"))
		}
		for _, v := range paths {
			if v == "" {
				continue
			}
			if isARN(v) {
				out = append(out, res(v, "parameter", "ssm"))
				continue
			}
			trimmed := strings.Trim(strings.TrimPrefix(v, "/"), "/")
			if trimmed == "" {
				out = append(out, res(fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/*", part, region, account), "parameter", "ssm"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/%s/*", part, region, account, trimmed), "parameter", "ssm"))
			}
		}
	} else {
		var values []string
		switch ctx.Operation {
		case "PutResourcePolicy", "GetResourcePolicies", "DeleteResourcePolicy":
			values = memberValues(ctx, "ResourceArn", "ResourceARN", "ResourceId")
		case "AddTagsToResource", "RemoveTagsFromResource", "ListTagsForResource":
			values = memberValues(ctx, "ResourceId", "ResourceArn", "ResourceARN")
		case "GetParameters", "DeleteParameters":
			values = memberValues(ctx, "Names[]", "Names", "Name")
		default:
			values = memberValues(ctx, "Name", "Names[]")
		}
		for _, v := range values {
			addParam(v)
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

func stripSSMParameterSelector(name string) string {
	if name == "" || isARN(name) {
		return name
	}
	idx := strings.LastIndexByte(name, ':')
	if idx <= 0 || idx == len(name)-1 {
		return name
	}
	suffix := name[idx+1:]
	for i := 0; i < len(suffix); i++ {
		c := suffix[i]
		if !(c >= '0' && c <= '9') && !(c >= 'a' && c <= 'z') && !(c >= 'A' && c <= 'Z') && c != '_' && c != '-' && c != '.' {
			return name
		}
	}
	// Only strip version/label selectors for parameter references, not names
	// containing a path colon (AWS parameter names do not contain colons).
	return name[:idx]
}

// ─── KMS ─────────────────────────────────────────────────────────────────────

func hookKMS(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	hasType := func(t string) bool {
		for _, rt := range ctx.Mapping.ResourceTypes {
			if rt == t {
				return true
			}
		}
		return false
	}
	var out []ResolvedResource
	addAlias := func(v string) {
		if v == "" {
			return
		}
		if isARN(v) {
			out = append(out, res(v, "alias", "kms"))
			return
		}
		if !strings.HasPrefix(v, "alias/") {
			v = "alias/" + v
		}
		out = append(out, res(fmt.Sprintf("arn:%s:kms:%s:%s:alias/%s", part, region, account, strings.TrimPrefix(v, "alias/")), "alias", "kms"))
	}
	resolveAliasKey := func(v, region, account string) string {
		if ctx.KMSKeyResolver == nil {
			return ""
		}
		keyARN, err := ctx.KMSKeyResolver.ResolveKeyARN(ctx.Context, account, region, v)
		if err == nil && strings.Contains(keyARN, ":key/") {
			return keyARN
		}
		return ""
	}
	addKey := func(v, region, account string, aliasFallback bool) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		keyRegion, keyAccount := region, account
		aliasInput := strings.HasPrefix(v, "alias/")
		if isARN(v) {
			if strings.Contains(v, ":key/") {
				out = append(out, res(v, "key", "kms"))
				return
			}
			if strings.Contains(v, ":alias/") {
				aliasInput = true
				if parsed := strings.SplitN(v, ":", 6); len(parsed) == 6 {
					if parsed[3] != "" {
						keyRegion = parsed[3]
					}
					if parsed[4] != "" {
						keyAccount = parsed[4]
					}
				}
			}
		}
		if aliasInput {
			if resolved := resolveAliasKey(v, keyRegion, keyAccount); resolved != "" {
				out = append(out, res(resolved, "key", "kms"))
				return
			}
			if hasType("key") && aliasFallback {
				out = append(out, res(fmt.Sprintf("arn:%s:kms:%s:%s:key/*", part, keyRegion, keyAccount), "key", "kms"))
			}
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:kms:%s:%s:key/%s", part, keyRegion, keyAccount, v), "key", "kms"))
	}
	// Alias operations address the alias ARN and, for key-scoped operations,
	// the key it points at.
	for _, v := range memberValues(ctx, "AliasName") {
		addAlias(v)
		if hasType("key") && ctx.Operation != "CreateAlias" {
			if resolved := resolveAliasKey(v, region, account); resolved != "" {
				out = append(out, res(resolved, "key", "kms"))
			}
		}
	}
	for _, v := range memberValues(ctx, "KeyId", "KeyID", "TargetKeyId", "SourceKeyId", "DestinationKeyId") {
		addKey(v, region, account, true)
	}
	for _, v := range memberValues(ctx, "ResourceArn") {
		if isARN(v) {
			out = append(out, res(v, "key", "kms"))
		}
	}
	// Decrypt and ReEncrypt can name only a ciphertext blob; resolve the key
	// that encrypted it. RetireGrant can name only a GrantId/GrantToken.
	if ctx.CiphertextKeyResolver != nil {
		if (ctx.Operation == "Decrypt" || ctx.Operation == "ReEncrypt") &&
			len(memberValues(ctx, "KeyId", "KeyID", "SourceKeyId")) == 0 {
			if blob := rawParamString(ctx.Members, "CiphertextBlob"); blob != "" {
				if keyARN, err := ctx.CiphertextKeyResolver.ResolveCiphertextKeyARN(ctx.Context, account, region, blob); err == nil && strings.Contains(keyARN, ":key/") {
					out = append(out, res(keyARN, "key", "kms"))
				}
			}
		}
	}
	if ctx.Operation == "RetireGrant" && len(memberValues(ctx, "KeyId", "KeyID")) == 0 && ctx.KMSGrantKeyResolver != nil {
		grantID := rawParamString(ctx.Members, "GrantId")
		grantToken := rawParamString(ctx.Members, "GrantToken")
		if grantID != "" || grantToken != "" {
			if keyARN, err := ctx.KMSGrantKeyResolver.ResolveGrantKeyARN(ctx.Context, account, region, grantID, grantToken); err == nil && strings.Contains(keyARN, ":key/") {
				out = append(out, res(keyARN, "key", "kms"))
			}
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// kmsReEncryptActionPairs maps kms:ReEncrypt to its two distinct action/key
// pairs: kms:ReEncryptFrom on the source key and kms:ReEncryptTo on the
// destination key.
func kmsReEncryptActionPairs(ctx ResourceContext) []ActionResource {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ActionResource
	add := func(action, keyID string) {
		keyID = strings.TrimSpace(keyID)
		if keyID == "" {
			// Fail closed when the key cannot be identified from the request.
			out = append(out, ActionResource{Action: action, Resource: fmt.Sprintf("arn:%s:kms:%s:%s:key/*", part, region, account), ResourceType: "key"})
			return
		}
		arn := ""
		if isARN(keyID) && strings.Contains(keyID, ":key/") {
			arn = keyID
		} else if ctx.KMSKeyResolver != nil {
			keyRegion, keyAccount := region, account
			if isARN(keyID) {
				if parsed := strings.SplitN(keyID, ":", 6); len(parsed) == 6 {
					if parsed[3] != "" {
						keyRegion = parsed[3]
					}
					if parsed[4] != "" {
						keyAccount = parsed[4]
					}
				}
			}
			if resolved, err := ctx.KMSKeyResolver.ResolveKeyARN(ctx.Context, keyAccount, keyRegion, keyID); err == nil && strings.Contains(resolved, ":key/") {
				arn = resolved
			}
			if arn == "" && len(memberValues(ctx, "KeyId", "KeyID")) == 0 {
				// Preserve the table's fail-safe key wildcard for unresolved aliases.
				arn = fmt.Sprintf("arn:%s:kms:%s:%s:key/*", part, keyRegion, keyAccount)
			}
		}
		if arn == "" && !isARN(keyID) && !strings.HasPrefix(keyID, "alias/") {
			arn = fmt.Sprintf("arn:%s:kms:%s:%s:key/%s", part, region, account, keyID)
		}
		if arn == "" {
			// Unresolved aliases or malformed references fail closed to the
			// key wildcard rather than a bogus key/alias ARN.
			arn = fmt.Sprintf("arn:%s:kms:%s:%s:key/*", part, region, account)
		}
		out = append(out, ActionResource{Action: action, Resource: arn, ResourceType: "key"})
	}
	src := rawParamString(ctx.Members, "SourceKeyId")
	if src == "" && ctx.CiphertextKeyResolver != nil {
		if blob := rawParamString(ctx.Members, "CiphertextBlob"); blob != "" {
			if keyARN, err := ctx.CiphertextKeyResolver.ResolveCiphertextKeyARN(ctx.Context, account, region, blob); err == nil {
				src = keyARN
			}
		}
	}
	add("kms:ReEncryptFrom", src)
	add("kms:ReEncryptTo", rawParamString(ctx.Members, "DestinationKeyId"))
	return dedupeActionResources(out)
}

func dedupeActionResources(in []ActionResource) []ActionResource {
	seen := map[string]bool{}
	out := make([]ActionResource, 0, len(in))
	for _, p := range in {
		if p.Action == "" || p.Resource == "" {
			continue
		}
		key := p.Action + "|" + p.Resource
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, p)
	}
	return out
}

// ─── Lambda ──────────────────────────────────────────────────────────────────

func hookLambda(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	hasType := func(t string) bool {
		// Table resource type names include spaces (for example "code signing
		// config" and "eventSourceMapping") and variants like layerVersion.
		for _, rt := range ctx.Mapping.ResourceTypes {
			norm := strings.ReplaceAll(strings.ToLower(rt), " ", "")
			switch norm {
			case "function", "functionalias", "functionversion":
				if strings.EqualFold(t, "function") {
					return true
				}
			case "layerversion":
				if strings.EqualFold(t, "layerVersion") {
					return true
				}
			case "layer":
				if strings.EqualFold(t, "layer") {
					return true
				}
			case "eventsourcemapping":
				if strings.EqualFold(t, "eventSourceMapping") {
					return true
				}
			case "codesigningconfig":
				if strings.EqualFold(t, "codeSigningConfig") {
					return true
				}
			}
		}
		return false
	}
	// Tagging APIs address their resource by ARN in the path (or body).
	for _, key := range []string{"_resource_arn", "ResourceArn", "resourceArn", "resource"} {
		if v := rawParamString(ctx.Members, key); v != "" && isARN(v) {
			typ := lambdaResourceType(v)
			if typ == "" {
				continue
			}
			return []ResolvedResource{res(v, typ, "lambda")}, true
		}
	}
	qualifier := memberValue(ctx, "Qualifier", "VersionNumber")
	if q := rawParamString(ctx.Members, "Qualifier", "_layer_version"); q != "" && qualifier == "" {
		qualifier = q
	}
	if q := queryValue(ctx, "Qualifier"); q != "" && qualifier == "" {
		qualifier = q
	}
	var out []ResolvedResource
	// Code signing config resource accompanies PutFunctionCodeSigningConfig
	// (and operations naming CodeSigningConfigArn), beside the function.
	for _, key := range []string{"CodeSigningConfigArn", "codeSigningConfigArn"} {
		for _, v := range memberValues(ctx, key) {
			v = strings.TrimSpace(v)
			if v == "" {
				continue
			}
			if isARN(v) {
				out = append(out, res(v, "codeSigningConfig", "lambda"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:lambda:%s:%s:code-signing-config:%s", part, region, account, v), "codeSigningConfig", "lambda"))
			}
		}
		if v := rawParamString(ctx.Members, key); v != "" && isARN(v) {
			// Avoid duplicate; dedupeResources handles it.
			out = append(out, res(v, "codeSigningConfig", "lambda"))
		}
	}

	if hasType("eventSourceMapping") || ctx.Operation == "GetEventSourceMapping" ||
		ctx.Operation == "UpdateEventSourceMapping" || ctx.Operation == "DeleteEventSourceMapping" {
		uuid := rawParamString(ctx.Members, "_esm_uuid", "UUID", "Uuid")
		if uuid == "" {
			if vals := memberValues(ctx, "UUID"); len(vals) > 0 {
				uuid = vals[0]
			}
		}
		if uuid != "" {
			if isARN(uuid) {
				out = append(out, res(uuid, "eventSourceMapping", "lambda"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:lambda:%s:%s:event-source-mapping:%s", part, region, account, uuid), "eventSourceMapping", "lambda"))
			}
		}
	}

	if hasType("function") || len(ctx.Mapping.ResourceTypes) == 0 {
		values := memberValues(ctx, "FunctionName")
		if len(values) == 0 {
			if v := rawParamString(ctx.Members, "_function_name"); v != "" {
				values = []string{v}
			}
		}
		if len(values) == 0 {
			for _, p := range []string{"_resource_arn", "FunctionArn", "ResourceArn"} {
				if v := rawParamString(ctx.Members, p); v != "" && isARN(v) {
					values = []string{v}
				}
				if len(values) > 0 {
					break
				}
			}
		}
		for _, v := range values {
			if arn := lambdaFunctionARN(v, part, region, account, qualifier); arn != "" {
				out = append(out, res(arn, "function", "lambda"))
			}
		}
	}
	if hasType("layer") || hasType("layerVersion") {
		values := memberValues(ctx, "LayerName")
		if len(values) == 0 {
			if v := rawParamString(ctx.Members, "_layer_name"); v != "" {
				values = []string{v}
			}
		}
		version := memberValue(ctx, "VersionNumber")
		if version == "" {
			version = rawParamString(ctx.Members, "_layer_version")
		}
		if version == "" {
			version = queryValue(ctx, "Qualifier")
		}
		version = normalizeLayerVersion(version)
		for _, v := range values {
			if v == "" {
				continue
			}
			if isARN(v) {
				if hasType("layerVersion") && version != "" && !strings.HasSuffix(v, ":"+version) && !strings.Contains(v, ":layer:") {
					v = v + ":" + version
				}
				typ := "layer"
				if hasType("layerVersion") || strings.Contains(v, ":layer:") {
					typ = "layerVersion"
				}
				out = append(out, res(v, typ, "lambda"))
				continue
			}
			if hasType("layerVersion") {
				if version == "" {
					version = "*"
				}
				out = append(out, res(fmt.Sprintf("arn:%s:lambda:%s:%s:layer:%s:%s", part, region, account, v, version), "layerVersion", "lambda"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:lambda:%s:%s:layer:%s", part, region, account, v), "layer", "lambda"))
			}
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

func lambdaCompanionLayerARNs(ctx ResourceContext) []string {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	values := memberValues(ctx, "Layers[]", "Layers")
	var out []string
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if isARN(v) {
			out = append(out, normalizeLambdaLayerARNVersion(v))
			continue
		}
		// Accept layer:name:version or name:version references defensively.
		rest := v
		if strings.HasPrefix(rest, "layer:") {
			rest = strings.TrimPrefix(rest, "layer:")
		}
		if strings.Contains(rest, ":") {
			parts := strings.SplitN(rest, ":", 2)
			rest = parts[0] + ":" + normalizeLayerVersion(parts[1])
			out = append(out, fmt.Sprintf("arn:%s:lambda:%s:%s:layer:%s", part, region, account, rest))
		}
	}
	return dedupeStrings(out)
}

func normalizeLambdaLayerARNVersion(arn string) string {
	idx := strings.LastIndex(arn, ":layer:")
	if idx < 0 {
		if idx = strings.LastIndex(arn, ":function:layer:"); idx < 0 {
			return arn
		}
	}
	head, version := arn[:idx], arn[idx+1:]
	// Keep the "layer:" prefix in head and normalize only the trailing number.
	colon := strings.LastIndex(version, ":")
	if colon < 0 {
		return arn
	}
	prefix, num := version[:colon+1], version[colon+1:]
	normalized := normalizeLayerVersion(num)
	if normalized == num {
		return arn
	}
	return head + ":" + prefix + normalized
}

func normalizeLayerVersion(version string) string {
	version = strings.TrimSpace(version)
	if version == "" || version == "*" {
		return version
	}
	if n, err := strconv.ParseInt(version, 10, 64); err == nil && n >= 0 {
		return strconv.FormatInt(n, 10)
	}
	return version
}

func lambdaResourceType(arn string) string {
	if !isARN(arn) {
		return ""
	}
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "lambda" {
		return ""
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "function:"):
		if strings.HasPrefix(resource, "function:layer:") {
			return "layerVersion"
		}
		return "function"
	case strings.HasPrefix(resource, "layer:"):
		if strings.Count(resource, ":") >= 2 {
			return "layerVersion"
		}
		return "layer"
	case strings.HasPrefix(resource, "event-source-mapping:"):
		return "eventSourceMapping"
	case strings.HasPrefix(resource, "code-signing-config:"), strings.HasPrefix(resource, "code-signing-config/"):
		return "codeSigningConfig"
	}
	return ""
}

func queryValue(ctx ResourceContext, key string) string {
	if ctx.Members == nil {
		return ""
	}
	q := ctx.Members.RawQuery()
	if q == nil {
		return ""
	}
	for k, vs := range q {
		if strings.EqualFold(k, key) && len(vs) > 0 {
			return vs[0]
		}
	}
	return ""
}

func lambdaFunctionARN(value, partition, region, account, qualifier string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "arn:") {
		arn := value
		if qualifier != "" && qualifier != "$LATEST" {
			if idx := strings.Index(arn, ":function:"); idx >= 0 {
				rest := arn[idx+len(":function:"):]
				if !strings.Contains(rest, ":") {
					arn += ":" + qualifier
				}
			}
		}
		return arn
	}
	if strings.Contains(value, ":function:") {
		arn := fmt.Sprintf("arn:%s:lambda:%s:%s", partition, region, value)
		if qualifier != "" && qualifier != "$LATEST" {
			if idx := strings.Index(arn, ":function:"); idx >= 0 {
				rest := arn[idx+len(":function:"):]
				if !strings.Contains(rest, ":") {
					arn += ":" + qualifier
				}
			}
		}
		return arn
	}
	if strings.HasPrefix(value, "function:") {
		arn := fmt.Sprintf("arn:%s:lambda:%s:%s:%s", partition, region, account, value)
		if qualifier != "" && qualifier != "$LATEST" && strings.Count(arn[strings.Index(arn, ":function:"):], ":") == 1 {
			arn += ":" + qualifier
		}
		return arn
	}
	name := value
	inlineQualifier := ""
	if i := strings.IndexByte(name, ':'); i > 0 {
		inlineQualifier = name[i+1:]
		name = name[:i]
	}
	if qualifier == "" {
		qualifier = inlineQualifier
	}
	arn := fmt.Sprintf("arn:%s:lambda:%s:%s:function:%s", partition, region, account, name)
	if qualifier != "" && qualifier != "$LATEST" {
		arn += ":" + qualifier
	}
	return arn
}

func eventBridgeEntries(ctx ResourceContext) []string {
	if ctx.Members == nil {
		return nil
	}
	params := ctx.Members.RawParams()
	if params == nil {
		return nil
	}
	raw, ok := params["Entries"]
	if !ok {
		return nil
	}
	var buses []string
	appendEntry := func(v any) {
		if m, ok := v.(map[string]any); ok {
			for k, val := range m {
				if strings.EqualFold(k, "EventBusName") {
					if s, ok := val.(string); ok && s != "" {
						buses = append(buses, s)
					}
				}
			}
		}
	}
	switch entries := raw.(type) {
	case []any:
		for _, e := range entries {
			before := len(buses)
			appendEntry(e)
			if len(buses) == before {
				buses = append(buses, "")
			}
		}
	case []map[string]any:
		for _, e := range entries {
			before := len(buses)
			appendEntry(e)
			if len(buses) == before {
				buses = append(buses, "")
			}
		}
	}
	return buses
}

// ─── ECR ─────────────────────────────────────────────────────────────────────

func hookECR(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	values := memberValues(ctx, "repositoryName", "RepositoryName")
	if len(values) == 0 {
		return nil, false
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	if rid := rawParamString(ctx.Members, "registryId", "RegistryId"); len(rid) == 12 {
		account = rid
	}
	var out []ResolvedResource
	for _, v := range values {
		if isARN(v) {
			out = append(out, res(v, "repository", "ecr"))
		} else if v != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:ecr:%s:%s:repository/%s", part, region, account, v), "repository", "ecr"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// ─── EventBridge ─────────────────────────────────────────────────────────────

func hookEvents(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	addBusFor := func(v, reg, acct string) {
		v = strings.TrimSpace(v)
		if v == "" || strings.EqualFold(v, "default") {
			v = "default"
		}
		if isARN(v) {
			out = append(out, res(v, "event-bus", "events"))
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:event-bus/%s", part, reg, acct, v), "event-bus", "events"))
	}
	if ctx.Operation == "PutPermission" || ctx.Operation == "RemovePermission" {
		bus := memberValue(ctx, "EventBusName")
		if bus == "" {
			bus = rawParamString(ctx.Members, "EventBusName")
		}
		addBusFor(bus, region, account)
		return dedupeResources(out), true
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	_ = region
	_ = account
	// Tagging APIs address resources by ARN.
	for _, key := range []string{"ResourceARN", "ResourceArn", "resourceArn", "_resource_arn"} {
		if v := rawParamString(ctx.Members, key); v != "" && isARN(v) {
			return []ResolvedResource{res(v, eventBridgeResourceType(v), "events")}, true
		}
	}
	hasType := func(t string) bool {
		for _, rt := range ctx.Mapping.ResourceTypes {
			if rt == t {
				return true
			}
		}
		return false
	}
	if ctx.Operation == "PutEvents" {
		entries := eventBridgeEntries(ctx)
		if len(entries) == 0 {
			addBusFor("", region, account)
		} else {
			for _, e := range entries {
				if isARN(e) {
					addBusFor(e, region, account)
					continue
				}
				addBusFor(e, region, account)
			}
		}
		return dedupeResources(out), true
	}
	if hasType("rule-on-custom-event-bus") || hasType("rule-on-default-event-bus") {
		ruleNames := memberValues(ctx, "Name", "Rule", "RuleName")
		if len(ruleNames) == 0 {
			return nil, false
		}
		bus := memberValue(ctx, "EventBusName")
		if bus == "" {
			bus = rawParamString(ctx.Members, "EventBusName")
		}
		busRegion, busAccount := region, account
		var busName string
		if bus != "" {
			if isARN(bus) {
				if parsed := strings.SplitN(bus, ":", 6); len(parsed) == 6 {
					if parsed[3] != "" {
						busRegion = parsed[3]
					}
					if parsed[4] != "" {
						busAccount = parsed[4]
					}
					busName = parsed[5]
					if strings.HasPrefix(busName, "event-bus/") {
						busName = strings.TrimPrefix(busName, "event-bus/")
					}
					if busName == "default" {
						busName = ""
					}
				}
			} else if strings.EqualFold(bus, "default") {
				busName = ""
			} else {
				busName = bus
			}
		}
		for _, rule := range ruleNames {
			if rule == "" {
				continue
			}
			if isARN(rule) {
				typ := eventBridgeResourceType(rule)
				if typ != "rule-on-custom-event-bus" && typ != "rule-on-default-event-bus" {
					typ = "rule-on-default-event-bus"
				}
				out = append(out, res(rule, typ, "events"))
				continue
			}
			if busName != "" {
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:rule/%s/%s", part, busRegion, busAccount, busName, rule), "rule-on-custom-event-bus", "events"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:rule/%s", part, busRegion, busAccount, rule), "rule-on-default-event-bus", "events"))
			}
		}
		return dedupeResources(out), true
	}
	replayOp := ctx.Operation == "StartReplay" || ctx.Operation == "DescribeReplay" ||
		ctx.Operation == "CancelReplay" || ctx.Operation == "ListReplays"
	if !replayOp && (ctx.Operation == "CreateArchive" || ctx.Operation == "DescribeArchive" ||
		ctx.Operation == "DeleteArchive" || ctx.Operation == "UpdateArchive" || hasType("archive")) {
		if name := memberValue(ctx, "ArchiveName"); name != "" {
			if isARN(name) {
				out = append(out, res(name, "archive", "events"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:archive/%s", part, region, account, name), "archive", "events"))
			}
		}
		if src := memberValue(ctx, "EventSourceArn"); isARN(src) {
			out = append(out, res(src, "event-bus", "events"))
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
	}
	if replayOp || hasType("replay") {
		if name := memberValue(ctx, "ReplayName", "Name"); name != "" {
			if isARN(name) {
				out = append(out, res(name, "replay", "events"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:replay/%s", part, region, account, name), "replay", "events"))
			}
		}
		if src := memberValue(ctx, "EventSourceArn"); isARN(src) {
			typ := eventBridgeResourceType(src)
			if typ == "" {
				typ = "archive"
			}
			out = append(out, res(src, typ, "events"))
		}
		dst := memberValue(ctx, "DestinationArn", "Destination.Arn", "Destination.Arn[]")
		if dst == "" {
			if raw := rawParamString(ctx.Members, "Destination"); raw != "" && isARN(raw) {
				dst = raw
			}
		}
		if dst == "" && ctx.Members != nil && ctx.Members.RawParams() != nil {
			if dm, ok := ctx.Members.RawParams()["Destination"].(map[string]any); ok {
				for k, v := range dm {
					if strings.EqualFold(k, "Arn") {
						if s, ok := v.(string); ok {
							dst = s
						}
					}
				}
			}
		}
		if isARN(dst) {
			out = append(out, res(dst, "event-bus", "events"))
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
	}
	if hasType("event-bus") || ctx.Operation == "DescribeEventBus" || ctx.Operation == "DeleteEventBus" {
		busNames := memberValues(ctx, "EventBusName", "Name")
		if len(busNames) == 0 && (ctx.Operation == "DescribeEventBus" || ctx.Operation == "DeleteEventBus") {
			addBusFor("default", region, account)
			return dedupeResources(out), true
		}
		if len(busNames) == 0 {
			return nil, false
		}
		for _, b := range busNames {
			addBusFor(b, region, account)
		}
		return dedupeResources(out), true
	}
	if hasType("connection") || hasType("api-destination") || hasType("endpoint") {
		if name := memberValue(ctx, "Name"); name != "" {
			typ := "connection"
			prefix := "connection"
			switch {
			case hasType("api-destination"):
				typ, prefix = "api-destination", "api-destination"
			case hasType("endpoint"):
				typ, prefix = "endpoint", "endpoint"
			}
			if isARN(name) {
				out = append(out, res(name, typ, "events"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:%s/%s", part, region, account, prefix, name), typ, "events"))
			}
		}
		if conn := memberValue(ctx, "ConnectionArn"); isARN(conn) && hasType("connection") {
			out = append(out, res(conn, "connection", "events"))
		}
		if len(out) > 0 {
			return dedupeResources(out), true
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

func eventBridgeResourceType(arn string) string {
	if !isARN(arn) {
		return ""
	}
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "events" {
		return ""
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "event-bus/"):
		return "event-bus"
	case strings.HasPrefix(resource, "rule/"):
		if strings.Count(strings.TrimPrefix(resource, "rule/"), "/") >= 1 {
			return "rule-on-custom-event-bus"
		}
		return "rule-on-default-event-bus"
	case strings.HasPrefix(resource, "archive/"):
		return "archive"
	case strings.HasPrefix(resource, "replay/"):
		return "replay"
	case strings.HasPrefix(resource, "connection/"):
		return "connection"
	case strings.HasPrefix(resource, "api-destination/"):
		return "api-destination"
	case strings.HasPrefix(resource, "endpoint/"):
		return "endpoint"
	}
	return "events"
}

// ─── Step Functions ──────────────────────────────────────────────────────────

func hookStepFunctions(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	if ctx.StepFunctionsTokenResolver != nil {
		switch ctx.Operation {
		case "SendTaskSuccess", "SendTaskFailure", "SendTaskHeartbeat":
			token := rawParamString(ctx.Members, "taskToken", "TaskToken")
			if token == "" {
				token = memberValue(ctx, "taskToken")
			}
			if token != "" {
				if smARN, err := ctx.StepFunctionsTokenResolver.ResolveTaskTokenARN(token); err == nil && isARN(smARN) {
					return []ResolvedResource{res(smARN, "statemachine", "states")}, true
				}
			}
			return nil, true
		}
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	add := func(arn, typ string) {
		if !isARN(arn) {
			return
		}
		if typ == "statemachine" || typ == "execution" || strings.HasPrefix(arn, "arn:") && strings.Contains(arn, ":stateMachine:") {
			arn = normalizeStepFunctionsARN(arn)
		}
		out = append(out, res(arn, typ, "states"))
	}
	for _, p := range []string{"stateMachineArn", "executionArn", "activityArn", "mapRunArn", "stateMachineVersionArn", "stateMachineAliasArn", "resourceArn", "resourceARN", "arn"} {
		for _, v := range memberValues(ctx, p) {
			if !isARN(v) {
				continue
			}
			typ := "statemachine"
			switch p {
			case "executionArn":
				typ = "execution"
				if strings.Contains(v, ":express:") {
					typ = "express"
				}
			case "activityArn":
				typ = "activity"
			case "mapRunArn":
				typ = "maprun"
			case "stateMachineVersionArn", "stateMachineAliasArn":
				typ = "statemachine"
			case "resourceArn", "resourceARN":
				typ = stepFunctionsResourceType(v)
			case "arn":
				typ = stepFunctionsResourceType(v)
			}
			add(v, typ)
		}
	}
	// CreateStateMachineAlias addresses the state machine its routing
	// configuration versions belong to.
	if ctx.Operation == "CreateStateMachineAlias" {
		for _, v := range memberValues(ctx, "routingConfiguration[].stateMachineVersionArn") {
			if isARN(v) {
				add(v, "statemachine")
			}
		}
	}
	name := memberValue(ctx, "name")
	if name != "" && !strings.HasPrefix(name, "arn:") {
		switch ctx.Operation {
		case "CreateStateMachine":
			out = append(out, res(fmt.Sprintf("arn:%s:states:%s:%s:stateMachine:%s", part, region, account, name), "statemachine", "states"))
		case "CreateActivity":
			out = append(out, res(fmt.Sprintf("arn:%s:states:%s:%s:activity:%s", part, region, account, name), "activity", "states"))
		case "CreateStateMachineAlias":
			// handled from the routing configuration above
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

func normalizeStepFunctionsARN(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 {
		return arn
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "stateMachine:"):
		rest := strings.TrimPrefix(resource, "stateMachine:")
		if i := strings.IndexByte(rest, ':'); i > 0 {
			rest = rest[:i]
		}
		if rest != "" {
			parts[5] = "stateMachine:" + rest
			return strings.Join(parts, ":")
		}
	}
	return arn
}

func stepFunctionsResourceType(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "states" {
		return "statemachine"
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "activity:"):
		return "activity"
	case strings.HasPrefix(resource, "execution:"):
		return "execution"
	case strings.HasPrefix(resource, "express:"):
		return "express"
	case strings.HasPrefix(resource, "mapRun:"):
		return "maprun"
	case strings.HasPrefix(resource, "stateMachine:"):
		return "statemachine"
	}
	return "statemachine"
}

// ─── CloudWatch Logs ─────────────────────────────────────────────────────────

func hookLogs(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	// ARN-based tagging APIs carry the resource ARN in resourceArn.
	for _, key := range []string{"resourceArn", "ResourceArn", "resourceARN"} {
		if v := rawParamString(ctx.Members, key); v != "" && isARN(v) {
			return []ResolvedResource{res(v, logsResourceType(v), "logs")}, true
		}
	}
	hasType := func(t string) bool {
		for _, rt := range ctx.Mapping.ResourceTypes {
			if rt == t {
				return true
			}
		}
		return false
	}
	var out []ResolvedResource
	for _, v := range memberValues(ctx, "destinationArn", "DestinationArn") {
		if isARN(v) {
			out = append(out, res(v, logsResourceType(v), "logs"))
		}
	}
	for _, key := range []string{"destinationArn", "DestinationArn"} {
		if v := rawParamString(ctx.Members, key); v != "" && isARN(v) && len(out) == 0 {
			out = append(out, res(v, logsResourceType(v), "logs"))
		}
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		if len(out) > 0 {
			return dedupeResources(out), true
		}
		return nil, true
	}
	addGroup := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		if isARN(v) {
			out = append(out, res(v, "log-group", "logs"))
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:logs:%s:%s:log-group:%s", part, region, account, v), "log-group", "logs"))
	}
	groupValues := memberValues(ctx, "logGroupName", "logGroupIdentifier", "logGroupNames[]", "logGroupIdentifiers[]")
	streamValues := memberValues(ctx, "logStreamName")
	if hasType("log-stream") || ctx.Operation == "GetLogEvents" || ctx.Operation == "PutLogEvents" ||
		ctx.Operation == "CreateLogStream" || ctx.Operation == "DeleteLogStream" {
		if len(groupValues) > 0 && len(streamValues) > 0 {
			for _, g := range groupValues {
				for _, s := range streamValues {
					if isARN(g) {
						out = append(out, res(strings.TrimSuffix(g, ":*")+":log-stream:"+s, "log-stream", "logs"))
					} else {
						out = append(out, res(fmt.Sprintf("arn:%s:logs:%s:%s:log-group:%s:log-stream:%s", part, region, account, g, s), "log-stream", "logs"))
					}
				}
			}
			return dedupeResources(out), true
		}
		return nil, false
	}
	for _, g := range groupValues {
		addGroup(g)
	}
	if len(out) > 0 {
		return dedupeResources(out), true
	}
	// Delivery/destination/query resources not otherwise modelled by the
	// log-group/log-stream hook fall back to the generic table resolver.
	return nil, false
}

func logsResourceType(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "logs" {
		return "destination"
	}
	switch {
	case strings.HasPrefix(parts[5], "log-group:"):
		if strings.Contains(parts[5], ":log-stream:") {
			return "log-stream"
		}
		return "log-group"
	case strings.HasPrefix(parts[5], "destination:"):
		return "destination"
	case strings.HasPrefix(parts[5], "delivery-source:"):
		return "delivery-source"
	case strings.HasPrefix(parts[5], "delivery-destination:"):
		return "delivery-destination"
	case strings.HasPrefix(parts[5], "delivery:"):
		return "delivery"
	case strings.HasPrefix(parts[5], "anomaly-detector:"):
		return "anomaly-detector"
	case strings.HasPrefix(parts[5], "lookup-table:"):
		return "lookup-table"
	}
	return "log-group"
}

// ─── CloudWatch ──────────────────────────────────────────────────────────────

func hookCloudWatch(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	for _, key := range []string{"ResourceARN", "ResourceArn", "resourceArn"} {
		if v := rawParamString(ctx.Members, key); v != "" && isARN(v) {
			return []ResolvedResource{res(v, cloudWatchResourceType(v), "cloudwatch")}, true
		}
	}
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	var out []ResolvedResource
	addAlarm := func(name string) {
		name = strings.TrimSpace(name)
		if name == "" {
			return
		}
		if isARN(name) {
			out = append(out, res(name, "alarm", "cloudwatch"))
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:cloudwatch:%s:%s:alarm:%s", part, region, account, name), "alarm", "cloudwatch"))
	}
	for _, v := range memberValues(ctx, "AlarmName", "AlarmNames[]", "AlarmNames") {
		addAlarm(v)
	}
	for _, v := range memberValues(ctx, "DashboardName", "DashboardNames[]", "DashboardNames") {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if isARN(v) {
			out = append(out, res(v, "dashboard", "cloudwatch"))
		} else {
			out = append(out, res(fmt.Sprintf("arn:%s:cloudwatch::%s:dashboard/%s", part, account, v), "dashboard", "cloudwatch"))
		}
	}
	for _, v := range memberValues(ctx, "Name", "Names[]", "Names") {
		if len(ctx.Mapping.ResourceTypes) == 1 && ctx.Mapping.ResourceTypes[0] == "metric-stream" {
			v = strings.TrimSpace(v)
			if v == "" {
				continue
			}
			if isARN(v) {
				out = append(out, res(v, "metric-stream", "cloudwatch"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:cloudwatch:%s:%s:metric-stream/%s", part, region, account, v), "metric-stream", "cloudwatch"))
			}
		}
	}
	if len(out) > 0 {
		return dedupeResources(out), true
	}
	return nil, false
}

func cloudWatchResourceType(arn string) string {
	parts := strings.SplitN(arn, ":", 6)
	if len(parts) != 6 || parts[2] != "cloudwatch" {
		return "alarm"
	}
	resource := parts[5]
	switch {
	case strings.HasPrefix(resource, "alarm:"):
		return "alarm"
	case strings.HasPrefix(resource, "dashboard/"):
		return "dashboard"
	case strings.HasPrefix(resource, "metric-stream/"):
		return "metric-stream"
	}
	return "alarm"
}

// ─── Glue ────────────────────────────────────────────────────────────────────

func hookGlue(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	catalogAccount := account
	if catalogID := strings.TrimSpace(memberValue(ctx, "CatalogId")); catalogID != "" {
		if isARN(catalogID) {
			if parsed := strings.SplitN(catalogID, ":", 6); len(parsed) == 6 && parsed[4] != "" {
				catalogAccount = parsed[4]
			}
		} else if looksLikeAccountID(catalogID) {
			catalogAccount = catalogID
		}
	}
	var out []ResolvedResource
	hasType := func(t string) bool {
		for _, rt := range ctx.Mapping.ResourceTypes {
			if rt == t {
				return true
			}
		}
		return false
	}
	// Glue's catalog ARN is always arn:<partition>:glue:<region>:<catalogAccount>:catalog;
	// database/table resources live under that catalog account.
	if hasType("rootcatalog") || hasType("catalog") || hasType("database") || hasType("table") {
		catalogARN := fmt.Sprintf("arn:%s:glue:%s:%s:catalog", part, region, catalogAccount)
		typ := "catalog"
		if hasType("rootcatalog") {
			typ = "rootcatalog"
		}
		if hasType("rootcatalog") || hasType("catalog") {
			out = append(out, res(catalogARN, typ, "glue"))
		}
	}
	dbName := memberValue(ctx, "DatabaseName")
	if dbName == "" && ctx.Operation == "CreateDatabase" {
		dbName = memberValue(ctx, "DatabaseInput.Name")
	}
	if hasType("database") && dbName != "" {
		out = append(out, res(fmt.Sprintf("arn:%s:glue:%s:%s:database/%s", part, region, catalogAccount, dbName), "database", "glue"))
	}
	if hasType("table") {
		tableName := memberValue(ctx, "TableName")
		if tableName == "" {
			// CreateTable/UpdateTable carry the table name inside TableInput.
			tableName = memberValue(ctx, "TableInput.Name")
		}
		if tableName == "" {
			tableName = memberValue(ctx, "Name")
		}
		if dbName != "" && tableName != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:glue:%s:%s:table/%s/%s", part, region, catalogAccount, dbName, tableName), "table", "glue"))
		}
	}
	if hasType("job") {
		jobName := memberValue(ctx, "JobName")
		if jobName == "" {
			jobName = memberValue(ctx, "Name")
		}
		if jobName != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:glue:%s:%s:job/%s", part, region, account, jobName), "job", "glue"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// ─── ECS ─────────────────────────────────────────────────────────────────────

func hookECS(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	hasType := func(t string) bool {
		for _, rt := range ctx.Mapping.ResourceTypes {
			if rt == t {
				return true
			}
		}
		return false
	}
	if hasType("task-definition") {
		if ctx.Operation == "RegisterTaskDefinition" {
			family := memberValue(ctx, "family")
			if family != "" {
				out = append(out, res(fmt.Sprintf("arn:%s:ecs:%s:%s:task-definition/%s:*", part, region, account, family), "task-definition", "ecs"))
			}
		} else {
			for _, td := range memberValues(ctx, "taskDefinition", "taskDefinitionArn") {
				if td == "" {
					continue
				}
				if isARN(td) {
					out = append(out, res(td, "task-definition", "ecs"))
					continue
				}
				family := td
				rev := "*"
				if i := strings.LastIndexByte(td, ':'); i > 0 {
					family = td[:i]
					rev = td[i+1:]
				}
				out = append(out, res(fmt.Sprintf("arn:%s:ecs:%s:%s:task-definition/%s:%s", part, region, account, family, rev), "task-definition", "ecs"))
			}
		}
	}
	if hasType("service") {
		cluster := memberValue(ctx, "cluster")
		service := memberValue(ctx, "serviceName")
		if cluster != "" && service != "" {
			if isARN(cluster) {
				if idx := strings.LastIndex(cluster, "/"); idx >= 0 {
					cluster = cluster[idx+1:]
				}
			}
			out = append(out, res(fmt.Sprintf("arn:%s:ecs:%s:%s:service/%s/%s", part, region, account, cluster, service), "service", "ecs"))
		} else if service != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:ecs:%s:%s:service/default/%s", part, region, account, service), "service", "ecs"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// ─── S3 / S3 Control ─────────────────────────────────────────────────────────

func hookS3(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	bucket := rawParamString(ctx.Members, "_bucket")
	key := rawParamString(ctx.Members, "_key")
	pathParams := ctx.Members.PathParams()
	if bucket == "" {
		bucket = pathParams["bucket"]
	}
	if key == "" {
		key = pathParams["key"]
	}
	isControl := strings.HasPrefix(ctx.Request.Path, "/v20180820/") || bucket == "v20180820" ||
		(ctx.MatchedRoute != nil && ctx.MatchedRoute.Model == "s3control")
	if isControl {
		return hookS3Control(ctx, part, region, pathParams)
	}
	if bucket == "" && ctx.Request.Path != "" {
		trimmed := strings.TrimPrefix(ctx.Request.Path, "/")
		if trimmed != "" {
			if i := strings.IndexByte(trimmed, '/'); i >= 0 {
				bucket, key = trimmed[:i], trimmed[i+1:]
			} else {
				bucket = trimmed
			}
		}
	}
	if bucket == "" {
		return nil, false
	}
	if ctx.Operation == "DeleteObjects" {
		if keys := s3DeleteObjectKeys(ctx); len(keys) > 0 {
			out := make([]ResolvedResource, 0, len(keys))
			for _, k := range keys {
				out = append(out, res(fmt.Sprintf("arn:%s:s3:::%s/%s", part, bucket, k), "object", "s3"))
			}
			return dedupeResources(out), true
		}
	}
	if key != "" {
		arn := fmt.Sprintf("arn:%s:s3:::%s/%s", part, bucket, key)
		return []ResolvedResource{res(arn, "object", "s3")}, true
	}
	arn := fmt.Sprintf("arn:%s:s3:::%s", part, bucket)
	return []ResolvedResource{res(arn, "bucket", "s3")}, true
}

func hookS3Control(ctx ResourceContext, part, region string, pathParams map[string]string) ([]ResolvedResource, bool) {
	path := strings.TrimPrefix(ctx.Request.Path, "/")
	if strings.HasPrefix(path, "v20180820/") {
		path = strings.TrimPrefix(path, "v20180820/")
	}
	// Strip trailing path components that are subresources.
	segs := strings.Split(strings.Trim(path, "/"), "/")
	if len(segs) == 0 || segs[0] == "" {
		return nil, false
	}
	accountID := ctx.Request.account()
	if h := ctx.Members.RawHeaders(); h != nil {
		if v := strings.TrimSpace(h.Get("x-amz-account-id")); len(v) == 12 {
			accountID = v
		}
	}
	name := ""
	if len(segs) > 1 {
		name = segs[1]
	}
	if name == "" {
		name = pathParams["name"]
	}
	switch segs[0] {
	case "accesspoint":
		if name == "" {
			return nil, false
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:s3:%s:%s:accesspoint/%s", part, region, accountID, name), "accesspoint", "s3")}, true
	case "accesspointforobjectlambda":
		if name == "" {
			return nil, false
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:s3-object-lambda:%s:%s:accesspoint/%s", part, region, accountID, name), "objectlambdaaccesspoint", "s3")}, true
	case "bucket":
		if name == "" {
			return nil, false
		}
		return []ResolvedResource{res(fmt.Sprintf("arn:%s:s3:::%s", part, name), "bucket", "s3")}, true
	case "jobs":
		if len(segs) > 1 && segs[1] != "" && segs[1] != "tagging" {
			return []ResolvedResource{res(fmt.Sprintf("arn:%s:s3:%s:%s:job/%s", part, region, accountID, segs[1]), "job", "s3")}, true
		}
	case "tags":
		if len(segs) > 1 {
			rawARN := strings.Join(segs[1:], "/")
			if decoded, err := url.PathUnescape(rawARN); err == nil {
				rawARN = decoded
			}
			if isARN(rawARN) {
				return []ResolvedResource{res(rawARN, "resource", "s3")}, true
			}
		}
	case "configuration", "storagelens", "storagelensgroup", "async-requests", "mrap":
		// Not among the core services; let the table-driven resolver handle
		// these when it can derive a resource.
	}
	return nil, false
}

// ─── STS ─────────────────────────────────────────────────────────────────────

func hookSTS(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part := ctx.Request.partition()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, role := range memberValues(ctx, "RoleArn") {
		if isARN(role) {
			out = append(out, res(role, "role", "iam"))
		}
	}
	for _, name := range memberValues(ctx, "Name", "FederatedUserName") {
		if name == "" {
			continue
		}
		if isARN(name) {
			out = append(out, res(name, "federated-user", "sts"))
			continue
		}
		out = append(out, res(fmt.Sprintf("arn:%s:sts::%s:federated-user/%s", part, account, name), "federated-user", "sts"))
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}
