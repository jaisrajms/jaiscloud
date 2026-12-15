package authz

import (
	"fmt"
	"net/url"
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
	r.RegisterHook("kms", ResourceHookFunc(hookKMS))
	r.RegisterHook("lambda", ResourceHookFunc(hookLambda))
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

// ─── SQS ─────────────────────────────────────────────────────────────────────

func hookSQS(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	values := memberValues(ctx, "QueueUrl")
	if len(values) == 0 {
		values = memberValues(ctx, "QueueName")
	}
	if len(values) == 0 && ctx.Members != nil && ctx.Request != nil {
		if path := strings.Trim(ctx.Request.Path, "/"); path != "" {
			parts := strings.Split(path, "/")
			if len(parts) == 2 {
				values = []string{parts[1]}
			}
		}
	}
	if len(values) == 0 {
		return nil, false
	}
	part := ctx.Request.partition()
	defaultRegion, defaultAccount := ctx.Request.region(), ctx.Request.account()
	var out []ResolvedResource
	for _, v := range values {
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
	if len(out) == 0 {
		return nil, false
	}
	return out, true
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
	if len(values) == 0 && len(names) == 0 {
		return nil, false
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, v := range values {
		if isARN(v) {
			out = append(out, res(v, "topic", "sns"))
		} else if v != "" {
			arn := fmt.Sprintf("arn:%s:sns:%s:%s:%s", part, region, account, v)
			out = append(out, res(arn, "topic", "sns"))
		}
	}
	for _, n := range names {
		if isARN(n) {
			out = append(out, res(n, "topic", "sns"))
			continue
		}
		arn := fmt.Sprintf("arn:%s:sns:%s:%s:%s", part, region, account, n)
		out = append(out, res(arn, "topic", "sns"))
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// ─── DynamoDB / Streams ──────────────────────────────────────────────────────

func hookDynamoDB(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, v := range memberValues(ctx, "StreamArn", "StreamARN") {
		if isARN(v) {
			out = append(out, res(v, "stream", ctx.Namespace))
		}
	}
	tableVals := memberValues(ctx, "TableName")
	for _, v := range tableVals {
		if isARN(v) {
			out = append(out, res(v, "table", ctx.Namespace))
			continue
		}
		if v == "" {
			continue
		}
		out = append(out, res(fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s", part, region, account, v), "table", ctx.Namespace))
	}
	for _, index := range memberValues(ctx, "IndexName") {
		if len(tableVals) == 0 || index == "" {
			continue
		}
		table := tableVals[0]
		if !isARN(table) {
			out = append(out, res(fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s/index/%s", part, region, account, table, index), "index", ctx.Namespace))
		}
	}
	// BatchGetItem/BatchWriteItem address tables through RequestItems map keys.
	for _, table := range memberMapKeys(ctx, "RequestItems", "RequestItems[]") {
		if isARN(table) {
			out = append(out, res(table, "table", ctx.Namespace))
			continue
		}
		out = append(out, res(fmt.Sprintf("arn:%s:dynamodb:%s:%s:table/%s", part, region, account, table), "table", ctx.Namespace))
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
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
	for _, v := range memberValues(ctx, "StreamARN", "StreamArn") {
		if isARN(v) {
			out = append(out, res(v, "stream", "kinesis"))
		}
	}
	for _, v := range memberValues(ctx, "StreamName") {
		if isARN(v) {
			out = append(out, res(v, "stream", "kinesis"))
		} else if v != "" {
			out = append(out, res(fmt.Sprintf("arn:%s:kinesis:%s:%s:stream/%s", part, region, account, v), "stream", "kinesis"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
}

// ─── Secrets Manager ─────────────────────────────────────────────────────────

func hookSecretsManager(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	values := memberValues(ctx, "SecretId")
	if len(values) == 0 {
		values = memberValues(ctx, "Name")
	}
	if len(values) == 0 {
		return nil, false
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, v := range values {
		v = strings.TrimSpace(v)
		if v == "" {
			continue
		}
		if isARN(v) {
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
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// ─── SSM ─────────────────────────────────────────────────────────────────────

func hookSSM(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	addParam := func(v string) {
		if v == "" {
			return
		}
		if isARN(v) {
			out = append(out, res(v, "parameter", "ssm"))
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/%s", part, region, account, strings.TrimPrefix(v, "/")), "parameter", "ssm"))
	}
	if ctx.Operation == "GetParametersByPath" {
		for _, v := range memberValues(ctx, "Path", "Name") {
			if v == "" {
				continue
			}
			if isARN(v) {
				out = append(out, res(v, "parameter", "ssm"))
				continue
			}
			trimmed := strings.Trim(strings.TrimPrefix(v, "/"), "/")
			var arn string
			if trimmed == "" {
				arn = fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/*", part, region, account)
			} else {
				arn = fmt.Sprintf("arn:%s:ssm:%s:%s:parameter/%s/*", part, region, account, trimmed)
			}
			out = append(out, res(arn, "parameter", "ssm"))
		}
	} else {
		for _, v := range memberValues(ctx, "Name") {
			addParam(v)
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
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
		v = strings.TrimPrefix(v, "alias/")
		out = append(out, res(fmt.Sprintf("arn:%s:kms:%s:%s:alias/%s", part, region, account, v), "alias", "kms"))
	}
	addKey := func(v string) {
		v = strings.TrimSpace(v)
		if v == "" {
			return
		}
		keyRegion, keyAccount := region, account
		aliasInput := false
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
		if strings.HasPrefix(v, "alias/") || aliasInput {
			aliasName := v
			if aliasInput {
				if idx := strings.Index(v, ":alias/"); idx >= 0 {
					aliasName = v[idx+1:]
				}
			}
			// Key actions must authorize the underlying key ARN, never the
			// alias ARN. Use a lookup hook when available; otherwise fail safe
			// to a key wildcard in the same account/region.
			if hasType("key") {
				if ctx.KMSKeyResolver != nil {
					if keyARN, err := ctx.KMSKeyResolver.ResolveKeyARN(ctx.Context, keyAccount, keyRegion, v); err == nil && strings.Contains(keyARN, ":key/") {
						out = append(out, res(keyARN, "key", "kms"))
						return
					}
				}
				out = append(out, res(fmt.Sprintf("arn:%s:kms:%s:%s:key/*", part, keyRegion, keyAccount), "key", "kms"))
				return
			}
			if hasType("alias") {
				addAlias(aliasName)
			}
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:kms:%s:%s:key/%s", part, keyRegion, keyAccount, v), "key", "kms"))
	}
	for _, v := range memberValues(ctx, "AliasName") {
		addAlias(v)
	}
	for _, v := range memberValues(ctx, "KeyId", "KeyID", "TargetKeyId") {
		addKey(v)
	}
	for _, v := range memberValues(ctx, "ResourceArn") {
		if isARN(v) {
			out = append(out, res(v, "key", "kms"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
}

// ─── Lambda ──────────────────────────────────────────────────────────────────

func hookLambda(ctx ResourceContext) ([]ResolvedResource, bool) {
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	qualifier := memberValue(ctx, "Qualifier", "VersionNumber")
	if q := rawParamString(ctx.Members, "Qualifier", "_layer_version"); q != "" && qualifier == "" {
		qualifier = q
	}
	if q := queryValue(ctx, "Qualifier"); q != "" && qualifier == "" {
		qualifier = q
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

	if hasType("function") || len(ctx.Mapping.ResourceTypes) == 0 {
		values := memberValues(ctx, "FunctionName")
		if len(values) == 0 {
			if v := rawParamString(ctx.Members, "_function_name"); v != "" {
				values = []string{v}
			}
		}
		if len(values) == 0 {
			for _, p := range []string{"_resource_arn", "FunctionArn", "ResourceArn"} {
				if v := rawParamString(ctx.Members, p); v != "" {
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
		for _, v := range values {
			if v == "" {
				continue
			}
			if isARN(v) {
				if hasType("layerVersion") && version != "" && !strings.HasSuffix(v, ":"+version) && !strings.Contains(v, ":layer:") {
					v = v + ":" + version
				}
				typ := "layer"
				if hasType("layerVersion") {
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
		if qualifier != "" {
			// Append a qualifier only when the ARN has the unqualified
			// function:name resource form.
			if idx := strings.Index(arn, ":function:"); idx >= 0 {
				rest := arn[idx+len(":function:"):]
				if !strings.Contains(rest, ":") {
					arn += ":" + qualifier
				}
			}
		}
		return arn
	}
	// Partial ARN: 123456789012:function:name[:qualifier]
	if strings.Contains(value, ":function:") {
		arn := fmt.Sprintf("arn:%s:lambda:%s:%s", partition, region, value)
		if qualifier != "" {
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
		if qualifier != "" && strings.Count(arn[strings.Index(arn, ":function:"):], ":") == 1 {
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
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	addBus := func(v string) {
		if v == "" {
			v = "default"
		}
		if isARN(v) {
			out = append(out, res(v, "event-bus", "events"))
			return
		}
		out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:event-bus/%s", part, region, account, v), "event-bus", "events"))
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
			addBus("")
		} else {
			for _, e := range entries {
				addBus(e)
			}
		}
		return dedupeResources(out), true
	}
	if hasType("rule-on-custom-event-bus") || hasType("rule-on-default-event-bus") {
		ruleNames := memberValues(ctx, "Name", "Rule", "RuleName")
		if len(ruleNames) == 0 {
			// No rule named yet (list operations).
			return nil, false
		}
		bus := memberValue(ctx, "EventBusName", "EventBusName")
		if bus == "" {
			bus = rawParamString(ctx.Members, "EventBusName")
		}
		var busName string
		if bus != "" {
			if isARN(bus) {
				busName = bus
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
				out = append(out, res(rule, "rule-on-default-event-bus", "events"))
				continue
			}
			if busName != "" {
				if isARN(busName) {
					if idx := strings.LastIndex(busName, "/"); idx >= 0 && idx+1 < len(busName) {
						busName = busName[idx+1:]
					}
				}
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:rule/%s/%s", part, region, account, busName, rule), "rule-on-custom-event-bus", "events"))
			} else {
				out = append(out, res(fmt.Sprintf("arn:%s:events:%s:%s:rule/%s", part, region, account, rule), "rule-on-default-event-bus", "events"))
			}
		}
		return dedupeResources(out), true
	}
	if hasType("event-bus") {
		busNames := memberValues(ctx, "EventBusName", "Name")
		if len(busNames) == 0 {
			return nil, false
		}
		for _, b := range busNames {
			addBus(b)
		}
		return dedupeResources(out), true
	}
	if len(out) == 0 {
		return nil, false
	}
	return out, true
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

// ─── Step Functions ──────────────────────────────────────────────────────────

func hookStepFunctions(ctx ResourceContext) ([]ResolvedResource, bool) {
	if len(ctx.Mapping.ResourceTypes) == 0 && len(ctx.Mapping.Resources) == 0 {
		return nil, true
	}
	part, region := ctx.Request.partition(), ctx.Request.region()
	account := ctx.Request.account()
	var out []ResolvedResource
	for _, p := range []string{"stateMachineArn", "executionArn", "activityArn", "resourceArn", "arn"} {
		for _, v := range memberValues(ctx, p) {
			if isARN(v) {
				typ := "statemachine"
				switch p {
				case "executionArn":
					typ = "execution"
				case "activityArn":
					typ = "activity"
				}
				out = append(out, res(v, typ, "states"))
			}
		}
	}
	name := memberValue(ctx, "name")
	if name != "" {
		switch ctx.Operation {
		case "CreateStateMachine":
			out = append(out, res(fmt.Sprintf("arn:%s:states:%s:%s:stateMachine:%s", part, region, account, name), "statemachine", "states"))
		case "CreateActivity":
			out = append(out, res(fmt.Sprintf("arn:%s:states:%s:%s:activity:%s", part, region, account, name), "activity", "states"))
		}
	}
	if len(out) == 0 {
		return nil, false
	}
	return dedupeResources(out), true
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
