package authz

import (
	"context"
	"fmt"
	"net"
	"strings"
)

// executeAPICustomDomainInfo extracts the custom-domain Host and request path
// recorded by the execute-api codec for a custom-domain invocation.
func executeAPICustomDomainInfo(req Request) (host, path string, ok bool) {
	params := requestParamsMap(req, newMembers(req))
	host = conditionFirst(params, nil, "_domainName", "domainName")
	if strings.TrimSpace(host) == "" {
		return "", "", false
	}
	path = conditionFirst(params, nil, "_requestPath")
	if path == "" {
		path = req.Path
	}
	if path == "" && req.Raw != nil && req.Raw.URL != nil {
		path = req.Raw.URL.Path
	}
	if path == "" {
		path = "/"
	}
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	return normalizeRequestCustomDomainHost(host), path, true
}

func normalizeRequestCustomDomainHost(host string) string {
	host = strings.TrimSpace(strings.ToLower(host))
	if host == "" {
		return ""
	}
	if strings.HasPrefix(host, "[") {
		if idx := strings.Index(host, "]"); idx >= 0 {
			host = host[1:idx]
		}
	} else if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if idx := strings.LastIndexByte(host, ':'); idx >= 0 && strings.Count(host, ":") == 1 {
		host = host[:idx]
	}
	return strings.TrimSuffix(host, ".")
}

// populateStoredResourceConditionKeys resolves conditions backed by stored
// service resource state (apigateway:Resource/*) and custom-domain execute-api
// invocation metadata (execute-api:viaDomainArn). Lookup errors are returned so
// callers fail closed instead of silently omitting keys.
func populateStoredResourceConditionKeys(req Request, action string, opts ConditionOptions, set func(string, ...string)) error {
	ns := strings.ToLower(req.Service)
	if i := strings.IndexByte(action, ':'); i > 0 {
		ns = strings.ToLower(action[:i])
	}
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	if ns == "apigateway" || strings.Contains(strings.ToLower(opts.Resource), ":apigateway:") {
		if opts.ServiceResourceConditionResolver != nil && opts.Resource != "" && opts.Resource != "*" {
			keys, err := opts.ServiceResourceConditionResolver.ResolveResourceConditionKeys(ctx, req, opts.Resource, opts.ResourceType)
			if err != nil {
				return fmt.Errorf("resource condition keys for %s: %w", opts.Resource, err)
			}
			for key, values := range keys {
				if key == "" || len(values) == 0 {
					continue
				}
				set(key, values...)
			}
		}
	}
	if ns == "execute-api" || strings.EqualFold(req.Service, "execute-api") {
		if host, path, ok := executeAPICustomDomainInfo(req); ok {
			if opts.ExecuteAPIDomainResolver == nil {
				return fmt.Errorf("execute-api custom domain %q cannot be resolved: domain resolver is not configured", host)
			}
			resolution, err := opts.ExecuteAPIDomainResolver.ResolveExecuteAPIDomain(ctx, req.partition(), req.account(), req.region(), host, path)
			if err != nil {
				return fmt.Errorf("execute-api custom domain %q: %w", host, err)
			}
			if strings.TrimSpace(resolution.DomainARN) == "" {
				return fmt.Errorf("execute-api custom domain %q has no resolvable domain ARN", host)
			}
			set("execute-api:viaDomainArn", resolution.DomainARN)
		}
	}
	return nil
}
