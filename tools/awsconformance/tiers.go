package main

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
)

// uiIDToService maps the console catalog ID to the SigV4 service name. The two
// differ where AWS's console uses a friendly name (eventbridge, sfn, elbv2).
var uiIDToService = map[string]string{
	"eventbridge": "events",
	"sfn":         "states",
	"cloudwatch":  "monitoring",
	"elbv2":       "elasticloadbalancing",
	"ses":         "email",
}

// tierOverrides covers services the console catalog does not render. A service
// absent from both the catalog and this map is reported as metadata with
// TierSource=default so the inventory never silently claims behavior.
var tierOverrides = map[string]string{
	"account":             "metadata",
	"acm":                 "metadata",
	"acm-pca":             "metadata",
	"athena":              "metadata",
	"backup":              "metadata",
	"cloudfront":          "metadata",
	"cognito-idp":         "metadata",
	"cognito-identity":    "metadata",
	"config":              "metadata",
	"dynamodbstreams":     "limited",
	"ecr":                 "full",
	"execute-api":         "limited",
	"redshift":            "metadata",
	"redshift-data":       "metadata",
	"redshift-serverless": "metadata",
	"resource-groups":     "metadata",
	"sts":                 "metadata",
	"tagging":             "metadata",
}

func (r *Repo) applyTiers() {
	uiTiers := parseUITiers(filepath.Join(r.Root, "internal", "aws", "ui", "services.go"))
	for _, svc := range r.Services {
		if tier, ok := uiTiers[svc.SigV4Name]; ok {
			svc.Tier = tier
			svc.TierSource = "ui"
			continue
		}
		if tier, ok := tierOverrides[svc.SigV4Name]; ok {
			svc.Tier = tier
			svc.TierSource = "override"
			continue
		}
		svc.Tier = "metadata"
		svc.TierSource = "default"
		svc.TierNote = "not in the console catalog; tier defaulted to metadata"
	}
}

// parseUITiers reads internal/aws/ui/services.go rather than duplicating the
// catalog: the UI tier is the repository's own statement of implementation
// depth, and the inventory must not drift from it.
func parseUITiers(path string) map[string]string {
	out := map[string]string{}
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return out
	}
	ast.Inspect(f, func(n ast.Node) bool {
		cl, ok := n.(*ast.CompositeLit)
		if !ok {
			return true
		}
		var id, tier string
		for _, e := range cl.Elts {
			kv, ok := e.(*ast.KeyValueExpr)
			if !ok {
				continue
			}
			key, ok := kv.Key.(*ast.Ident)
			if !ok {
				continue
			}
			switch key.Name {
			case "ID":
				id = basicString(kv.Value)
			case "Tier":
				tier = basicString(kv.Value)
				if tier == "" {
					if idn, ok := kv.Value.(*ast.Ident); ok {
						tier = idn.Name
					}
				}
			}
		}
		if id == "" {
			return true
		}
		svc := id
		if mapped, ok := uiIDToService[id]; ok {
			svc = mapped
		}
		switch tier {
		case "TierFull":
			out[svc] = "full"
		case "TierShape":
			out[svc] = "limited"
		case "TierMetadata":
			out[svc] = "metadata"
		}
		return true
	})
	return out
}

func (r *Repo) service(name string) *Service {
	if s := r.byService[name]; s != nil {
		return s
	}
	for _, s := range r.Services {
		if strings.EqualFold(s.SigV4Name, name) {
			return s
		}
	}
	return nil
}
