// AWS-managed policy ARNs use the global `::aws:` account (not a customer
// account) and are intentionally static constants.
// nolint:hardcoded-arn

package iam

import (
	"crypto/md5"
	"embed"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"strings"

	"sigs.k8s.io/yaml"
)

// awsManagedPolicy is one entry in the AWS-managed policy catalog. The catalog
// is reference data: every account sees it, no account owns it, and it is not
// part of the resource store or an export snapshot.
type awsManagedPolicy struct {
	ARN              string
	PolicyName       string
	Path             string
	Description      string
	Document         string
	DefaultVersionID string
	CreateDate       string
	UpdateDate       string
	Attachable       bool
}

const managedPolicyDocument = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"*","Resource":"*"}]}`

const awsManagedPolicyPrefix = "arn:aws:iam::aws:policy" //nolint:hardcoded-arn

//go:embed data/managed-policies.yaml data/managed-policy-versions.json data/managed-policy-documents.json
var managedPolicyData embed.FS

var (
	awsManagedPolicyCatalog []awsManagedPolicy
	awsManagedPolicyByARN   = map[string]awsManagedPolicy{}
)

func init() {
	loadManagedPolicyCatalog()
}

func loadManagedPolicyCatalog() {
	var definition struct {
		Policies []struct {
			Name        string `json:"name"`
			Path        string `json:"path"`
			Description string `json:"description"`
			Attachable  *bool  `json:"attachable"`
		} `json:"policies"`
	}
	rawYAML, err := managedPolicyData.ReadFile("data/managed-policies.yaml")
	if err != nil {
		slog.Error("iam: read managed policy catalog", "err", err)
		return
	}
	rawJSON, err := yaml.YAMLToJSON(rawYAML)
	if err != nil {
		slog.Error("iam: parse managed policy catalog", "err", err)
		return
	}
	if err := json.Unmarshal(rawJSON, &definition); err != nil {
		slog.Error("iam: decode managed policy catalog", "err", err)
		return
	}

	type versionInfo struct {
		DefaultVersionID string `json:"defaultVersionId"`
		CreateDate       string `json:"createDate"`
		UpdateDate       string `json:"updateDate"`
	}
	versions := map[string]versionInfo{}
	if raw, err := managedPolicyData.ReadFile("data/managed-policy-versions.json"); err == nil {
		if err := json.Unmarshal(raw, &versions); err != nil {
			slog.Warn("iam: decode managed policy versions", "err", err)
		}
	}
	documents := map[string]json.RawMessage{}
	if raw, err := managedPolicyData.ReadFile("data/managed-policy-documents.json"); err == nil {
		if err := json.Unmarshal(raw, &documents); err != nil {
			slog.Warn("iam: decode managed policy documents", "err", err)
		}
	}

	catalog := make([]awsManagedPolicy, 0, len(definition.Policies))
	for _, entry := range definition.Policies {
		if entry.Name == "" {
			continue
		}
		path := entry.Path
		if path == "" {
			path = "/"
		}
		if !strings.HasPrefix(path, "/") {
			path = "/" + path
		}
		if !strings.HasSuffix(path, "/") {
			path += "/"
		}
		arn := awsManagedPolicyPrefix + path + entry.Name
		version := versions[entry.Name]
		if version.DefaultVersionID == "" {
			version.DefaultVersionID = "v1"
		}
		document := managedPolicyDocument
		if raw, ok := documents[entry.Name]; ok && len(raw) > 0 {
			document = string(raw)
		}
		attachable := true
		if entry.Attachable != nil {
			attachable = *entry.Attachable
		}
		def := awsManagedPolicy{
			ARN:              arn,
			PolicyName:       entry.Name,
			Path:             path,
			Description:      entry.Description,
			Document:         document,
			DefaultVersionID: version.DefaultVersionID,
			CreateDate:       version.CreateDate,
			UpdateDate:       version.UpdateDate,
			Attachable:       attachable,
		}
		if def.CreateDate == "" {
			def.CreateDate = "2015-02-06T00:00:00Z"
		}
		if def.UpdateDate == "" {
			def.UpdateDate = def.CreateDate
		}
		catalog = append(catalog, def)
	}
	awsManagedPolicyCatalog = catalog
	for _, def := range catalog {
		awsManagedPolicyByARN[def.ARN] = def
		awsManagedPolicyByARN[strings.ToLower(def.ARN)] = def
	}
	slog.Debug("iam: loaded AWS managed policy catalog", "policies", len(catalog))
}

func lookupManagedPolicy(arn string) (awsManagedPolicy, bool) {
	p, ok := awsManagedPolicyByARN[arn]
	if ok {
		return p, true
	}
	p, ok = awsManagedPolicyByARN[strings.ToLower(arn)]
	return p, ok
}

func isAWSManagedPolicyARN(arn string) bool {
	// Partitions vary (aws, aws-cn, aws-us-gov); the owner slot is always the
	// literal "aws".
	return strings.Contains(arn, ":iam::aws:policy/")
}

func managedPolicyID(arn string) string {
	sum := md5.Sum([]byte(arn)) //nolint:gosec // stable display id, not security
	return "ANPA" + strings.ToUpper(hex.EncodeToString(sum[:8]))
}

func managedPolicyWire(def awsManagedPolicy, attachmentCount int) map[string]any {
	return map[string]any{
		"PolicyName":       def.PolicyName,
		"PolicyId":         managedPolicyID(def.ARN),
		"Arn":              def.ARN,
		"Path":             def.Path,
		"Description":      def.Description,
		"AttachmentCount":  attachmentCount,
		"DefaultVersionId": def.DefaultVersionID,
		"CreateDate":       def.CreateDate,
		"UpdateDate":       def.UpdateDate,
	}
}

func managedPolicyVersionWire(def awsManagedPolicy) map[string]any {
	return map[string]any{
		"Document":         def.Document,
		"VersionId":        def.DefaultVersionID,
		"IsDefaultVersion": true,
		"CreateDate":       def.CreateDate,
	}
}

// managedPolicyVersionListWire omits Document for ListPolicyVersions, which
// never returns policy documents; GetPolicyVersion keeps the Document field.
func managedPolicyVersionListWire(def awsManagedPolicy) map[string]any {
	m := managedPolicyVersionWire(def)
	delete(m, "Document")
	return m
}
