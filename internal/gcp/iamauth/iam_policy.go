package iamauth

import (
	"context"
	"jaiscloud/internal/gcp/resource"
	"strings"
)

// ResolveIAMPolicyCall resolves a google.iam.v1.IAMPolicy (or a resource-local
// *IamPolicy RPC) request against the resource name it targets.
func (a *GRPCAuthorizer) resolveIAMPolicy(ctx context.Context, fullMethod, resource string) (Resolution, error) {
	verb := ""
	switch {
	case strings.HasSuffix(fullMethod, "/GetIamPolicy") || strings.HasSuffix(fullMethod, "/GetIamPolicyRequest"):
		verb = "getIamPolicy"
	case strings.HasSuffix(fullMethod, "/SetIamPolicy"):
		verb = "setIamPolicy"
	case strings.HasSuffix(fullMethod, "/TestIamPermissions"):
		verb = "testIamPermissions"
	default:
		return Resolution{}, nil
	}
	env := a.Env
	if env == nil {
		env = &AdapterEnv{}
	}
	parsed, ok := parseIAMPolicyTarget(ctx, env, resource)
	if !ok {
		return Resolution{Operation: Operation{ID: fullMethod, Action: fullMethod, Service: "google.iam.v1.IAMPolicy"}, Unmapped: true}, nil
	}
	op := Operation{
		ID:           parsed.service + "." + verb + ":" + resource,
		Service:      parsed.service,
		Action:       fullMethod,
		ResourceType: parsed.resource.Type,
	}
	if verb == "testIamPermissions" {
		op.FilterPermissions = true
		return Resolution{Operation: op, Checks: []Check{{Resource: parsed.resource}}}, nil
	}
	op.Permissions = []string{parsed.permissionPrefix + "." + verb}
	return Resolution{Operation: op, Checks: []Check{{Permission: op.Permissions[0], Resource: parsed.resource}}}, nil
}

type iamPolicyTarget struct {
	service          string
	permissionPrefix string
	resource         Resource
}

func parseIAMPolicyTarget(ctx context.Context, env *AdapterEnv, name string) (iamPolicyTarget, bool) {
	name = strings.TrimPrefix(strings.TrimSpace(name), "/")
	parts := strings.Split(name, "/")
	if len(parts) < 2 {
		return iamPolicyTarget{}, false
	}
	if parts[0] == "projects" && len(parts) == 2 && parts[1] != "" {
		res := ProjectResource("resourcemanager", parts[1])
		return iamPolicyTarget{service: "resourcemanager", permissionPrefix: "resourcemanager.projects", resource: res}, true
	}
	// projects/{p}/...
	if parts[0] == "projects" && len(parts) >= 3 {
		project := parts[1]
		rest := parts[2:]
		switch rest[0] {
		case "serviceAccounts":
			if len(rest) == 2 && rest[1] != "" {
				email := rest[1]
				account := project
				if account == "-" || account == "" {
					account = projectFromServiceAccountEmail(email)
				}
				res := PolicyResource("iam", "serviceAccount", name, account, PolicyTypeServiceAcct, email)
				res.Attributes["email"] = email
				return iamPolicyTarget{service: "iam", permissionPrefix: "iam.serviceAccounts", resource: res}, true
			}
		case "topics":
			if len(rest) == 2 && project != "" {
				res := PolicyResource("pubsub", "topic", name, project, PolicyTypeTopic, rest[1])
				return iamPolicyTarget{service: "pubsub", permissionPrefix: "pubsub.topics", resource: res}, true
			}
		case "subscriptions":
			if len(rest) == 2 && project != "" {
				res := PolicyResource("pubsub", "subscription", name, project, PolicyTypeSubscription, rest[1])
				return iamPolicyTarget{service: "pubsub", permissionPrefix: "pubsub.subscriptions", resource: res}, true
			}
		case "snapshots":
			if len(rest) == 2 && project != "" {
				res := ScopedResource("pubsub", "snapshot", name, project)
				return iamPolicyTarget{service: "pubsub", permissionPrefix: "pubsub.snapshots", resource: res}, true
			}
		case "secrets":
			if len(rest) == 2 && project != "" {
				res := PolicyResource("secretmanager", "secret", name, project, PolicyTypeSecret, rest[1])
				return iamPolicyTarget{service: "secretmanager", permissionPrefix: "secretmanager.secrets", resource: res}, true
			}
		case "datasets":
			if len(rest) == 4 && rest[1] != "" && rest[2] == "tables" && rest[3] != "" {
				project := parts[1]
				key := rest[1] + "/" + rest[3]
				res := PolicyResource("bigquery", "table", name, project, PolicyTypeBigQueryTbl, key)
				return iamPolicyTarget{service: "bigquery", permissionPrefix: "bigquery.tables", resource: res}, true
			}
		case "locations":
			if len(rest) >= 3 && rest[1] != "" {
				loc := rest[1]
				if rest[2] == "services" && len(rest) >= 4 {
					svc := rest[3]
					if len(rest) == 4 {
						res := PolicyResource("metastore", "service", name, project, PolicyTypeMetastoreSvc, loc+"/"+svc)
						return iamPolicyTarget{service: "metastore", permissionPrefix: "metastore.services", resource: res}, true
					}
					if len(rest) == 6 && rest[4] == "databases" {
						res := PolicyResource("metastore", "database", name, project, PolicyTypeMetastoreDB, loc+"/"+svc+"/databases/"+rest[5])
						return iamPolicyTarget{service: "metastore", permissionPrefix: "metastore.databases", resource: res}, true
					}
					if len(rest) == 8 && rest[4] == "databases" && rest[6] == "tables" {
						res := PolicyResource("metastore", "table", name, project, PolicyTypeMetastoreTbl, loc+"/"+svc+"/databases/"+rest[5]+"/tables/"+rest[7])
						return iamPolicyTarget{service: "metastore", permissionPrefix: "metastore.tables", resource: res}, true
					}
					if len(rest) == 6 && rest[4] == "backups" {
						res := PolicyResource("metastore", "backup", name, project, PolicyTypeMetastoreBkp, loc+"/"+svc+"/backups/"+rest[5])
						return iamPolicyTarget{service: "metastore", permissionPrefix: "metastore.services.backups", resource: res}, true
					}
				}
				if rest[2] == "federations" && len(rest) == 4 {
					res := PolicyResource("metastore", "federation", name, project, PolicyTypeMetastoreFed, loc+"/"+rest[3])
					return iamPolicyTarget{service: "metastore", permissionPrefix: "metastore.federations", resource: res}, true
				}
				switch rest[2] {
				case "keyRings":
					if len(rest) == 4 {
						res := PolicyResource("kms", "keyRing", name, project, PolicyTypeKeyRing, loc+"/"+rest[3])
						return iamPolicyTarget{service: "kms", permissionPrefix: "cloudkms.keyRings", resource: res}, true
					}
					if len(rest) == 6 && rest[4] == "cryptoKeys" {
						res := PolicyResource("kms", "cryptoKey", name, project, PolicyTypeCryptoKey, loc+"/"+rest[3]+"/"+rest[5])
						return iamPolicyTarget{service: "kms", permissionPrefix: "cloudkms.cryptoKeys", resource: res}, true
					}
					if len(rest) == 6 && rest[4] == "importJobs" {
						res := PolicyResource("kms", "importJob", name, project, PolicyTypeImportJob, loc+"/"+rest[3]+"/"+rest[5])
						return iamPolicyTarget{service: "kms", permissionPrefix: "cloudkms.importJobs", resource: res}, true
					}
				case "secrets":
					if len(rest) == 4 && project != "" {
						key := "locations/" + loc + "/secrets/" + rest[3]
						res := PolicyResource("secretmanager", "secret", name, project, PolicyTypeSecret, key)
						return iamPolicyTarget{service: "secretmanager", permissionPrefix: "secretmanager.secrets", resource: res}, true
					}
				case "triggers":
					if len(rest) == 4 {
						res := PolicyResource("eventarc", "trigger", name, project, PolicyTypeEventarcTrg, loc+"/"+rest[3])
						return iamPolicyTarget{service: "eventarc", permissionPrefix: "eventarc.triggers", resource: res}, true
					}
				case "channels":
					if len(rest) == 4 {
						res := PolicyResource("eventarc", "channel", name, project, PolicyTypeEventarcCh, loc+"/"+rest[3])
						return iamPolicyTarget{service: "eventarc", permissionPrefix: "eventarc.channels", resource: res}, true
					}
				case "queues":
					if len(rest) == 4 {
						res := PolicyResource("tasks", "queue", name, project, PolicyTypeQueue, loc+"/"+rest[3])
						return iamPolicyTarget{service: "tasks", permissionPrefix: "cloudtasks.queues", resource: res}, true
					}
				case "functions":
					if len(rest) == 4 {
						res := PolicyResource("functions", "function", name, project, PolicyTypeFunction, loc+"/"+rest[3])
						return iamPolicyTarget{service: "functions", permissionPrefix: "cloudfunctions.functions", resource: res}, true
					}
				case "logScopes":
					if len(rest) >= 7 && rest[3] == "buckets" && rest[5] == "views" && len(rest) == 7 {
						bucket := resource.ProjectPrefix + project + "/locations/" + loc + "/buckets/" + rest[4]
						res := PolicyResource("logging", "view", name, project, PolicyTypeView, bucket+"/views/"+rest[6])
						return iamPolicyTarget{service: "logging", permissionPrefix: "logging.views", resource: res}, true
					}
				}
			}
		}
		// projects/{p} itself or project-level testIamPermissions
		if len(parts) == 2 || (len(parts) == 3 && rest[0] == "") {
			res := ProjectResource("resourcemanager", project)
			return iamPolicyTarget{service: "resourcemanager", permissionPrefix: "resourcemanager.projects", resource: res}, true
		}
	}
	// Dataproc regional IAM resources: projects/{p}/regions/{r}/{clusters|jobs|workflowTemplates}/{id}.
	if parts[0] == "projects" && len(parts) == 6 && parts[2] == "regions" && parts[3] != "" {
		project, region, collection, id := parts[1], parts[3], parts[4], parts[5]
		switch collection {
		case "clusters":
			res := PolicyResource("dataproc", "cluster", name, project, PolicyTypeDataprocClst, region+"/"+id)
			return iamPolicyTarget{service: "dataproc", permissionPrefix: "dataproc.clusters", resource: res}, true
		case "jobs":
			res := PolicyResource("dataproc", "job", name, project, PolicyTypeDataprocJob, region+"/"+id)
			return iamPolicyTarget{service: "dataproc", permissionPrefix: "dataproc.jobs", resource: res}, true
		case "workflowTemplates":
			res := PolicyResource("dataproc", "workflowTemplate", name, project, PolicyTypeDataprocWF, region+"/"+id)
			return iamPolicyTarget{service: "dataproc", permissionPrefix: "dataproc.workflowTemplates", resource: res}, true
		}
	}
	// Metastore federation/backup paths without locations alias handled above for
	// services; check projects/{p}/locations/{l}/federations/{f}.
	if parts[0] == "projects" && len(parts) == 6 && parts[2] == "locations" && parts[4] == "federations" {
		project, loc, fed := parts[1], parts[3], parts[5]
		res := PolicyResource("metastore", "federation", name, project, PolicyTypeMetastoreFed, loc+"/"+fed)
		return iamPolicyTarget{service: "metastore", permissionPrefix: "metastore.federations", resource: res}, true
	}
	// GCS bucket/object IAM resource names: projects/_/buckets/{b} (and objects)
	if parts[0] == "projects" && len(parts) >= 4 && parts[2] == "buckets" {
		bucket := parts[3]
		project := ""
		if env != nil && env.BucketMetadata != nil {
			p, err := ResolveGCSBucketProject(ctx, env.BucketMetadata, bucket)
			if err != nil {
				return iamPolicyTarget{}, false
			}
			project = p
		}
		if project == "" {
			return iamPolicyTarget{}, false
		}
		if len(parts) == 4 {
			res := GCSBucketResource(project, bucket)
			return iamPolicyTarget{service: "storage", permissionPrefix: "storage.buckets", resource: res}, true
		}
		if len(parts) == 6 && parts[4] == "objects" {
			res := GCSObjectResource(project, bucket, parts[5])
			return iamPolicyTarget{service: "storage", permissionPrefix: "storage.objects", resource: res}, true
		}
	}
	return iamPolicyTarget{}, false
}

func projectFromServiceAccountEmail(email string) string {
	const suffix = ".iam.gserviceaccount.com"
	if !strings.HasSuffix(email, suffix) {
		return ""
	}
	body := strings.TrimSuffix(email, suffix)
	if i := strings.LastIndex(body, "@"); i >= 0 && i+1 < len(body) {
		return body[i+1:]
	}
	return ""
}

// ParseIAMPolicyResource resolves a canonical IAM resource name to the
// Resource descriptor used for policy write validation and permission
// filtering of resource-local IAM verbs.
func ParseIAMPolicyResource(resource string) (Resource, bool) {
	target, ok := parseIAMPolicyTarget(context.Background(), &AdapterEnv{}, resource)
	if !ok {
		return Resource{}, false
	}
	return target.resource, true
}
