// Package resource contains GCP resource-name formatting helpers.
//
// GCP identifies resources by hierarchical names rather than ARNs. A resource
// name is a slash-separated path rooted at the owning project, e.g.
// "projects/{project}/topics/{topic}". Some resources are globally named and
// carry no project prefix (GCS buckets).
package resource

import (
	"fmt"
	"hash/fnv"
	"log/slog"
	"strings"
)

// ProjectPrefix is the root segment of every project-scoped GCP resource name.
// Use it when validating or parsing a name; build names with ResourceID.
const ProjectPrefix = "projects/"

// ValidBucketName reports whether name satisfies the GCS bucket-naming
// character rules: lowercase letters, digits, and '-', '_' or '.', with the
// name beginning and ending in a letter or digit. It is shared by the REST and
// gRPC adapters so both reject the same names. Length bounds (3-63, or 3-222
// with dots) and the reserved-prefix rules (goog, google, an IP literal) are
// not enforced: the emulator's fixtures and clients use short names, and those
// rules are not part of the recorded differential contract.
func ValidBucketName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= '0' && c <= '9':
		case (c == '-' || c == '_' || c == '.') && i != 0 && i != len(name)-1:
		default:
			return false
		}
	}
	return true
}

// formatters maps abstract resource types to their GCP resource-name format
// function. To add a new resource type, add one entry here — no switch to update.
var formatters = map[string]func(project, name string) string{
	// Google Cloud Storage — bucket names are global, no project prefix.
	"gcs-bucket": func(_, n string) string { return n },
	"gcs-object": func(_, n string) string { return n },
	// GCS bucket IAM policy resourceId uses a fixed "_" project placeholder.
	"gcs-bucket-policy": func(_, n string) string { return "projects/_/buckets/" + n },
	// Canonical GCS bucket resource name (Storage gRPC Bucket.name), same
	// "projects/_/buckets/{bucket}" form as the IAM policy resourceId.
	"gcs-bucket-resource": func(_, n string) string { return "projects/_/buckets/" + n },
	// GCS notification-config resource name used by the `notificationConfig`
	// event attribute: projects/_/buckets/{bucket}/notificationConfigs/{id}
	// (callers pass "bucket/notificationConfigs/id").
	"gcs-notification": func(_, n string) string { return "projects/_/buckets/" + n },
	// GCS object IAM policy resourceId: projects/_/buckets/{bucket}/objects/{object}.
	"gcs-object-policy": func(_, n string) string { return "projects/_/buckets/" + n },
	// GCS HMAC key metadata name (Storage JSON API HmacKeyMetadata.id):
	// projects/{project}/hmacKeys/{accessId}.
	"gcs-hmac-key": func(p, n string) string { return "projects/" + p + "/hmacKeys/" + n },
	// Cloud Pub/Sub
	"pubsub-topic":        func(p, n string) string { return fmt.Sprintf("projects/%s/topics/%s", p, n) },
	"pubsub-subscription": func(p, n string) string { return fmt.Sprintf("projects/%s/subscriptions/%s", p, n) },
	// Secret Manager. Callers pass the secret's store key: the secret ID for a
	// project-level secret, or "locations/{loc}/secrets/{id}" for a regional
	// one (see service/secretmanager.SecretKey).
	"secret": func(p, n string) string {
		if strings.HasPrefix(n, "locations/") {
			return fmt.Sprintf("projects/%s/%s", p, n)
		}
		return fmt.Sprintf("projects/%s/secrets/%s", p, n)
	},
	// Cloud KMS — names embed the location; callers pass "location/keyRing/cryptoKey".
	"kms-keyring": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s/keyRings/%s", p, locOf(n), ringOf(n))
	},
	"kms-cryptokey": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s/keyRings/%s/cryptoKeys/%s", p, locOf(n), ringOf(n), keyOf(n))
	},
	"kms-cryptokey-version": func(p, n string) string {
		// callers pass "location/keyRing/cryptoKey/version"
		loc, kr, k, v := parts4(n)
		return fmt.Sprintf("projects/%s/locations/%s/keyRings/%s/cryptoKeys/%s/cryptoKeyVersions/%s", p, loc, kr, k, v)
	},
	"kms-importjob": func(p, n string) string {
		// callers pass "location/keyRing/importJob"
		parts := strings.SplitN(n, "/", 3)
		if len(parts) < 3 {
			return n
		}
		return fmt.Sprintf("projects/%s/locations/%s/keyRings/%s/importJobs/%s", p, parts[0], parts[1], parts[2])
	},
	"kms-retiredresource": func(p, n string) string {
		// callers pass "location/retiredResource"
		parts := strings.SplitN(n, "/", 2)
		if len(parts) < 2 {
			return n
		}
		return fmt.Sprintf("projects/%s/locations/%s/retiredResources/%s", p, parts[0], parts[1])
	},
	// IAM — service accounts are identified by their email in the full name.
	"service-account": func(p, n string) string { return fmt.Sprintf("projects/%s/serviceAccounts/%s", p, n) },
	// Firestore — document names: projects/{p}/databases/{db}/documents/{path}.
	// The name argument is the relative path after the project, i.e.
	// "databases/{db}/documents/{path}".
	"firestore-document": func(p, n string) string { return fmt.Sprintf("projects/%s/%s", p, n) },
	// Cloud Functions — names embed the location; callers pass "location/function",
	// "location" (for location discovery), and "location/operation".
	"cloud-function": func(p, n string) string {
		loc, fn := fnLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/functions/%s", p, loc, fn)
	},
	"cloud-function-location": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s", p, n)
	},
	"cloud-function-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// Cloud Functions v2 service revisions — output-only
	// serviceConfig.revision; callers pass "location/function/revision".
	"cloud-function-revision": func(p, n string) string {
		loc, fn, rev := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/functions/%s/revisions/%s", p, loc, fn, rev)
	},
	// The backing Cloud Run service of a Cloud Functions v2 function is
	// "projects/{p}/locations/{l}/services/{id}"; callers pass "location/id".
	// It is reported as Cloud Functions' serviceConfig.service (output-only),
	// not as a Cloud Run emulation surface. The path shape matches
	// metastore-service, but this is a distinct resource type so the two do not
	// drift when either service evolves.
	"cloud-run-service": func(p, n string) string {
		loc, s := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s", p, loc, s)
	},
	// The Cloud Run revision backing a Cloud Functions v2 function's service is
	// "projects/{p}/locations/{l}/services/{svc}/revisions/{rev}". It is
	// reported as Cloud Functions' serviceConfig.revision (output-only); callers
	// pass "location/service/revision".
	"cloud-run-revision": func(p, n string) string {
		loc, svc, rev := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s/revisions/%s", p, loc, svc, rev)
	},
	// Cloud Workflows — names embed the location; callers pass "location/workflow".
	"workflow": func(p, n string) string {
		loc, wf := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/workflows/%s", p, loc, wf)
	},
	// Workflow executions — callers pass "location/workflow/execution".
	"workflow-execution": func(p, n string) string {
		loc, wf, ex := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/workflows/%s/executions/%s", p, loc, wf, ex)
	},
	// Workflow long-running operations — callers pass "location/operation".
	"workflow-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// Cloud Dataproc — names embed the region; callers pass "region/name".
	// Dataproc uses "regions" (not "locations") and its operations are the
	// google.longrunning operations under /regions/{region}/operations/{id}.
	"dataproc-cluster": func(p, n string) string {
		reg, c := regionOf(n)
		return fmt.Sprintf("projects/%s/regions/%s/clusters/%s", p, reg, c)
	},
	"dataproc-job": func(p, n string) string {
		reg, j := regionOf(n)
		return fmt.Sprintf("projects/%s/regions/%s/jobs/%s", p, reg, j)
	},
	"dataproc-operation": func(p, n string) string {
		reg, op := regionOf(n)
		return fmt.Sprintf("projects/%s/regions/%s/operations/%s", p, reg, op)
	},
	"dataproc-workflowTemplate": func(p, n string) string {
		reg, id := regionOf(n)
		return fmt.Sprintf("projects/%s/regions/%s/workflowTemplates/%s", p, reg, id)
	},
	// Managed Kafka (Apache Kafka for BigQuery) — names embed the location;
	// callers pass "location/cluster" and "location/cluster/topic".
	"managedkafka-cluster": func(p, n string) string {
		loc, c := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s", p, loc, c)
	},
	"managedkafka-topic": func(p, n string) string {
		loc, c, t := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s/topics/%s", p, loc, c, t)
	},
	// Managed Kafka long-running operations — callers pass "location/operation".
	// The path is shared with Workflows' LRO surface on a single host, so the
	// emulator returns operations inline (done:true); the formatter exists for
	// direct operations.get/list dispatch.
	"managedkafka-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// Managed Kafka ACLs — callers pass "location/cluster/aclId". An acl id may
	// itself contain a "/" (e.g. "topic/my-topic"), so the leaf is everything
	// after the second segment.
	"managedkafka-acl": func(p, n string) string {
		loc, cluster, acl := mkTriple(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s/acls/%s", p, loc, cluster, acl)
	},
	// Managed Kafka consumer groups — callers pass "location/cluster/group".
	"managedkafka-consumergroup": func(p, n string) string {
		loc, cluster, group := mkTriple(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s/consumerGroups/%s", p, loc, cluster, group)
	},
	// Dataproc Metastore (control plane) — names embed the location; callers pass
	// "location/service", "location/service/backup",
	// "location/service/import", and "location/operation".
	"metastore-service": func(p, n string) string {
		loc, s := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s", p, loc, s)
	},
	"metastore-backup": func(p, n string) string {
		loc, s, b := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s/backups/%s", p, loc, s, b)
	},
	"metastore-metadata-import": func(p, n string) string {
		loc, s, m := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s/metadataImports/%s", p, loc, s, m)
	},
	"metastore-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// A federation is location-scoped (not nested under a service); callers pass
	// "location/federation".
	"metastore-federation": func(p, n string) string {
		loc, f := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/federations/%s", p, loc, f)
	},
	// Eventarc — names embed the location; callers pass "location/trigger",
	// "location/channel", "location/provider", and "location/operation".
	"eventarc-trigger": func(p, n string) string {
		loc, t := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/triggers/%s", p, loc, t)
	},
	"eventarc-channel": func(p, n string) string {
		loc, c := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/channels/%s", p, loc, c)
	},
	"eventarc-provider": func(p, n string) string {
		loc, pr := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/providers/%s", p, loc, pr)
	},
	"eventarc-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// Eventarc advanced surface — names embed the location; callers pass
	// "location/id" for a collection member, or just "location" for the
	// googleChannelConfig singleton.
	"eventarc-message-bus": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/messageBuses/%s", p, loc, id)
	},
	"eventarc-enrollment": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/enrollments/%s", p, loc, id)
	},
	"eventarc-pipeline": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/pipelines/%s", p, loc, id)
	},
	"eventarc-google-api-source": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/googleApiSources/%s", p, loc, id)
	},
	"eventarc-channel-connection": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/channelConnections/%s", p, loc, id)
	},
	"eventarc-google-channel-config": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s/googleChannelConfig", p, n)
	},
	// Memorystore for Redis — names embed the location; callers pass
	// "location/instance" and "location/operation".
	"memorystore-instance": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/instances/%s", p, loc, id)
	},
	"memorystore-location": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s", p, n)
	},
	"memorystore-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// Cloud DNS — the v1 REST wire uses bare names (managed zone "name",
	// rrset "name"), so these formatters are not exercised by the REST
	// provider; they exist for the shared resource-name surface. Callers pass
	// "zone", "zone/name/type", and "zone/changeId".
	"clouddns-managed-zone": func(p, n string) string {
		return fmt.Sprintf("projects/%s/managedZones/%s", p, n)
	},
	"clouddns-rrset": func(p, n string) string {
		z, nm, t := wfExec(n)
		return fmt.Sprintf("projects/%s/managedZones/%s/rrsets/%s/%s", p, z, nm, t)
	},
	"clouddns-change": func(p, n string) string {
		z, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/managedZones/%s/changes/%s", p, z, id)
	},
	// Cloud SQL Admin — relative resource names used to build selfLink and
	// targetLink. Callers pass "instance", "instance/database",
	// "instance/user", "instance/fingerprint", and "operation".
	"cloudsql-instance": func(p, n string) string {
		return fmt.Sprintf("projects/%s/instances/%s", p, n)
	},
	"cloudsql-database": func(p, n string) string {
		inst, db := wfLoc(n)
		return fmt.Sprintf("projects/%s/instances/%s/databases/%s", p, inst, db)
	},
	"cloudsql-user": func(p, n string) string {
		inst, usr := wfLoc(n)
		return fmt.Sprintf("projects/%s/instances/%s/users/%s", p, inst, usr)
	},
	"cloudsql-sslcert": func(p, n string) string {
		inst, fp := wfLoc(n)
		return fmt.Sprintf("projects/%s/instances/%s/sslCerts/%s", p, inst, fp)
	},
	"cloudsql-operation": func(p, n string) string {
		return fmt.Sprintf("projects/%s/operations/%s", p, n)
	},
	// AlloyDB Admin — names embed the location; callers pass
	// "location/cluster", "location/cluster/instance", "location/cluster/user",
	// "location/operation", and "location".
	"alloydb-cluster": func(p, n string) string {
		loc, c := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s", p, loc, c)
	},
	"alloydb-instance": func(p, n string) string {
		loc, c, i := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s/instances/%s", p, loc, c, i)
	},
	"alloydb-user": func(p, n string) string {
		loc, c, u := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s/users/%s", p, loc, c, u)
	},
	"alloydb-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	"alloydb-location": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s", p, n)
	},
	"alloydb-service-attachment": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/regions/%s/serviceAttachments/%s", p, loc, id)
	},
	// BigQuery — datasets/tables/jobs carry a projectId but no "name" field on
	// the REST wire (they use datasetReference/tableReference/jobReference and
	// the opaque id), so only the dataset formatter backs a v2 REST field (the
	// absolute Dataset.selfLink); the others exist for the resource-name
	// surface shared with any future gRPC/management-plane representation.
	"bigquery-dataset": func(p, n string) string {
		return fmt.Sprintf("projects/%s/datasets/%s", p, n)
	},
	"bigquery-table": func(p, n string) string {
		d, t := bqTableOf(n)
		return fmt.Sprintf("projects/%s/datasets/%s/tables/%s", p, d, t)
	},
	"bigquery-job": func(p, n string) string {
		return fmt.Sprintf("projects/%s/jobs/%s", p, n)
	},
	// Compute Engine — relative resource names used to build selfLink and
	// targetLink. Zonal resources pass "zone/name"; regional resources pass
	// "region/name"; global resources pass "name"; operations pass
	// "zone/op" or "region/op" (and the global formatter passes "op").
	"compute-instance": func(p, n string) string {
		z, name := wfLoc(n)
		return fmt.Sprintf("projects/%s/zones/%s/instances/%s", p, z, name)
	},
	"compute-disk": func(p, n string) string {
		z, name := wfLoc(n)
		return fmt.Sprintf("projects/%s/zones/%s/disks/%s", p, z, name)
	},
	"compute-disk-type": func(p, n string) string {
		z, name := wfLoc(n)
		return fmt.Sprintf("projects/%s/zones/%s/diskTypes/%s", p, z, name)
	},
	"compute-machine-type": func(p, n string) string {
		z, name := wfLoc(n)
		return fmt.Sprintf("projects/%s/zones/%s/machineTypes/%s", p, z, name)
	},
	"compute-network": func(p, n string) string {
		return fmt.Sprintf("projects/%s/global/networks/%s", p, n)
	},
	"compute-firewall": func(p, n string) string {
		return fmt.Sprintf("projects/%s/global/firewalls/%s", p, n)
	},
	"compute-subnetwork": func(p, n string) string {
		r, name := wfLoc(n)
		return fmt.Sprintf("projects/%s/regions/%s/subnetworks/%s", p, r, name)
	},
	"compute-image": func(p, n string) string {
		return fmt.Sprintf("projects/%s/global/images/%s", p, n)
	},
	"compute-license": func(p, n string) string {
		return fmt.Sprintf("projects/%s/global/licenses/%s", p, n)
	},
	"compute-project": func(_, n string) string {
		// The project resource is addressed by its own id/number, not by the
		// scope the formatter is bound to: the logical name IS the project.
		return fmt.Sprintf("projects/%s", n)
	},
	"compute-zone": func(p, n string) string {
		return fmt.Sprintf("projects/%s/zones/%s", p, n)
	},
	"compute-region": func(p, n string) string {
		return fmt.Sprintf("projects/%s/regions/%s", p, n)
	},
	"compute-zone-operation": func(p, n string) string {
		z, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/zones/%s/operations/%s", p, z, op)
	},
	"compute-region-operation": func(p, n string) string {
		r, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/regions/%s/operations/%s", p, r, op)
	},
	"compute-global-operation": func(p, n string) string {
		return fmt.Sprintf("projects/%s/global/operations/%s", p, n)
	},
	// Service Usage v1 — a service is "projects/{project}/services/{service}";
	// the parent is "projects/{project}", and mutations return a globally-named
	// google.longrunning Operation "operations/{id}".
	"serviceusage-service": func(p, n string) string {
		return fmt.Sprintf("projects/%s/services/%s", p, n)
	},
	"serviceusage-parent": func(p, _ string) string {
		return fmt.Sprintf("projects/%s", p)
	},
	"serviceusage-operation": func(_, n string) string {
		return "operations/" + n
	},
	// Cloud Scheduler v1 — a job is
	// "projects/{project}/locations/{location}/jobs/{job}"; callers pass
	// "location/job".
	"scheduler-job": func(p, n string) string {
		loc, job := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/jobs/%s", p, loc, job)
	},
	// Cloud Run Admin v2 (run.googleapis.com) — a service is
	// "projects/{project}/locations/{location}/services/{service}" (callers pass
	// "location/service"), a revision nests under it (callers pass
	// "location/service/revision"), and a google.longrunning Operation is
	// "projects/{project}/locations/{location}/operations/{operation}" (callers
	// pass "location/operation"). Distinct resource types from the
	// cloud-function backing-service formatters above so the two surfaces can
	// evolve independently.
	"run-service": func(p, n string) string {
		loc, s := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s", p, loc, s)
	},
	"run-revision": func(p, n string) string {
		loc, s, r := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/services/%s/revisions/%s", p, loc, s, r)
	},
	"run-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// Google Kubernetes Engine (GKE) v1 — a cluster is
	// "projects/{project}/locations/{location}/clusters/{cluster}" (callers pass
	// "location/cluster") and the GKE Operation is
	// "projects/{project}/locations/{location}/operations/{operation}" (callers
	// pass "location/operation").
	"container-cluster": func(p, n string) string {
		loc, c := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s", p, loc, c)
	},
	"container-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// A GKE node pool nests under its cluster:
	// "projects/{project}/locations/{location}/clusters/{cluster}/nodePools/{pool}"
	// (callers pass "location/cluster/pool").
	"container-node-pool": func(p, n string) string {
		loc, rest := wfLoc(n)
		cluster, pool := rest, ""
		if i := strings.IndexByte(rest, '/'); i >= 0 {
			cluster, pool = rest[:i], rest[i+1:]
		}
		return fmt.Sprintf("projects/%s/locations/%s/clusters/%s/nodePools/%s", p, loc, cluster, pool)
	},
	// Cloud Tasks v2 — a queue is
	// "projects/{project}/locations/{location}/queues/{queue}" (callers pass
	// "location/queue") and a task nests under it (callers pass
	// "location/queue/task").
	"tasks-queue": func(p, n string) string {
		loc, q := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/queues/%s", p, loc, q)
	},
	"tasks-task": func(p, n string) string {
		loc, q, t := wfExec(n)
		return fmt.Sprintf("projects/%s/locations/%s/queues/%s/tasks/%s", p, loc, q, t)
	},
	// A Cloud Tasks long-running operation is location-scoped: callers pass
	// "location/operation" (the batchCreate/batchDelete LROs).
	"tasks-operation": func(p, n string) string {
		loc, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/operations/%s", p, loc, op)
	},
	// A Cloud Tasks CMEK config is location-scoped and has no id: callers pass
	// the location as the name.
	"tasks-cmek": func(p, n string) string {
		return fmt.Sprintf("projects/%s/locations/%s/cmekConfig", p, n)
	},
	// Cloud Resource Manager — a project's canonical v3 resource name is
	// "projects/{project}". The v1 REST API has no resource name (it identifies
	// a project by projectId), so callers pass the project id as the closure
	// project and the name is unused.
	"project": func(p, _ string) string {
		return "projects/" + p
	},
	// Cloud Resource Manager v3 project lifecycle mutations return a
	// google.longrunning Operation with the top-level name "operations/{id}"
	// (callers pass the bare operation id).
	"resourcemanager-operation": func(_, n string) string {
		return "operations/" + n
	},
	// Cloud Billing v1: the project↔billing-account association is a project
	// singleton, "projects/{project}/billingInfo" (ProjectBillingInfo.name), so
	// callers pass the project id as the closure project and the name is unused.
	"cloudbilling-project-info": func(p, _ string) string {
		return "projects/" + p + "/billingInfo"
	},
	// Cloud Logging v2 (gRPC and REST).
	"log": func(p, n string) string { return fmt.Sprintf("projects/%s/logs/%s", p, n) },
	// Cloud Monitoring v3 (gRPC and REST).
	"metric-descriptor": func(p, n string) string {
		return fmt.Sprintf("projects/%s/metricDescriptors/%s", p, n)
	},
	"alert-policy": func(p, n string) string { return fmt.Sprintf("projects/%s/alertPolicies/%s", p, n) },
	"notification-channel": func(p, n string) string {
		return fmt.Sprintf("projects/%s/notificationChannels/%s", p, n)
	},
	"notification-channel-descriptor": func(p, n string) string {
		return fmt.Sprintf("projects/%s/notificationChannelDescriptors/%s", p, n)
	},
	"monitored-resource-descriptor": func(p, n string) string {
		return fmt.Sprintf("projects/%s/monitoredResourceDescriptors/%s", p, n)
	},
	// Service Monitoring — callers pass the service id for a service, and
	// "serviceId/sloId" for a service-level objective.
	"monitoring-service": func(p, n string) string {
		return fmt.Sprintf("projects/%s/services/%s", p, n)
	},
	"monitoring-slo": func(p, n string) string {
		svc, id := svcSLO(n)
		return fmt.Sprintf("projects/%s/services/%s/serviceLevelObjectives/%s", p, svc, id)
	},
	// Cloud Monitoring v1 dashboards (REST-only). Callers pass the dashboard id.
	"monitoring-dashboard": func(p, n string) string {
		return fmt.Sprintf("projects/%s/dashboards/%s", p, n)
	},
	// Cloud Monitoring v3 uptime check configurations. Callers pass the check id.
	"monitoring-uptime-check": func(p, n string) string {
		return fmt.Sprintf("projects/%s/uptimeCheckConfigs/%s", p, n)
	},
	// Firestore Admin control plane (google.firestore.admin.v1).
	// A database name is "projects/{p}/databases/{db}" (callers pass the
	// database id).
	"firestore-database": func(p, n string) string {
		return fmt.Sprintf("projects/%s/databases/%s", p, n)
	},
	// A collection-group field nests under the database: callers pass
	// "database/collectionGroup/fieldPath" (the field path may contain dots but
	// never slashes).
	"firestore-field": func(p, n string) string {
		parts := strings.SplitN(n, "/", 3)
		if len(parts) < 3 {
			return n
		}
		return fmt.Sprintf("projects/%s/databases/%s/collectionGroups/%s/fields/%s", p, parts[0], parts[1], parts[2])
	},
	// A user creds resource: callers pass "database/userCredsId".
	"firestore-user-creds": func(p, n string) string {
		db, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/databases/%s/userCreds/%s", p, db, id)
	},
	// A backup schedule: callers pass "database/scheduleId".
	"firestore-backup-schedule": func(p, n string) string {
		db, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/databases/%s/backupSchedules/%s", p, db, id)
	},
	// A change stream is database-scoped: callers pass "database/streamId".
	"firestore-change-stream": func(p, n string) string {
		db, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/databases/%s/changeStreams/%s", p, db, id)
	},
	// A backup is location-scoped: callers pass "location/backupId".
	"firestore-backup": func(p, n string) string {
		loc, id := wfLoc(n)
		return fmt.Sprintf("projects/%s/locations/%s/backups/%s", p, loc, id)
	},
	// A Firestore Admin long-running operation is database-scoped: callers pass
	// "database/operationId".
	"firestore-operation": func(p, n string) string {
		db, op := wfLoc(n)
		return fmt.Sprintf("projects/%s/databases/%s/operations/%s", p, db, op)
	},
}

// ProjectNumber returns a synthesized, stable 12-digit decimal project number
// derived from the project ID via FNV-1a. The emulator has no real GCP project
// number, so the value is informational only — used for fields such as
// storage#bucket.projectNumber where the wire shape requires a number.
func ProjectNumber(project string) string {
	h := fnv.New64a()
	h.Write([]byte(project))
	return fmt.Sprintf("%012d", h.Sum64()%1_000_000_000_000)
}

// ProjectNumberFor returns the number a project reference is addressed by. A
// caller may address a project by id or (since Discovery's project parameter
// accepts both) by its number; an all-numeric reference is taken as the number
// itself, and anything else is the synthesized ProjectNumber(id). Compute and
// IAM both derive the Compute default service account from this value, so the
// rule lives here rather than in either service.
func ProjectNumberFor(project string) string {
	if numericProjectRef(project) {
		return project
	}
	return ProjectNumber(project)
}

// IsProjectNumber reports whether ref is an all-digit project-number
// reference. Every real project ID starts with a letter, so an all-digit
// reference is always a number (Discovery's project/parent parameters accept
// either form, e.g. "projects/123" where 123 is the project number).
func IsProjectNumber(ref string) bool {
	if ref == "" {
		return false
	}
	for i := 0; i < len(ref); i++ {
		if ref[i] < '0' || ref[i] > '9' {
			return false
		}
	}
	return true
}

// numericProjectRef reports whether project is an all-digit project number
// reference (real project numbers are at most 19 digits).
func numericProjectRef(project string) bool {
	return len(project) <= 19 && IsProjectNumber(project)
}

// ResourceID returns a function that formats GCP resource names for a project.
// Inject the result into NormalizedRequest.ResourceID at the gateway layer.
func ResourceID(project string) func(resourceType, name string) string {
	return func(resourceType, name string) string {
		if f, ok := formatters[resourceType]; ok {
			return f(project, name)
		}
		slog.Warn("gcp/resource.ResourceID: unknown resource type, returning name as-is",
			"resourceType", resourceType, "name", name)
		return name
	}
}

// svcSLO splits a "serviceId/sloId" name for the monitoring-slo formatter.
func svcSLO(name string) (service, id string) {
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return name, ""
}

// locOf splits a "location/keyRing[/cryptoKey]" name into its location part.
func locOf(name string) string {
	for i := 0; i < len(name); i++ {
		if name[i] == '/' {
			return name[:i]
		}
	}
	return "global"
}

// ringOf returns the keyRing segment of a "location/keyRing[/cryptoKey]" name.
func ringOf(name string) string {
	for i := 0; i < len(name); i++ {
		if name[i] == '/' {
			rest := name[i+1:]
			for j := 0; j < len(rest); j++ {
				if rest[j] == '/' {
					return rest[:j]
				}
			}
			return rest
		}
	}
	return name
}

// keyOf returns the cryptoKey segment of a "location/keyRing/cryptoKey" name.
func keyOf(name string) string {
	for i := 0; i < len(name); i++ {
		if name[i] == '/' {
			rest := name[i+1:]
			for j := 0; j < len(rest); j++ {
				if rest[j] == '/' {
					return rest[j+1:]
				}
			}
			return ""
		}
	}
	return ""
}

// parts4 splits a "location/keyRing/cryptoKey/version" name.
func parts4(name string) (loc, ring, key, ver string) {
	parts := strings.Split(name, "/")
	switch len(parts) {
	case 4:
		return parts[0], parts[1], parts[2], parts[3]
	case 3:
		return parts[0], parts[1], parts[2], ""
	default:
		return "global", name, "", ""
	}
}

// fnLoc splits a "location/function" name. A name with no slash defaults the
// location to "-" (the GCP wildcard region).
func fnLoc(name string) (loc, fn string) {
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "-", name
}

// wfLoc splits a "location/workflow" name. A name with no slash defaults the
// location to "-".
func wfLoc(name string) (loc, wf string) {
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "-", name
}

// regionOf splits a "region/name" Dataproc name. A name with no slash
// defaults the region to "global".
func regionOf(name string) (region, id string) {
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "global", name
}

// wfExec splits a "location/workflow/execution" name.
func wfExec(name string) (loc, wf, ex string) {
	parts := strings.Split(name, "/")
	if len(parts) >= 3 {
		return parts[0], parts[1], parts[2]
	}
	if len(parts) == 2 {
		return parts[0], parts[1], ""
	}
	return "-", name, ""
}

// mkTriple splits "location/cluster/leaf" into its three parts, keeping any
// remaining slashes in the leaf (an acl id or consumer-group id may contain a
// "/").
func mkTriple(name string) (loc, cluster, leaf string) {
	parts := strings.SplitN(name, "/", 3)
	switch len(parts) {
	case 3:
		return parts[0], parts[1], parts[2]
	case 2:
		return parts[0], parts[1], ""
	default:
		return "-", name, ""
	}
}

// bqTableOf splits a "datasetId/tableId" name into its two segments. A name
// with no slash defaults the dataset to "-".
func bqTableOf(name string) (dataset, table string) {
	if i := strings.IndexByte(name, '/'); i >= 0 {
		return name[:i], name[i+1:]
	}
	return "-", name
}
