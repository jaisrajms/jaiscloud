// Package snapshotpolicy says what is data, rather than definition, among GCP
// resources for a resources-only export.
package snapshotpolicy

import "jaiscloud/internal/snapshottypes"

// Policy returns the GCP resources-only policy.
func Policy() snapshottypes.ResourcePolicy {
	drop := snapshottypes.ResourceRule{Drop: true}
	return snapshottypes.ResourcePolicy{
		CodeBuckets: []string{"functions-source"},
		// Operation histories and request caches.
		Records: map[string]snapshottypes.ResourceRule{
			"gcp_alloydb_operation":         drop,
			"gcp_cloudsql_operation":        drop,
			"gcp_compute_operation":         drop,
			"gcp_compute_request_id":        drop,
			"gcp_dns_change":                drop,
			"gcp_dns_operation":             drop,
			"gcp_resourcemanager_operation": drop,
			"gcp_serviceusage_operation":    drop,
		},
	}
}
