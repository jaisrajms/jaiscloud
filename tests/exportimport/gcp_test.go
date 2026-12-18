package exportimport_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/datastore"
	logging "cloud.google.com/go/logging/apiv2"
	loggingpb "cloud.google.com/go/logging/apiv2/loggingpb"
	"cloud.google.com/go/logging/logadmin"
	monitoring "cloud.google.com/go/monitoring/apiv3"
	monitoringpb "cloud.google.com/go/monitoring/apiv3/v2/monitoringpb"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	metricpb "google.golang.org/genproto/googleapis/api/metric"
	monitoredrespb "google.golang.org/genproto/googleapis/api/monitoredres"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/stretchr/testify/require"
)

const gcpProject = "rt-proj"
const gcpLocation = "us-central1"

var expectedGCPStores = []string{
	"resources",
	"gcs_objects",
	"pubsub_messages",
	"secrets",
	"keys",
	"firestore_documents",
	"datastore_entities",
	"functions",
	"workflows",
	"dataproc",
	"managedkafka",
	"metastore",
	"iceberg",
	"hms",
	"bigquery",
	"log_entries",
	"monitoring",
	"eventarc",
	"scheduler",
	"tasks",
	"container",
	"run",
}

type resourceCheck struct {
	name   string
	verify func(t *testing.T, s *server)
	gone   func(t *testing.T, s *server)
}

func seedAllGCP(t *testing.T, s *server, sfx string) []resourceCheck {
	t.Helper()
	s.reset()
	seeds := []func(*testing.T, *server, string) resourceCheck{
		seedGCPGCS,
		seedGCPPubSub,
		seedGCPSecretManager,
		seedGCPKMS,
		seedGCPIAM,
		seedGCPBigQuery,
		seedGCPDataproc,
		seedGCPCloudDNS,
		seedGCPCloudSQL,
		seedGCPAlloyDB,
		seedGCPCompute,
		seedGCPContainer,
		seedGCPEventarc,
		seedGCPFirestore,
		seedGCPFunctions,
		seedGCPWorkflows,
		seedGCPWorkflowExecutions,
		seedGCPManagedKafka,
		seedGCPMemorystore,
		seedGCPMetastore,
		seedGCPRun,
		seedGCPScheduler,
		seedGCPTasks,
		seedGCPDatastore,
		seedGCPLogging,
		seedGCPMonitoring,
		seedGCPIceberg,
	}
	out := make([]resourceCheck, 0, len(seeds))
	for _, fn := range seeds {
		out = append(out, fn(t, s, sfx))
	}
	return out
}

func TestGCPExportImportAllResources(t *testing.T) {
	for _, mode := range allModes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			s := startServer(t, "gcp", mode)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			checks := seedAllGCP(t, s, sfx)

			tarball, env := s.export()
			requireStoresPresent(t, env, "gcp", expectedGCPStores)

			// A non-empty instance refuses a plain import.
			require.Equal(t, http.StatusConflict, s.importTarball(tarball, ""),
				"import into a non-empty instance must be rejected")

			// reset_first=true on a populated instance must wipe and replace all
			// state in one import.
			require.Equal(t, http.StatusOK, s.importTarball(tarball, "?reset_first=true"),
				"reset_first import on a populated instance must succeed")
			for _, c := range checks {
				t.Run(c.name+"/restored", func(t *testing.T) { c.verify(t, s) })
			}

			s.reset()
			for _, c := range checks {
				if c.gone != nil {
					t.Run(c.name+"/gone-after-reset", func(t *testing.T) { c.gone(t, s) })
				}
			}
		})
	}
}

func TestGCPWrappedKEKExportImport(t *testing.T) {
	kek := testKEK(0x11)
	wrongKEK := testKEK(0x22)
	for _, mode := range allModes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			src := startServerWithEnv(t, "gcp", mode, "JAISCLOUD_KMS_MASTER_KEY="+kek)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			kmsCheck := seedGCPKMS(t, src, sfx)
			kmsCheck.verify(t, src)
			tarball, env := src.export()
			require.NotEmpty(t, env.KEKFingerprint)
			src.Stop()

			wrong := startServerWithEnv(t, "gcp", mode, "JAISCLOUD_KMS_MASTER_KEY="+wrongKEK)
			require.Equal(t, http.StatusConflict, wrong.importTarball(tarball, ""),
				"import with a different KEK must be rejected")
			wrong.Stop()

			dst := startServerWithEnv(t, "gcp", mode, "JAISCLOUD_KMS_MASTER_KEY="+kek)
			require.Equal(t, http.StatusOK, dst.importTarball(tarball, ""),
				"import with the same KEK into a fresh instance must succeed")
			kmsCheck.verify(t, dst)
		})
	}
}

func TestGCPFileModeRestartPreservesStateAndKMS(t *testing.T) {
	for _, tc := range []struct {
		name string
		kek  string
	}{
		{name: "plaintext-dek", kek: ""},
		{name: "wrapped-dek", kek: testKEK(0x33)},
	} {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var s *server
			if tc.kek == "" {
				s = startServer(t, "gcp", modeFile)
			} else {
				s = startServerWithEnv(t, "gcp", modeFile, "JAISCLOUD_KMS_MASTER_KEY="+tc.kek)
			}
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			kmsCheck := seedGCPKMS(t, s, sfx)
			gcsCheck := seedGCPGCS(t, s, sfx)
			bqCheck := seedGCPBigQuery(t, s, sfx)
			for _, c := range []resourceCheck{kmsCheck, gcsCheck, bqCheck} {
				c := c
				t.Run(c.name+"/before-restart", func(t *testing.T) { c.verify(t, s) })
			}
			s.Restart(t)
			for _, c := range []resourceCheck{kmsCheck, gcsCheck, bqCheck} {
				c := c
				t.Run(c.name+"/after-restart", func(t *testing.T) { c.verify(t, s) })
			}
		})
	}
}

func TestGCPImportIntoFreshInstance(t *testing.T) {
	for _, mode := range allModes {
		mode := mode
		t.Run(mode, func(t *testing.T) {
			src := startServer(t, "gcp", mode)
			sfx := fmt.Sprintf("%d", time.Now().UnixNano()%1_000_000_000)
			checks := seedAllGCP(t, src, sfx)
			tarball, env := src.export()
			requireStoresPresent(t, env, "gcp", expectedGCPStores)
			src.Stop()

			// Fresh process, fresh data-dir/blob-dir/schema (or fresh ephemeral
			// process): nothing from src is reachable except the exported tar.
			dst := startServer(t, "gcp", mode)
			require.Equal(t, http.StatusOK, dst.importTarball(tarball, ""),
				"import into an empty fresh instance must succeed")
			for _, c := range checks {
				t.Run(c.name+"/restored-in-fresh-instance", func(t *testing.T) { c.verify(t, dst) })
			}
		})
	}
}

func gcpDo(t *testing.T, s *server, method, path string, body any) (int, []byte) {
	t.Helper()
	return s.doJSON(method, path, body)
}

func gcpMust(t *testing.T, s *server, method, path string, body any) []byte {
	t.Helper()
	code, resp := gcpDo(t, s, method, path, body)
	require.Equalf(t, http.StatusOK, code, "gcp %s %s: %s", method, path, truncate(string(resp)))
	return resp
}

func gcpExpectStatus(t *testing.T, s *server, method, path string, body any, want int) {
	t.Helper()
	code, resp := gcpDo(t, s, method, path, body)
	require.Equalf(t, want, code, "gcp %s %s: %s", method, path, truncate(string(resp)))
}

func gcpGetStatus(t *testing.T, s *server, path string) int {
	t.Helper()
	code, _ := gcpDo(t, s, "GET", path, nil)
	return code
}

func seedGCPGCS(t *testing.T, s *server, sfx string) resourceCheck {
	bucket := "rt-bucket-" + sfx
	object := "dir/hello-" + sfx + ".txt"
	const content = "gcp-object-payload-" + "gcs"
	gcpMust(t, s, "POST", "/storage/v1/b?project="+gcpProject, map[string]any{
		"name": bucket, "labels": map[string]string{"suite": "exportimport"},
	})
	code, resp := s.do("POST", "/upload/storage/v1/b/"+bucket+"/o?uploadType=media&name="+url.QueryEscape(object),
		[]byte(content), "text/plain")
	require.Equalf(t, http.StatusOK, code, "upload object: %s", resp)

	return resourceCheck{
		name: "gcs",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", "/storage/v1/b/"+bucket, nil))
			require.Contains(t, b, `"suite"`)
			require.Contains(t, b, `"exportimport"`)
			code, meta := gcpDo(t, s, "GET", "/storage/v1/b/"+bucket+"/o/"+url.QueryEscape(object), nil)
			require.Equalf(t, http.StatusOK, code, "get object metadata: %s", meta)
			require.Contains(t, string(meta), object)
			code, media := gcpDo(t, s, "GET", "/storage/v1/b/"+bucket+"/o/"+url.QueryEscape(object)+"?alt=media", nil)
			require.Equalf(t, http.StatusOK, code, "get object media: %s", media)
			require.Equal(t, content, string(media))
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", "/storage/v1/b/"+bucket, nil, http.StatusNotFound)
		},
	}
}

func seedGCPPubSub(t *testing.T, s *server, sfx string) resourceCheck {
	topic := "rt-topic-" + sfx
	sub := "rt-sub-" + sfx
	topicName := "projects/" + gcpProject + "/topics/" + topic
	payload := base64.StdEncoding.EncodeToString([]byte("pubsub-payload-" + sfx))

	gcpMust(t, s, "PUT", "/v1/projects/"+gcpProject+"/topics/"+topic, "{}")
	gcpMust(t, s, "PUT", "/v1/projects/"+gcpProject+"/subscriptions/"+sub+"?subscriptionId="+sub,
		map[string]any{"topic": topicName})
	gcpMust(t, s, "POST", "/v1/projects/"+gcpProject+"/topics/"+topic+":publish",
		map[string]any{"messages": []any{map[string]any{"data": payload}}})

	pulled := func(t *testing.T, s *server) string {
		body := gcpMust(t, s, "POST", "/v1/projects/"+gcpProject+"/subscriptions/"+sub+":pull",
			map[string]any{"maxMessages": 10})
		return string(body)
	}
	return resourceCheck{
		name: "pubsub",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", "/v1/projects/"+gcpProject+"/topics/"+topic, nil))
			require.Contains(t, b, topicName)
			b = string(gcpMust(t, s, "GET", "/v1/projects/"+gcpProject+"/subscriptions/"+sub, nil))
			require.Contains(t, b, topicName)
			require.Contains(t, pulled(t, s), payload, "published message must survive export/import")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", "/v1/projects/"+gcpProject+"/topics/"+topic, nil, http.StatusNotFound)
			gcpExpectStatus(t, s, "GET", "/v1/projects/"+gcpProject+"/subscriptions/"+sub, nil, http.StatusNotFound)
		},
	}
}

func seedGCPSecretManager(t *testing.T, s *server, sfx string) resourceCheck {
	secret := "rt-secret-" + sfx
	const value = "super-secret-value-" + "rt"
	gcpMust(t, s, "POST", "/v1/projects/"+gcpProject+"/secrets?secretId="+secret, map[string]any{
		"replication": map[string]any{"automatic": map[string]any{}},
		"labels":      map[string]string{"env": "rt"},
		"annotations": map[string]string{"note": "keep-me"},
	})
	gcpMust(t, s, "POST", "/v1/projects/"+gcpProject+"/secrets/"+secret+":addVersion",
		map[string]any{"payload": map[string]any{"data": base64.StdEncoding.EncodeToString([]byte(value))}})
	return resourceCheck{
		name: "secretmanager",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", "/v1/projects/"+gcpProject+"/secrets/"+secret, nil))
			require.Contains(t, b, `"env"`)
			require.Contains(t, b, `"keep-me"`)
			access := gcpMust(t, s, "GET", "/v1/projects/"+gcpProject+"/secrets/"+secret+"/versions/1:access", nil)
			var got struct {
				Payload struct {
					Data string `json:"data"`
				} `json:"payload"`
			}
			require.NoError(t, json.Unmarshal(access, &got))
			raw, err := base64.StdEncoding.DecodeString(got.Payload.Data)
			require.NoError(t, err)
			require.Equal(t, value, string(raw))
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", "/v1/projects/"+gcpProject+"/secrets/"+secret, nil, http.StatusNotFound)
		},
	}
}

func seedGCPKMS(t *testing.T, s *server, sfx string) resourceCheck {
	kr := "rt-kr-" + sfx
	key := "rt-key-" + sfx
	base := "/v1/projects/" + gcpProject + "/locations/global/keyRings/" + kr
	gcpMust(t, s, "POST", "/v1/projects/"+gcpProject+"/locations/global/keyRings?keyRingId="+kr, "{}")
	gcpMust(t, s, "POST", base+"/cryptoKeys?cryptoKeyId="+key, map[string]any{
		"purpose": "ENCRYPT_DECRYPT", "labels": map[string]string{"suite": "exportimport"},
	})
	const plaintext = "kms-round-trip-plaintext"
	encResp := gcpMust(t, s, "POST", base+"/cryptoKeys/"+key+":encrypt",
		map[string]any{"plaintext": base64.StdEncoding.EncodeToString([]byte(plaintext))})
	var enc struct {
		Ciphertext string `json:"ciphertext"`
	}
	require.NoError(t, json.Unmarshal(encResp, &enc))
	require.NotEmpty(t, enc.Ciphertext)
	return resourceCheck{
		name: "kms",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", base, nil))
			require.Contains(t, b, kr)
			b = string(gcpMust(t, s, "GET", base+"/cryptoKeys/"+key, nil))
			require.Contains(t, b, `"suite"`)
			require.Contains(t, b, `"exportimport"`)
			decResp := gcpMust(t, s, "POST", base+"/cryptoKeys/"+key+":decrypt",
				map[string]any{"ciphertext": enc.Ciphertext})
			var dec struct {
				Plaintext string `json:"plaintext"`
			}
			require.NoError(t, json.Unmarshal(decResp, &dec))
			raw, err := base64.StdEncoding.DecodeString(dec.Plaintext)
			require.NoError(t, err, "decrypt returned %s", decResp)
			require.Equal(t, plaintext, string(raw))
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", base, nil, http.StatusNotFound)
		},
	}
}

func seedGCPIAM(t *testing.T, s *server, sfx string) resourceCheck {
	sa := "rt-sa-" + sfx
	email := sa + "@" + gcpProject + ".iam.gserviceaccount.com"
	gcpMust(t, s, "POST", "/v1/projects/"+gcpProject+"/serviceAccounts", map[string]any{
		"accountId": sa,
		"serviceAccount": map[string]any{
			"displayName": "Export Import SA",
		},
	})
	return resourceCheck{
		name: "iam",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", "/v1/projects/"+gcpProject+"/serviceAccounts/"+email, nil))
			require.Contains(t, b, email)
			require.Contains(t, b, "Export Import SA")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", "/v1/projects/"+gcpProject+"/serviceAccounts/"+email, nil, http.StatusNotFound)
		},
	}
}

func seedGCPBigQuery(t *testing.T, s *server, sfx string) resourceCheck {
	ds := "rt_ds_" + sfx
	tbl := "t_" + sfx
	base := "/bigquery/v2/projects/" + gcpProject + "/datasets"
	gcpMust(t, s, "POST", base, map[string]any{
		"datasetReference": map[string]any{"projectId": gcpProject, "datasetId": ds},
		"labels":           map[string]string{"suite": "exportimport"},
	})
	tables := base + "/" + ds + "/tables"
	gcpMust(t, s, "POST", tables, map[string]any{
		"tableReference": map[string]any{"projectId": gcpProject, "datasetId": ds, "tableId": tbl},
		"schema": map[string]any{"fields": []any{
			map[string]any{"name": "id", "type": "INTEGER", "mode": "NULLABLE"},
			map[string]any{"name": "name", "type": "STRING", "mode": "NULLABLE"},
		}},
	})
	gcpMust(t, s, "POST", tables+"/"+tbl+"/insertAll", map[string]any{
		"rows": []any{
			map[string]any{"insertId": "1", "json": map[string]any{"id": 1, "name": "alice"}},
			map[string]any{"insertId": "2", "json": map[string]any{"id": 2, "name": "bob"}},
		},
	})
	return resourceCheck{
		name: "bigquery",
		verify: func(t *testing.T, s *server) {
			gcpMust(t, s, "GET", base+"/"+ds, nil)
			b := string(gcpMust(t, s, "GET", tables+"/"+tbl, nil))
			require.Contains(t, b, tbl)
			q := gcpMust(t, s, "POST", "/bigquery/v2/projects/"+gcpProject+"/queries", map[string]any{
				"query":        fmt.Sprintf("SELECT name FROM `%s.%s.%s` ORDER BY id", gcpProject, ds, tbl),
				"useLegacySql": false,
			})
			require.Contains(t, string(q), "alice")
			require.Contains(t, string(q), "bob")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", base+"/"+ds, nil, http.StatusNotFound)
		},
	}
}

func gcpPollOperation(t *testing.T, s *server, op map[string]any) map[string]any {
	t.Helper()
	name, _ := op["name"].(string)
	require.NotEmpty(t, name, "operation missing name: %v", op)
	path := name
	if !strings.HasPrefix(path, "/") {
		if strings.HasPrefix(path, "operations/") {
			path = "/v1/" + path
		} else {
			path = "/v1/" + path
		}
	}
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		code, body := gcpDo(t, s, "GET", path, nil)
		if code == http.StatusOK {
			var cur map[string]any
			if json.Unmarshal(body, &cur) == nil {
				if done, _ := cur["done"].(bool); done {
					resp, _ := cur["response"].(map[string]any)
					return resp
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("operation %s did not complete", name)
	return nil
}

func seedGCPDataproc(t *testing.T, s *server, sfx string) resourceCheck {
	cluster := "rt-cluster-" + sfx
	base := "/v1/projects/" + gcpProject + "/regions/" + gcpLocation
	resp := gcpMust(t, s, "POST", base+"/clusters", map[string]any{
		"projectId": gcpProject, "clusterName": cluster,
		"config": map[string]any{"gceClusterConfig": map[string]any{"zoneUri": gcpLocation + "-a"}},
	})
	var op map[string]any
	require.NoError(t, json.Unmarshal(resp, &op))
	gcpPollOperation(t, s, op)
	return resourceCheck{
		name: "dataproc",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", base+"/clusters/"+cluster, nil))
			require.Contains(t, b, cluster)
			require.Contains(t, b, "RUNNING")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", base+"/clusters/"+cluster, nil, http.StatusNotFound)
		},
	}
}

func seedGCPCloudDNS(t *testing.T, s *server, sfx string) resourceCheck {
	zone := "rt-zone-" + sfx
	post := "/dns/v1/projects/" + gcpProject + "/managedZones"
	gcpMust(t, s, "POST", post, map[string]any{"name": zone, "dnsName": zone + ".example.com."})
	return resourceCheck{
		name: "clouddns",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", post+"/"+zone, nil))
			require.Contains(t, b, zone)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", post+"/"+zone, nil, http.StatusNotFound)
		},
	}
}

func seedGCPCloudSQL(t *testing.T, s *server, sfx string) resourceCheck {
	inst := "rt-sql-" + sfx
	post := "/sql/v1beta4/projects/" + gcpProject + "/instances"
	gcpMust(t, s, "POST", post, map[string]any{
		"name": inst, "region": gcpLocation, "databaseVersion": "MYSQL_8_0",
		"settings": map[string]any{"tier": "db-n1-standard-1"},
	})
	return resourceCheck{
		name: "cloudsql",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", post+"/"+inst, nil))
			require.Contains(t, b, inst)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", post+"/"+inst, nil, http.StatusNotFound)
		},
	}
}

func seedGCPAlloyDB(t *testing.T, s *server, sfx string) resourceCheck {
	cluster := "rt-adb-" + sfx
	post := "/v1/projects/" + gcpProject + "/locations/" + gcpLocation + "/clusters"
	gcpMust(t, s, "POST", post+"?clusterId="+cluster, map[string]any{
		"clusterType": "PRIMARY", "databaseVersion": "POSTGRES_15",
	})
	get := post + "/" + cluster
	return resourceCheck{
		name: "alloydb",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, cluster)
			require.Contains(t, b, `"state":"READY"`)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPCompute(t *testing.T, s *server, sfx string) resourceCheck {
	net := "rt-net-" + sfx
	post := "/compute/v1/projects/" + gcpProject + "/global/networks"
	gcpMust(t, s, "POST", post, map[string]any{"name": net, "autoCreateSubnetworks": false})
	return resourceCheck{
		name: "compute",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", post+"/"+net, nil))
			require.Contains(t, b, net)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", post+"/"+net, nil, http.StatusNotFound)
		},
	}
}

func seedGCPContainer(t *testing.T, s *server, sfx string) resourceCheck {
	cluster := "rt-gke-" + sfx
	post := "/container/v1/projects/" + gcpProject + "/locations/" + gcpLocation + "/clusters"
	gcpMust(t, s, "POST", post, map[string]any{
		"cluster": map[string]any{"name": cluster, "initialNodeCount": 1},
	})
	return resourceCheck{
		name: "container",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", post+"/"+cluster, nil))
			require.Contains(t, b, cluster)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", post+"/"+cluster, nil, http.StatusNotFound)
		},
	}
}

func seedGCPEventarc(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-trig-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/triggers", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post+"?triggerId="+url.QueryEscape(id), map[string]any{
		"destination":  map[string]any{"cloudRun": map[string]any{"service": "svc", "region": gcpLocation}},
		"eventFilters": []any{map[string]any{"attribute": "type", "value": "google.cloud.pubsub.topic.v1.messagePublished"}},
	})
	get := post + "/" + id
	return resourceCheck{
		name: "eventarc",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPFirestore(t *testing.T, s *server, sfx string) resourceCheck {
	coll := "rt-coll-" + sfx
	doc := "rt-doc-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/databases/(default)/documents/%s", gcpProject, coll)
	gcpMust(t, s, "POST", post+"?documentId="+url.QueryEscape(doc), map[string]any{
		"fields": map[string]any{
			"name":  map[string]any{"stringValue": "firestore-value"},
			"count": map[string]any{"integerValue": "42"},
		},
	})
	get := post + "/" + doc
	return resourceCheck{
		name: "firestore",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, "firestore-value")
			require.Contains(t, b, "42")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPFunctions(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-fn-" + sfx
	name := fmt.Sprintf("projects/%s/locations/%s/functions/%s", gcpProject, gcpLocation, id)
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/functions?functionId=%s", gcpProject, gcpLocation, url.QueryEscape(id))
	resp := gcpMust(t, s, "POST", post, map[string]any{
		"name": name, "runtime": "nodejs20", "entryPoint": "helloWorld",
		"environmentVariables": map[string]string{"SUITE": "exportimport"},
	})
	var op struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(resp, &op))
	get := fmt.Sprintf("/v1/projects/%s/locations/%s/functions/%s", gcpProject, gcpLocation, id)
	return resourceCheck{
		name: "functions",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
			require.Contains(t, b, "nodejs20")
			require.Contains(t, b, "exportimport")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPWorkflows(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-wf-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/workflows", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post+"?workflowId="+url.QueryEscape(id), map[string]any{
		"sourceContents": "main:\n  steps:\n    - done:\n        return: \"ok\"\n",
		"labels":         map[string]string{"suite": "exportimport"},
	})
	get := post + "/" + id
	return resourceCheck{
		name: "workflows",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
			require.Contains(t, b, "main:")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPWorkflowExecutions(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-wfexec-" + sfx
	wf := fmt.Sprintf("/v1/projects/%s/locations/%s/workflows", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", wf+"?workflowId="+url.QueryEscape(id), map[string]any{
		"sourceContents": "main:\n  steps:\n    - done:\n        return: \"ok\"\n",
	})
	resp := gcpMust(t, s, "POST", wf+"/"+id+"/executions", map[string]any{"argument": "{}"})
	var created struct {
		Name string `json:"name"`
	}
	require.NoError(t, json.Unmarshal(resp, &created))
	require.NotEmpty(t, created.Name)
	get := "/v1/" + created.Name
	return resourceCheck{
		name: "workflowexecutions",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, created.Name)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPManagedKafka(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-kafka-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/clusters", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post+"?clusterId="+url.QueryEscape(id), map[string]any{
		"capacityConfig": map[string]any{"vcpuCount": 3, "memoryBytes": 3221225472},
	})
	get := post + "/" + id
	return resourceCheck{
		name: "managedkafka",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPMemorystore(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-redis-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/instances", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post+"?instanceId="+url.QueryEscape(id), map[string]any{
		"tier": "BASIC", "memorySizeGb": 1, "redisVersion": "REDIS_7_0",
	})
	get := post + "/" + id
	return resourceCheck{
		name: "memorystore",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPMetastore(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-ms-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/services", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post+"?serviceId="+url.QueryEscape(id), map[string]any{
		"hiveMetastoreConfig": map[string]any{"version": "3.1.2"},
	})
	get := post + "/" + id
	return resourceCheck{
		name: "metastore",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPRun(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-run-" + sfx
	post := fmt.Sprintf("/v2/projects/%s/locations/%s/services", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post+"?serviceId="+url.QueryEscape(id), map[string]any{
		"template": map[string]any{
			"containers": []any{map[string]any{"image": "us-docker.pkg.dev/cloudrun/container/hello"}},
		},
	})
	get := post + "/" + id
	return resourceCheck{
		name: "run",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
			require.Contains(t, b, "us-docker.pkg.dev/cloudrun/container/hello")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPScheduler(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-sched-" + sfx
	post := fmt.Sprintf("/v1/projects/%s/locations/%s/jobs", gcpProject, gcpLocation)
	name := fmt.Sprintf("projects/%s/locations/%s/jobs/%s", gcpProject, gcpLocation, id)
	gcpMust(t, s, "POST", post, map[string]any{
		"name": name, "schedule": "* * * * *", "timeZone": "UTC",
		"httpTarget": map[string]any{"uri": "http://example.test/hook", "httpMethod": "GET"},
	})
	get := post + "/" + id
	return resourceCheck{
		name: "scheduler",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", get, nil))
			require.Contains(t, b, id)
			require.Contains(t, b, "http://example.test/hook")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", get, nil, http.StatusNotFound)
		},
	}
}

func seedGCPTasks(t *testing.T, s *server, sfx string) resourceCheck {
	id := "rt-tasks-" + sfx
	queuePath := fmt.Sprintf("/v2/projects/%s/locations/%s/queues/%s", gcpProject, gcpLocation, id)
	post := fmt.Sprintf("/v2/projects/%s/locations/%s/queues", gcpProject, gcpLocation)
	gcpMust(t, s, "POST", post, map[string]any{
		"name": fmt.Sprintf("projects/%s/locations/%s/queues/%s", gcpProject, gcpLocation, id),
	})
	taskID := "task-" + sfx
	taskPath := queuePath + "/tasks/" + taskID
	gcpMust(t, s, "POST", queuePath+"/tasks", map[string]any{
		"name":        fmt.Sprintf("projects/%s/locations/%s/queues/%s/tasks/%s", gcpProject, gcpLocation, id, taskID),
		"httpRequest": map[string]any{"url": "http://example.test/hook", "httpMethod": "GET"},
	})
	cmekPath := fmt.Sprintf("/v2/projects/%s/locations/%s/cmekConfig", gcpProject, gcpLocation)
	kmsKey := fmt.Sprintf("projects/%s/locations/global/keyRings/rt/cryptoKeys/tasks", gcpProject)
	gcpMust(t, s, "PATCH", cmekPath, map[string]any{"kmsKey": kmsKey})
	return resourceCheck{
		name: "tasks",
		verify: func(t *testing.T, s *server) {
			require.Contains(t, string(gcpMust(t, s, "GET", queuePath, nil)), id)
			require.Contains(t, string(gcpMust(t, s, "GET", taskPath, nil)), taskID)
			require.Contains(t, string(gcpMust(t, s, "GET", cmekPath, nil)), kmsKey)
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", queuePath, nil, http.StatusNotFound)
		},
	}
}

func gcpDialGRPC(t *testing.T, addr string) *grpc.ClientConn {
	t.Helper()
	conn, err := grpc.NewClient(addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	require.NoError(t, err)
	return conn
}

func seedGCPDatastore(t *testing.T, s *server, sfx string) resourceCheck {
	type rtTask struct {
		Description string
		Priority    int
	}
	key := datastore.NameKey("ExportImportTask", "task-"+sfx, nil)
	seed := func(t *testing.T, s *server) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn := gcpDialGRPC(t, s.grpcAddr)
		defer conn.Close()
		c, err := datastore.NewClient(ctx, gcpProject, option.WithGRPCConn(conn))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.Put(ctx, key, &rtTask{Description: "seeded-" + sfx, Priority: 7})
		require.NoError(t, err)
	}
	seed(t, s)
	return resourceCheck{
		name: "datastore",
		verify: func(t *testing.T, s *server) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			conn := gcpDialGRPC(t, s.grpcAddr)
			defer conn.Close()
			c, err := datastore.NewClient(ctx, gcpProject, option.WithGRPCConn(conn))
			require.NoError(t, err)
			defer c.Close()
			var got rtTask
			require.NoError(t, c.Get(ctx, key, &got))
			require.Equal(t, "seeded-"+sfx, got.Description)
			require.Equal(t, 7, got.Priority)
		},
		gone: func(t *testing.T, s *server) {
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			conn := gcpDialGRPC(t, s.grpcAddr)
			defer conn.Close()
			c, err := datastore.NewClient(ctx, gcpProject, option.WithGRPCConn(conn))
			require.NoError(t, err)
			defer c.Close()
			var got rtTask
			err = c.Get(ctx, key, &got)
			require.Error(t, err)
		},
	}
}

func seedGCPLogging(t *testing.T, s *server, sfx string) resourceCheck {
	logName := "projects/" + gcpProject + "/logs/rt-log-" + sfx
	metricName := "rt-metric-" + sfx
	payload := "rt-log-entry-" + sfx

	writeEntry := func(t *testing.T, s *server) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn := gcpDialGRPC(t, s.grpcAddr)
		defer conn.Close()
		c, err := logging.NewClient(ctx, option.WithGRPCConn(conn))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.WriteLogEntries(ctx, &loggingpb.WriteLogEntriesRequest{
			Entries: []*loggingpb.LogEntry{{
				LogName: logName,
				Payload: &loggingpb.LogEntry_TextPayload{TextPayload: payload},
			}},
		})
		require.NoError(t, err)
	}
	createMetric := func(t *testing.T, s *server) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn := gcpDialGRPC(t, s.grpcAddr)
		defer conn.Close()
		c, err := logging.NewMetricsClient(ctx, option.WithGRPCConn(conn))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.CreateLogMetric(ctx, &loggingpb.CreateLogMetricRequest{
			Parent: "projects/" + gcpProject,
			Metric: &loggingpb.LogMetric{Name: metricName, Filter: "severity>=ERROR"},
		})
		require.NoError(t, err)
	}
	logCount := func(t *testing.T, s *server) int {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn := gcpDialGRPC(t, s.grpcAddr)
		defer conn.Close()
		c, err := logadmin.NewClient(ctx, gcpProject, option.WithGRPCConn(conn))
		require.NoError(t, err)
		defer c.Close()
		it := c.Entries(ctx, logadmin.Filter(fmt.Sprintf("logName=%q", logName)))
		n := 0
		for {
			if _, err := it.Next(); err != nil {
				if err == iterator.Done {
					break
				}
				require.NoError(t, err)
			}
			n++
		}
		return n
	}
	metricPresent := func(t *testing.T, s *server) bool {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn := gcpDialGRPC(t, s.grpcAddr)
		defer conn.Close()
		c, err := logging.NewMetricsClient(ctx, option.WithGRPCConn(conn))
		require.NoError(t, err)
		defer c.Close()
		_, err = c.GetLogMetric(ctx, &loggingpb.GetLogMetricRequest{
			MetricName: "projects/" + gcpProject + "/metrics/" + metricName,
		})
		if err == nil {
			return true
		}
		if status.Code(err) == codes.NotFound {
			return false
		}
		require.NoError(t, err)
		return false
	}
	writeEntry(t, s)
	createMetric(t, s)
	return resourceCheck{
		name: "logging",
		verify: func(t *testing.T, s *server) {
			require.Greater(t, logCount(t, s), 0)
			require.True(t, metricPresent(t, s))
		},
		gone: func(t *testing.T, s *server) {
			require.Zero(t, logCount(t, s))
			require.False(t, metricPresent(t, s))
		},
	}
}

func seedGCPMonitoring(t *testing.T, s *server, sfx string) resourceCheck {
	metricType := "custom.googleapis.com/exportimport/" + sfx
	const description = "exportimport descriptor " + "monitoring"
	const uptimeName = "exportimport-uptime"
	metricName := "projects/" + gcpProject + "/metricDescriptors/" + metricType

	clientOptions := func(t *testing.T, s *server) (context.Context, context.CancelFunc, *grpc.ClientConn) {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		conn := gcpDialGRPC(t, s.grpcAddr)
		return ctx, cancel, conn
	}
	create := func() {
		ctx, cancel, conn := clientOptions(t, s)
		defer cancel()
		defer conn.Close()
		c, err := monitoring.NewMetricClient(ctx, option.WithGRPCConn(conn), option.WithoutAuthentication())
		require.NoError(t, err)
		defer c.Close()
		_, err = c.CreateMetricDescriptor(ctx, &monitoringpb.CreateMetricDescriptorRequest{
			Name: "projects/" + gcpProject,
			MetricDescriptor: &metricpb.MetricDescriptor{
				Type: metricType, MetricKind: metricpb.MetricDescriptor_GAUGE,
				ValueType: metricpb.MetricDescriptor_DOUBLE, Unit: "1", Description: description,
			},
		})
		require.NoError(t, err)
	}
	createUptime := func() {
		ctx, cancel, conn := clientOptions(t, s)
		defer cancel()
		defer conn.Close()
		c, err := monitoring.NewUptimeCheckClient(ctx, option.WithGRPCConn(conn), option.WithoutAuthentication())
		require.NoError(t, err)
		defer c.Close()
		_, err = c.CreateUptimeCheckConfig(ctx, &monitoringpb.CreateUptimeCheckConfigRequest{
			Parent: "projects/" + gcpProject,
			UptimeCheckConfig: &monitoringpb.UptimeCheckConfig{
				DisplayName: uptimeName,
				Resource: &monitoringpb.UptimeCheckConfig_MonitoredResource{
					MonitoredResource: &monitoredrespb.MonitoredResource{
						Type: "uptime_url", Labels: map[string]string{"host": "rt.example.com"},
					},
				},
				CheckRequestType: &monitoringpb.UptimeCheckConfig_HttpCheck_{
					HttpCheck: &monitoringpb.UptimeCheckConfig_HttpCheck{Path: "/healthz"},
				},
				Timeout: durationpb.New(10 * time.Second),
				Period:  durationpb.New(60 * time.Second),
			},
		})
		require.NoError(t, err)
	}
	create()
	createUptime()
	return resourceCheck{
		name: "monitoring",
		verify: func(t *testing.T, s *server) {
			ctx, cancel, conn := clientOptions(t, s)
			defer cancel()
			defer conn.Close()
			c, err := monitoring.NewMetricClient(ctx, option.WithGRPCConn(conn), option.WithoutAuthentication())
			require.NoError(t, err)
			defer c.Close()
			got, err := c.GetMetricDescriptor(ctx, &monitoringpb.GetMetricDescriptorRequest{Name: metricName})
			require.NoError(t, err)
			require.Equal(t, metricType, got.GetType())
			require.Equal(t, description, got.GetDescription())

			uc, err := monitoring.NewUptimeCheckClient(ctx, option.WithGRPCConn(conn), option.WithoutAuthentication())
			require.NoError(t, err)
			defer uc.Close()
			it := uc.ListUptimeCheckConfigs(ctx, &monitoringpb.ListUptimeCheckConfigsRequest{Parent: "projects/" + gcpProject})
			found := false
			for {
				cfg, err := it.Next()
				if err == iterator.Done {
					break
				}
				require.NoError(t, err)
				if cfg.GetDisplayName() == uptimeName {
					require.Equal(t, "/healthz", cfg.GetHttpCheck().GetPath())
					found = true
					break
				}
			}
			require.True(t, found, "uptime check config must survive export/import")
		},
		gone: func(t *testing.T, s *server) {
			ctx, cancel, conn := clientOptions(t, s)
			defer cancel()
			defer conn.Close()
			c, err := monitoring.NewMetricClient(ctx, option.WithGRPCConn(conn), option.WithoutAuthentication())
			require.NoError(t, err)
			defer c.Close()
			_, err = c.GetMetricDescriptor(ctx, &monitoringpb.GetMetricDescriptorRequest{Name: metricName})
			require.Error(t, err)
			uc, err := monitoring.NewUptimeCheckClient(ctx, option.WithGRPCConn(conn), option.WithoutAuthentication())
			require.NoError(t, err)
			defer uc.Close()
			it := uc.ListUptimeCheckConfigs(ctx, &monitoringpb.ListUptimeCheckConfigsRequest{Parent: "projects/" + gcpProject})
			for {
				cfg, err := it.Next()
				if err == iterator.Done {
					break
				}
				require.NoError(t, err)
				require.NotEqual(t, uptimeName, cfg.GetDisplayName())
			}
		},
	}
}

func seedGCPIceberg(t *testing.T, s *server, sfx string) resourceCheck {
	ns := "rt_ns_" + sfx
	table := "rt_table_" + sfx
	gcpMust(t, s, "POST", "/iceberg/v1/namespaces", map[string]any{
		"namespace": []string{ns}, "properties": map[string]string{"owner": "exportimport"},
	})
	gcpMust(t, s, "POST", "/iceberg/v1/namespaces/"+ns+"/tables", map[string]any{
		"name": table, "location": "gs://warehouse/" + ns + "/" + table,
		"schema": map[string]any{
			"type": "struct",
			"fields": []any{
				map[string]any{"id": 1, "name": "id", "type": "long", "required": true},
				map[string]any{"id": 2, "name": "data", "type": "string", "required": false},
			},
		},
	})
	tablePath := "/iceberg/v1/namespaces/" + ns + "/tables/" + table
	return resourceCheck{
		name: "iceberg",
		verify: func(t *testing.T, s *server) {
			b := string(gcpMust(t, s, "GET", "/iceberg/v1/namespaces/"+ns, nil))
			require.Contains(t, b, "exportimport")
			b = string(gcpMust(t, s, "GET", tablePath, nil))
			require.Contains(t, b, table)
			require.Contains(t, b, "metadata-location")
		},
		gone: func(t *testing.T, s *server) {
			gcpExpectStatus(t, s, "GET", tablePath, nil, http.StatusNotFound)
		},
	}
}
