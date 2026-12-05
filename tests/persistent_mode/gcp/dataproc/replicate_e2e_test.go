//go:build dataproc_namespace_e2e

// Package dataproc_test is the real-Kubernetes gate for platform-reference
// replication. The platform overlay names its CA ConfigMap/Secret and extra
// Secret/ConfigMap volumes by name only; a per-cluster Dataproc namespace does
// not contain them, so the driver pod used to sit in Init with FailedMount. With
// JAISCLOUD_PLATFORM_REPLICATE_REFS=true the emulator must copy them into the
// cluster namespace before the driver pod is created.
//
// The test rolls the deployed emulator with TLS enabled and a Secret volume,
// creates a cluster, and proves:
//
//   - the namespace contains labelled copies of the CA ConfigMap and the Secret
//   - the driver reaches RUNNING and commits a streaming micro-batch (which
//     requires the init containers' mounts to have succeeded)
//   - no FailedMount event names the namespace
//
// Run with:
//
//	make test-dataproc-refs-k8s
//
// It is inert without a k3d cluster (requireK3d), and it restores the
// deployment's TLS/volume env on cleanup.
package dataproc_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/k8shelpers"
)

const (
	replicateSOURCECM     = "jaiscloud-ca-cert"
	replicateSourceSecret = "platform-extra"
	replicateEnvVar       = "JAISCLOUD_PLATFORM_VOLUMES"
	replicateVolumesJSON  = `[{"name":"platform-extra","secret":"platform-extra","mountPath":"/etc/platform-extra"}]`
)

// selfSignedCA returns a PEM-encoded self-signed CA certificate that the
// jvm-truststore/pem-bundle init containers can import.
func selfSignedCA(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "jaiscloud-e2e-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// applyPlatformSourceObjects writes the CA ConfigMap and the extra Secret into
// the emulator's namespace (the replication source), replacing any prior copy.
func applyPlatformSourceObjects(t *testing.T, certPEM []byte) {
	t.Helper()
	ns := namespace()
	dir := t.TempDir()
	path := filepath.Join(dir, "ca.crt")
	if err := os.WriteFile(path, certPEM, 0o644); err != nil {
		t.Fatalf("write ca.crt: %v", err)
	}
	if _, err := kubectlIn(ns, "delete", "configmap", replicateSOURCECM, "--ignore-not-found"); err != nil {
		t.Fatalf("delete configmap: %v", err)
	}
	if _, err := kubectlIn(ns, "create", "configmap", replicateSOURCECM, "--from-file=ca.crt="+path); err != nil {
		t.Fatalf("create configmap: %v", err)
	}
	if _, err := kubectlIn(ns, "delete", "secret", replicateSourceSecret, "--ignore-not-found"); err != nil {
		t.Fatalf("delete secret: %v", err)
	}
	if _, err := kubectlIn(ns, "create", "secret", "generic", replicateSourceSecret, "--from-literal=token=e2e-token"); err != nil {
		t.Fatalf("create secret: %v", err)
	}
}

// rollDeployment sets the platform overlay env and waits for the new pod.
func rollDeployment(t *testing.T, env ...string) {
	t.Helper()
	args := append([]string{"set", "env", "deployment/jaiscloud-gcp"}, env...)
	if _, err := kubectlIn(namespace(), args...); err != nil {
		t.Fatalf("set deployment env: %v", err)
	}
	if _, err := kubectlIn(namespace(), "rollout", "status", "deployment/jaiscloud-gcp", "--timeout=240s"); err != nil {
		t.Fatalf("rollout status: %v", err)
	}
}

func restoreDeployment(t *testing.T) {
	t.Helper()
	// Shipped defaults: TLS off, replication on, no extra volumes.
	rollDeployment(t,
		"JAISCLOUD_PLATFORM_TLS_ENABLED=false",
		"JAISCLOUD_PLATFORM_REPLICATE_REFS=true",
		replicateEnvVar+"-",
	)
}

// assertCopy asserts a copied object exists in ns and carries the replication
// label pointing at the source namespace.
func assertCopy(t *testing.T, ns, resource, name string) {
	t.Helper()
	out, err := kubectlIn(ns, "get", resource, name, "-o", "yaml")
	if err != nil {
		t.Fatalf("copied %s %s/%s missing: %v", resource, ns, name, err)
	}
	if !strings.Contains(out, "jaiscloud.io/replicated-from: "+namespace()) {
		t.Fatalf("copied %s %s/%s has no replicated-from label:\n%s", resource, ns, name, out)
	}
}

// assertNoFailedMount fails if the namespace logged a FailedMount event.
func assertNoFailedMount(t *testing.T, ns string) {
	t.Helper()
	out, err := kubectlIn(ns, "get", "events", "--field-selector", "reason=FailedMount", "-o", "name")
	if err != nil {
		// No events of that reason is a NotFound-free empty result; an error
		// here means the query itself failed, so surface it.
		t.Fatalf("query FailedMount events in %s: %v", ns, err)
	}
	if strings.TrimSpace(out) != "" {
		detail, _ := kubectlIn(ns, "get", "events", "--field-selector", "reason=FailedMount")
		t.Fatalf("FailedMount event in %s:\n%s\n%s", ns, out, detail)
	}
}

func TestDataprocReplicateRefsK3d(t *testing.T) {
	if os.Getenv("DATAPROC_NAMESPACE_E2E") == "" {
		t.Skip("DATAPROC_NAMESPACE_E2E not set — skipping Dataproc reference-replication e2e")
	}
	requireK3d(t)

	// Install the source objects and roll the emulator before port-forwarding:
	// the rollout replaces the pod behind the Service.
	applyPlatformSourceObjects(t, selfSignedCA(t))
	t.Cleanup(func() {
		_, _ = kubectlIn(namespace(), "delete", "configmap", replicateSOURCECM, "--ignore-not-found")
		_, _ = kubectlIn(namespace(), "delete", "secret", replicateSourceSecret, "--ignore-not-found")
	})
	rollDeployment(t,
		"JAISCLOUD_PLATFORM_TLS_ENABLED=true",
		"JAISCLOUD_PLATFORM_REPLICATE_REFS=true",
		replicateEnvVar+"="+replicateVolumesJSON,
	)
	t.Cleanup(func() { restoreDeployment(t) })

	base, stop := startPortForward(t)
	t.Cleanup(stop)

	if code, body := api(t, http.MethodPost, base+"/_jaiscloud/reset", nil); code != http.StatusOK {
		t.Fatalf("reset: HTTP %d: %v", code, body)
	}

	run := fmt.Sprintf("%d", time.Now().UnixNano())
	bucket := "refs-smoke-" + run
	cluster := "refs-gce-" + run
	jobID := "refs-job-" + run
	// The GCE-shaped cluster gets the derived deterministic namespace; a
	// replication failure would leave the objects in the source namespace and
	// the job would never progress.
	ns := k8shelpers.NamespaceName("dataproc", testProject, cluster)

	ensureBucket(t, base, bucket)
	t.Cleanup(func() { deleteBucket(t, base, bucket) })
	uploadText(t, base, bucket, jobID+"-stream.py", streamingScript(bucket, jobID))

	createCluster(t, base, cluster, gceBody(cluster))
	t.Cleanup(func() { deleteCluster(t, base, cluster) })
	waitNamespaceExists(t, ns, 2*time.Minute)

	assertCopy(t, ns, "configmap", replicateSOURCECM)
	assertCopy(t, ns, "secret", replicateSourceSecret)
	if _, err := kubectlIn(ns, "get", "rolebinding", k8shelpers.ReplicatorRoleBindingName); err != nil {
		t.Fatalf("replicator RoleBinding missing in %s: %v", ns, err)
	}

	// The driver must initialise: the init containers mount the replicated CA,
	// which only succeeds if the copies exist. A committed micro-batch proves it
	// reached Spark, not just RUNNING (which is set at submit).
	submitStreamingJob(t, base, bucket, cluster, jobID)
	waitForState(t, base, jobID, "RUNNING", 8*time.Minute)
	waitStreamingProgress(t, base, bucket, jobID, 4*time.Minute)

	assertNoFailedMount(t, ns)
	t.Logf("cluster %s -> %s: CA ConfigMap and Secret replicated; driver reached Spark with no FailedMount", cluster, ns)

	cancelJob(t, base, jobID)
	waitForState(t, base, jobID, "CANCELLED", 2*time.Minute)
}
