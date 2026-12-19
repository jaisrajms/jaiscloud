package alloydb

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/jackc/pgx/v5"
)

// TestSharedDataPlaneK8sIntegration exercises the real Kubernetes backend when
// JAISCLOUD_ALLOYDB_K8S_TEST=1 and a kubeconfig is configured.
func TestSharedDataPlaneK8sIntegration(t *testing.T) {
	if os.Getenv("JAISCLOUD_ALLOYDB_K8S_TEST") != "1" {
		t.Skip("set JAISCLOUD_ALLOYDB_K8S_TEST=1 to run real Kubernetes integration test")
	}
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	restCfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		t.Fatalf("kubeconfig: %v", err)
	}
	client, err := kubernetes.NewForConfig(restCfg)
	if err != nil {
		t.Fatalf("kube client: %v", err)
	}
	ctx := context.Background()
	ns := fmt.Sprintf("jaiscloud-alloydb-itest-%d", time.Now().UnixNano())
	_ = client.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{})
	_, _ = client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	defer func() { _ = client.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{}) }()

	version := 16
	image := "postgres:16-alpine"
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: version, Image: image,
		Pgdata: "/var/lib/postgresql/data", ReadyTimeout: 120 * time.Second,
		InstanceID: "itest-k8s", K8sNamespace: ns,
		K8sClient: client, K8sConfig: restCfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	dp.skipRuntimeCheck = true
	defer dp.Reset(context.Background())
	if err := dp.Preflight(ctx); err != nil {
		t.Fatalf("Preflight: %v", err)
	}
	// The test process runs on the Docker Desktop host, where ClusterIPs are not
	// routable; create the Service and use kubectl port-forward (restarted as the
	// Postgres Pod is recreated) as the pgx dial target.
	if err := dp.ensureK8sService(ctx); err != nil {
		t.Fatal(err)
	}
	dp.dialHost = "127.0.0.1"
	dp.dialPort = 55433
	var stopPF context.CancelFunc
	pfCtx, cancelPF := context.WithCancel(ctx)
	stopPF = cancelPF
	defer stopPF()
	go runPortForwardLoop(pfCtx, t, ns, dp.podName, dp.serviceName, dp.dialPort, client)
	// Override host dial for the test process: Service ClusterIP may not be
	// routable from the Docker Desktop host; port-forward is handled below if needed.
	if _, err := dp.Ensure(ctx); err != nil {
		pods, _ := client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{})
		ev, _ := client.CoreV1().Events(ns).List(ctx, metav1.ListOptions{})
		for i := range pods.Items {
			t.Logf("pod %s phase=%s msg=%s", pods.Items[i].Name, pods.Items[i].Status.Phase, pods.Items[i].Status.Message)
		}
		for i := range ev.Items {
			t.Logf("event %s %s %s", ev.Items[i].InvolvedObject.Name, ev.Items[i].Reason, ev.Items[i].Message)
		}
		t.Fatalf("Ensure: %v", err)
	}
	t.Logf("after ensure host=%s pgdata=%s", dp.host, dp.pgdataPath)
	spec := RoleSpec{UserID: "appuser", UserType: "ALLOYDB_BUILT_IN", Password: "p'ass"}
	if err := dp.CreateRole(ctx, spec); err != nil {
		t.Fatalf("CreateRole: %v", err)
	}
	conn, err := pgx.Connect(ctx, dp.adminDSN())
	if err != nil {
		t.Fatalf("pgx connect %s: %v", dp.adminDSN(), err)
	}
	if _, err := conn.Exec(ctx, "CREATE DATABASE appdb"); err != nil {
		t.Fatalf("create db: %v", err)
	}
	_ = conn.Close(ctx)
	appConn, err := pgx.Connect(ctx, "postgres://postgres:postgres@"+net.JoinHostPort(dp.dialHost, strconv.Itoa(dp.dialPort))+"/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("connect appdb: %v", err)
	}
	if _, err := appConn.Exec(ctx, "CREATE TABLE items(id int primary key, name text); INSERT INTO items VALUES (1,'one')"); err != nil {
		t.Fatalf("seed: %v", err)
	}
	_ = appConn.Close(ctx)
	// snapshot
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	if err := dp.CreateSnapshot(ctx, tw, false); err != nil {
		t.Fatalf("CreateSnapshot: %v", err)
	}
	_ = tw.Close()
	dir := t.TempDir()
	tr := tar.NewReader(bytes.NewReader(buf.Bytes()))
	for {
		h, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		if h.Typeflag != tar.TypeReg {
			continue
		}
		rel := h.Name[len("dataplanes/alloydb/"):]
		p := filepath.Join(dir, filepath.FromSlash(rel))
		_ = os.MkdirAll(filepath.Dir(p), 0o700)
		b, _ := io.ReadAll(tr)
		if err := os.WriteFile(p, b, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	var m snapshotManifest
	mb, _ := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err := json.Unmarshal(mb, &m); err != nil {
		t.Fatal(err)
	}
	t.Logf("pgdataPath=%s snapshot size=%d", dp.pgdataPath, m.Units[0].SizeBytes)
	if len(m.Units) != 1 || m.Runtime != "k8s" || m.Units[0].PostgresMajor != version {
		t.Fatalf("manifest = %+v", m)
	}
	if err := dp.ValidateRestore(ctx, dir, false); err != nil {
		t.Fatalf("ValidateRestore: %v", err)
	}
	if ac, aerr := pgx.Connect(ctx, dp.adminDSN()); aerr == nil {
		rows, _ := ac.Query(ctx, "SELECT datname FROM pg_database ORDER BY datname")
		for rows.Next() {
			var dn string
			_ = rows.Scan(&dn)
			t.Logf("after snapshot db: %s", dn)
		}
		rows.Close()
		_ = ac.Close(ctx)
	} else {
		t.Logf("after snapshot admin connect err: %v", aerr)
	}
	pvcBefore, _ := client.CoreV1().PersistentVolumeClaims(ns).Get(ctx, dp.pvcName, metav1.GetOptions{})
	podBefore, _ := client.CoreV1().Pods(ns).Get(ctx, dp.podName, metav1.GetOptions{})
	t.Logf("before close pvc=%s vol=%s pod=%s node=%s", pvcBefore.Name, pvcBefore.Spec.VolumeName, podBefore.Name, podBefore.Spec.NodeName)
	// Close deletes Pod retaining PVC; Ensure recreates and data survives.
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(ns).Get(ctx, dp.pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC not retained: %v", err)
	}
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup after close: %v", err)
	}
	pvcAfter, _ := client.CoreV1().PersistentVolumeClaims(ns).Get(ctx, dp.pvcName, metav1.GetOptions{})
	podAfter, _ := client.CoreV1().Pods(ns).Get(ctx, dp.podName, metav1.GetOptions{})
	t.Logf("after reopen pvc=%s vol=%s pod=%s ip=%s", pvcAfter.Name, pvcAfter.Spec.VolumeName, podAfter.Name, podAfter.Status.PodIP)
	if ac, aerr := pgx.Connect(ctx, dp.adminDSN()); aerr == nil {
		rows, _ := ac.Query(ctx, "SELECT datname FROM pg_database ORDER BY datname")
		for rows.Next() {
			var dn string
			_ = rows.Scan(&dn)
			t.Logf("db: %s", dn)
		}
		rows.Close()
		_ = ac.Close(ctx)
	}
	conn, err = pgx.Connect(ctx, "postgres://postgres:postgres@"+net.JoinHostPort(dp.dialHost, strconv.Itoa(dp.dialPort))+"/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("connect after reopen: %v", err)
	}
	var name string
	if err := conn.QueryRow(ctx, "SELECT name FROM items WHERE id=1").Scan(&name); err != nil || name != "one" {
		t.Fatalf("data after reopen: %v %q", err, name)
	}
	_ = conn.Close(ctx)
	// Restore from snapshot into fresh Pod+PVC.
	if err := dp.Restore(ctx, dir); err != nil {
		t.Fatalf("Restore: %v", err)
	}
	conn, err = pgx.Connect(ctx, "postgres://postgres:postgres@"+net.JoinHostPort(dp.dialHost, strconv.Itoa(dp.dialPort))+"/appdb?sslmode=disable")
	if err != nil {
		t.Fatalf("connect restored appdb: %v", err)
	}
	if err := conn.QueryRow(ctx, "SELECT name FROM items WHERE id=1").Scan(&name); err != nil || name != "one" {
		t.Fatalf("restored data: %v %q", err, name)
	}
	_ = conn.Close(ctx)
	// FreshStart must remove owned resources too; then create/reset path covered.
	dp.FreshStart(ctx)
	if dp.serverExists(ctx) {
		t.Fatal("FreshStart left Kubernetes resources behind")
	}
	dp.Reset(ctx)
	for _, check := range []func() error{
		func() error { _, e := client.CoreV1().Pods(ns).Get(ctx, dp.podName, metav1.GetOptions{}); return e },
		func() error {
			_, e := client.CoreV1().Services(ns).Get(ctx, dp.serviceName, metav1.GetOptions{})
			return e
		},
		func() error {
			_, e := client.CoreV1().PersistentVolumeClaims(ns).Get(ctx, dp.pvcName, metav1.GetOptions{})
			return e
		},
	} {
		if err := check(); !apierrors.IsNotFound(err) {
			t.Fatalf("resource survived Reset: %v", err)
		}
	}
}

func waitLocalPort(t *testing.T, host string, port int, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", net.JoinHostPort(host, strconv.Itoa(port)), 300*time.Millisecond)
		if err == nil {
			_ = c.Close()
			return
		}
		time.Sleep(200 * time.Millisecond)
	}
	t.Fatalf("local port %s:%d did not open within %s", host, port, timeout)
}

func runPortForwardLoop(ctx context.Context, t *testing.T, ns, podName, svcName string, localPort int, client kubernetes.Interface) {
	// Wait until a Postgres Pod exists, then port-forward to it; when it is
	// deleted/recreated (Close/Ensure/snapshot/Restore) restart the forwarder.
	for {
		if ctx.Err() != nil {
			return
		}
		pods, err := client.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: "app=" + podName + ",jaiscloud.io/alloydb-component=postgres"})
		if err == nil && len(pods.Items) > 0 {
			pod := pods.Items[0].Name
			cmd := exec.CommandContext(ctx, "kubectl", "-n", ns, "port-forward", "--address", "127.0.0.1", "pod/"+pod, strconv.Itoa(localPort)+":5432")
			_, _ = cmd.CombinedOutput()
			if ctx.Err() != nil {
				return
			}
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// TestSharedDataPlaneK8sRBACIntegration verifies the Kubernetes RBAC preflight
// against a real API server using ServiceAccount impersonation: the executor
// rules grant preflight, while an unbound ServiceAccount is rejected with the
// missing permissions named.
func TestSharedDataPlaneK8sRBACIntegration(t *testing.T) {
	if os.Getenv("JAISCLOUD_ALLOYDB_K8S_TEST") != "1" {
		t.Skip("set JAISCLOUD_ALLOYDB_K8S_TEST=1 to run real Kubernetes integration test")
	}
	loadingRules := clientcmd.NewDefaultClientConfigLoadingRules()
	adminCfg, err := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(loadingRules, &clientcmd.ConfigOverrides{}).ClientConfig()
	if err != nil {
		t.Fatalf("kubeconfig: %v", err)
	}
	adminClient, err := kubernetes.NewForConfig(adminCfg)
	if err != nil {
		t.Fatalf("kube client: %v", err)
	}
	ctx := context.Background()
	ns := fmt.Sprintf("jaiscloud-alloydb-rbac-%d", time.Now().UnixNano())
	_, err = adminClient.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create namespace: %v", err)
	}
	defer func() { _ = adminClient.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{}) }()

	for _, name := range []string{"allowed", "denied"} {
		if _, err := adminClient.CoreV1().ServiceAccounts(ns).Create(ctx, &corev1.ServiceAccount{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: ns}}, metav1.CreateOptions{}); err != nil {
			t.Fatalf("create serviceaccount %s: %v", name, err)
		}
	}
	_, err = adminClient.RbacV1().Roles(ns).Create(ctx, &rbacv1.Role{
		ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-executor-test", Namespace: ns},
		Rules: []rbacv1.PolicyRule{
			{APIGroups: []string{""}, Resources: []string{"pods", "pods/exec", "services", "persistentvolumeclaims"}, Verbs: []string{"get", "list", "create", "delete"}},
		},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create role: %v", err)
	}
	_, err = adminClient.RbacV1().RoleBindings(ns).Create(ctx, &rbacv1.RoleBinding{
		ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-executor-test", Namespace: ns},
		Subjects:   []rbacv1.Subject{{Kind: "ServiceAccount", Name: "allowed", Namespace: ns}},
		RoleRef:    rbacv1.RoleRef{Kind: "Role", Name: "jaiscloud-executor-test", APIGroup: "rbac.authorization.k8s.io"},
	}, metav1.CreateOptions{})
	if err != nil {
		t.Fatalf("create rolebinding: %v", err)
	}

	impersonated := func(sa string) (kubernetes.Interface, *rest.Config) {
		cfg := rest.CopyConfig(adminCfg)
		cfg.Impersonate = rest.ImpersonationConfig{UserName: "system:serviceaccount:" + ns + ":" + sa}
		client, cerr := kubernetes.NewForConfig(cfg)
		if cerr != nil {
			t.Fatalf("impersonated client %s: %v", sa, cerr)
		}
		return client, cfg
	}

	allowedClient, allowedCfg := impersonated("allowed")
	allowedDP, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "itest-rbac-ok",
		K8sNamespace: ns, K8sClient: allowedClient, K8sConfig: allowedCfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	allowedDP.skipRuntimeCheck = true
	if err := allowedDP.Preflight(ctx); err != nil {
		t.Fatalf("Preflight with executor RBAC should pass: %v", err)
	}

	deniedClient, deniedCfg := impersonated("denied")
	deniedDP, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "itest-rbac-no",
		K8sNamespace: ns, K8sClient: deniedClient, K8sConfig: deniedCfg,
	})
	if err != nil {
		t.Fatal(err)
	}
	deniedDP.skipRuntimeCheck = true
	err = deniedDP.Preflight(ctx)
	if err == nil || !strings.Contains(err.Error(), "RBAC missing permissions") {
		t.Fatalf("Preflight without RBAC = %v, want RBAC missing permissions", err)
	}
	if !strings.Contains(err.Error(), "pods/exec") || !strings.Contains(err.Error(), "create persistentvolumeclaims") {
		t.Fatalf("Preflight error should name missing permissions: %v", err)
	}
}
