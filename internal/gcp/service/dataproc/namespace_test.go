package dataproc

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	dpstore "jaiscloud/internal/gcp/store/dataproc"
	"jaiscloud/internal/k8shelpers"
	"jaiscloud/internal/platform"
	"jaiscloud/internal/store"
)

func gceClusterInput() ClusterInput {
	return ClusterInput{Config: json.RawMessage(`{"gceClusterConfig":{}}`)}
}

func TestCreateClusterProvisionsPerClusterNamespace(t *testing.T) {
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	ctx := context.Background()

	c1, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)
	require.NotEmpty(t, c1.Namespace)
	require.True(t, c1.NamespaceOwned, "emulator-created namespace must be owned")

	ns, err := client.CoreV1().Namespaces().Get(ctx, c1.Namespace, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, "dataproc", ns.Labels["jaiscloud.io/service"])

	// The per-namespace RoleBinding binds both the emulator SA and the Spark
	// driver SA (default when unset).
	rb, err := client.RbacV1().RoleBindings(c1.Namespace).Get(ctx, k8shelpers.ExecutorRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, rb.Subjects, 2)
	// The new namespace is watched for executor-pod ownership.
	p.nsPatchersMu.Lock()
	_, watched := p.nsPatchers[c1.Namespace]
	p.nsPatchersMu.Unlock()
	require.True(t, watched, "per-cluster namespace must be watched by an ownership patcher")

	c2, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c2", gceClusterInput())
	require.NoError(t, err)
	require.NotEqual(t, c1.Namespace, c2.Namespace, "distinct clusters must get distinct namespaces")

	// The effective namespace is persisted and read back.
	got, err := p.GetCluster(ctx, "proj", "us-central1", "c1")
	require.NoError(t, err)
	require.Equal(t, c1.Namespace, got.Namespace)
	require.True(t, got.NamespaceOwned)
}

// TestCreateClusterBindsResolvedEmulatorIdentity proves the per-cluster
// RoleBinding binds the identity the emulator process actually resolves — not
// the historical `jaiscloud/jaiscloud` constant — so the GCP substrate pod
// (`jaiscloud-gcp` in namespace `jaiscloud-gcp`) can create its driver pod.
func TestCreateClusterBindsResolvedEmulatorIdentity(t *testing.T) {
	prev := resolveOwnServiceAccount
	resolveOwnServiceAccount = func() (string, string) { return "jaiscloud-gcp", "jaiscloud-gcp" }
	t.Cleanup(func() { resolveOwnServiceAccount = prev })

	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)

	rb, err := client.RbacV1().RoleBindings(c.Namespace).Get(ctx, k8shelpers.ExecutorRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err)
	require.Equal(t, []rbacv1.Subject{
		{Kind: "ServiceAccount", Name: "jaiscloud-gcp", Namespace: "jaiscloud-gcp"},
		{Kind: "ServiceAccount", Name: "default", Namespace: c.Namespace},
	}, rb.Subjects, "emulator subject must be the resolved identity; the Spark driver subject is unchanged")
}

func TestCreateClusterHonorsExplicitKubernetesNamespace(t *testing.T) {
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gkeInput(t, mustJSONMap([]byte(gkeVirtualClusterConfig))))
	require.NoError(t, err)
	require.Equal(t, "dataproc", c.Namespace)
	require.True(t, c.NamespaceOwned)
	if _, err := client.CoreV1().Namespaces().Get(ctx, "dataproc", metav1.GetOptions{}); err != nil {
		t.Fatalf("requested namespace not provisioned: %v", err)
	}
}

func TestDeleteClusterRemovesOwnedNamespaceAndWorkloads(t *testing.T) {
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)
	ns := c.Namespace

	_, err = client.BatchV1().Jobs(ns).Create(ctx, &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "jc-spark-c1",
			Namespace: ns,
			Labels: map[string]string{
				"jaiscloud.io/provider":     "dataproc",
				"jaiscloud.io/cluster-name": "c1",
			},
		},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	_, err = p.DeleteCluster(ctx, "proj", "us-central1", "c1")
	require.NoError(t, err)
	// The next read settles DELETING -> record removed; teardown runs in the
	// background.
	_, err = p.GetCluster(ctx, "proj", "us-central1", "c1")
	require.Error(t, err)

	require.Eventually(t, func() bool {
		_, err := client.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		return k8serrors.IsNotFound(err)
	}, 5*time.Second, 20*time.Millisecond, "owned namespace survived cluster delete")
	require.Eventually(t, func() bool {
		_, err := client.BatchV1().Jobs(ns).Get(ctx, "jc-spark-c1", metav1.GetOptions{})
		return k8serrors.IsNotFound(err)
	}, 5*time.Second, 20*time.Millisecond, "cluster job survived cluster delete")
}

func TestDeleteClusterLeavesAdoptedNamespace(t *testing.T) {
	client := fake.NewSimpleClientset()
	ctx := context.Background()
	_, err := client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-ns", Labels: map[string]string{"team": "platform"}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	p := newK8sProvider(t, client)
	vcc := map[string]any{"kubernetesClusterConfig": map[string]any{
		"kubernetesNamespace": "shared-ns",
		"gkeClusterConfig":    map[string]any{"gkeClusterTarget": "projects/proj/locations/us-central1/clusters/gke-1"},
	}}
	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gkeInput(t, vcc))
	require.NoError(t, err)
	require.Equal(t, "shared-ns", c.Namespace)
	require.False(t, c.NamespaceOwned, "a pre-existing namespace must be adopted, not owned")

	_, err = p.DeleteCluster(ctx, "proj", "us-central1", "c1")
	require.NoError(t, err)
	_, err = p.GetCluster(ctx, "proj", "us-central1", "c1")
	require.Error(t, err)

	if _, err := client.CoreV1().Namespaces().Get(ctx, "shared-ns", metav1.GetOptions{}); err != nil {
		t.Fatalf("adopted namespace was deleted: %v", err)
	}
}

func TestCreateClusterFallsBackWhenNamespaceForbidden(t *testing.T) {
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	client.PrependReactor("get", "namespaces", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(schema.GroupResource{Resource: "namespaces"}, "ns", errors.New("forbidden"))
	})
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)
	require.Equal(t, "jaiscloud", c.Namespace, "must fall back to the process-wide namespace")
	require.False(t, c.NamespaceOwned)
}

func TestResetSweepsOwnedNamespaces(t *testing.T) {
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)
	require.True(t, c.NamespaceOwned)

	p.Reset(ctx)
	if _, err := client.CoreV1().Namespaces().Get(ctx, c.Namespace, metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("Reset did not sweep the owned namespace: %v", err)
	}
}

func TestSubmitJobRunsInClusterNamespace(t *testing.T) {
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)

	fw := prependPodWatch(t, client)
	_, err = p.SubmitJob(ctx, "proj", "us-central1", JobInputFromMap(map[string]any{
		"reference":  map[string]any{"jobId": "j-ns"},
		"placement":  map[string]any{"clusterName": "c1"},
		"pysparkJob": map[string]any{"mainPythonFileUri": "gs://b/main.py"},
	}))
	require.NoError(t, err)

	var jobName string
	require.Eventually(t, func() bool {
		jobs, err := client.BatchV1().Jobs(c.Namespace).List(ctx, metav1.ListOptions{})
		if err != nil || len(jobs.Items) == 0 {
			return false
		}
		jobName = jobs.Items[0].Name
		return true
	}, 5*time.Second, 10*time.Millisecond, "spark-submit job was not created in the cluster namespace")
	fw.Add(succeededDriverPod("driver-ns", jobName))
}

// newReplicationProvider builds a k8s-mode service with a platform config that
// enables reference replication.
func newReplicationProvider(t *testing.T, client *fake.Clientset, cfg *platform.PlatformConfig) *Service {
	t.Helper()
	p := NewService(dpstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		WithK8s(client, "jaiscloud", cfg),
		WithSparkImage("spark:test"),
	)
	t.Cleanup(func() { p.Shutdown(context.Background()) })
	return p
}

// seedPlatformRefs creates the source namespace's referenced ConfigMap/Secret
// and a platform config that names them.
func seedPlatformRefs(t *testing.T, client *fake.Clientset, srcNS string) *platform.PlatformConfig {
	t.Helper()
	ctx := context.Background()
	_, err := client.CoreV1().ConfigMaps(srcNS).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-ca-cert", Namespace: srcNS},
		Data:       map[string]string{"ca.crt": "PEM"},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	_, err = client.CoreV1().Secrets(srcNS).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "db-creds", Namespace: srcNS},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"password": []byte("s3cret")},
	}, metav1.CreateOptions{})
	require.NoError(t, err)
	return &platform.PlatformConfig{
		ReplicateRefs: true,
		RefsNamespace: srcNS,
		TLS: platform.TLSConfig{
			Enabled: true,
			CASources: []platform.CASource{{
				Name:   "ca",
				Source: platform.CASourceRef{Kind: "configMap", Name: "jaiscloud-ca-cert", Key: "ca.crt"},
			}},
		},
		Volumes: []platform.VolumeSpec{{
			Name:   "creds",
			Source: platform.VolumeSource{Kind: "secret", Secret: &platform.SecretSource{Name: "db-creds"}},
			Mounts: []platform.MountSpec{{MountPath: "/etc/creds"}},
		}},
	}
}

func TestCreateClusterReplicatesPlatformRefs(t *testing.T) {
	prev := resolveOwnServiceAccount
	resolveOwnServiceAccount = func() (string, string) { return "jaiscloud-gcp", "jaiscloud-gcp" }
	t.Cleanup(func() { resolveOwnServiceAccount = prev })

	client := fake.NewSimpleClientset()
	cfg := seedPlatformRefs(t, client, "jaiscloud-src")
	p := newReplicationProvider(t, client, cfg)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)
	require.NotEmpty(t, c.Namespace)

	cm, err := client.CoreV1().ConfigMaps(c.Namespace).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	require.NoError(t, err, "CA configmap must be copied into the cluster namespace")
	require.Equal(t, "PEM", cm.Data["ca.crt"])
	require.Equal(t, "jaiscloud-src", cm.Labels["jaiscloud.io/replicated-from"])

	sec, err := client.CoreV1().Secrets(c.Namespace).Get(ctx, "db-creds", metav1.GetOptions{})
	require.NoError(t, err, "secret volume source must be copied")
	require.Equal(t, "s3cret", string(sec.Data["password"]))

	rb, err := client.RbacV1().RoleBindings(c.Namespace).Get(ctx, k8shelpers.ReplicatorRoleBindingName, metav1.GetOptions{})
	require.NoError(t, err, "the replicator RoleBinding must be created with the namespace")
	require.Equal(t, k8shelpers.ReplicatorClusterRoleName, rb.RoleRef.Name)

	// The source namespace is untouched.
	src, err := client.CoreV1().ConfigMaps("jaiscloud-src").Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	require.NoError(t, err)
	require.Empty(t, src.Labels["jaiscloud.io/replicated-from"])
}

func TestCreateClusterReplicationOffCopiesNothing(t *testing.T) {
	prev := resolveOwnServiceAccount
	resolveOwnServiceAccount = func() (string, string) { return "jaiscloud-gcp", "jaiscloud-gcp" }
	t.Cleanup(func() { resolveOwnServiceAccount = prev })

	client := fake.NewSimpleClientset()
	cfg := seedPlatformRefs(t, client, "jaiscloud-src")
	cfg.ReplicateRefs = false
	p := newReplicationProvider(t, client, cfg)
	ctx := context.Background()

	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)

	if _, err := client.CoreV1().ConfigMaps(c.Namespace).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("replication off but a copy exists: %v", err)
	}
	if _, err := client.RbacV1().RoleBindings(c.Namespace).Get(ctx, k8shelpers.ReplicatorRoleBindingName, metav1.GetOptions{}); !k8serrors.IsNotFound(err) {
		t.Fatalf("replication off but a replicator RoleBinding exists: %v", err)
	}
}

func TestCreateClusterReplicationIntoAdoptedNamespace(t *testing.T) {
	prev := resolveOwnServiceAccount
	resolveOwnServiceAccount = func() (string, string) { return "jaiscloud-gcp", "jaiscloud-gcp" }
	t.Cleanup(func() { resolveOwnServiceAccount = prev })

	client := fake.NewSimpleClientset()
	cfg := seedPlatformRefs(t, client, "jaiscloud-src")
	ctx := context.Background()
	_, err := client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{
		ObjectMeta: metav1.ObjectMeta{Name: "shared-ns", Labels: map[string]string{"team": "platform"}},
	}, metav1.CreateOptions{})
	require.NoError(t, err)

	p := newReplicationProvider(t, client, cfg)
	vcc := map[string]any{"kubernetesClusterConfig": map[string]any{
		"kubernetesNamespace": "shared-ns",
		"gkeClusterConfig":    map[string]any{"gkeClusterTarget": "projects/proj/locations/us-central1/clusters/gke-1"},
	}}
	c, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gkeInput(t, vcc))
	require.NoError(t, err)
	require.Equal(t, "shared-ns", c.Namespace)
	require.False(t, c.NamespaceOwned)

	_, err = client.CoreV1().ConfigMaps(c.Namespace).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	require.NoError(t, err, "an adopted namespace must still receive the refs")
}

// TestNamespaceNameUsedForDerivedClusters documents the naming contract the
// cluster record relies on.
func TestNamespaceNameUsedForDerivedClusters(t *testing.T) {
	want := k8shelpers.NamespaceName("dataproc", "proj", "c1")
	client := fake.NewSimpleClientset()
	p := newK8sProvider(t, client)
	c, _, err := p.CreateCluster(context.Background(), "proj", "us-central1", "c1", gceClusterInput())
	require.NoError(t, err)
	require.Equal(t, want, c.Namespace)
}
