package k8shelpers

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"jaiscloud/internal/platform"
)

const (
	replicateSrc = "jaiscloud-gcp"
	replicateDst = "gcp-dataproc-proj-c1-deadbeef"
)

func seedReplicationSource(t *testing.T, client *fake.Clientset) {
	t.Helper()
	ctx := context.Background()
	if _, err := client.CoreV1().ConfigMaps(replicateSrc).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-ca-cert", Namespace: replicateSrc},
		Data:       map[string]string{"ca.crt": "PEM-V1"},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed configmap: %v", err)
	}
	if _, err := client.CoreV1().Secrets(replicateSrc).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "db-creds", Namespace: replicateSrc},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"password": []byte("s3cret")},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed secret: %v", err)
	}
}

func TestReplicateRefsCreatesCopies(t *testing.T) {
	SetIdentity("gcp", "gcp-substrate-1")
	t.Cleanup(func() { SetIdentity("", "") })

	client := fake.NewSimpleClientset()
	seedReplicationSource(t, client)
	ctx := context.Background()

	refs := []platform.ObjectRef{
		{Kind: "configMap", Name: "jaiscloud-ca-cert"},
		{Kind: "secret", Name: "db-creds"},
	}
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("ReplicateRefs: %v", err)
	}

	cm, err := client.CoreV1().ConfigMaps(replicateDst).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("copied configmap: %v", err)
	}
	if cm.Data["ca.crt"] != "PEM-V1" {
		t.Errorf("configmap data = %v", cm.Data)
	}
	for k, want := range map[string]string{
		"jaiscloud.io/managed-by":      ManagedByValue,
		"jaiscloud.io/replicated-from": replicateSrc,
		"jaiscloud.io/substrate":       "gcp",
		"jaiscloud.io/instance-id":     "gcp-substrate-1",
	} {
		if cm.Labels[k] != want {
			t.Errorf("copy label %s = %q, want %q", k, cm.Labels[k], want)
		}
	}

	sec, err := client.CoreV1().Secrets(replicateDst).Get(ctx, "db-creds", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("copied secret: %v", err)
	}
	if string(sec.Data["password"]) != "s3cret" {
		t.Errorf("secret data = %v", sec.Data)
	}
	if sec.Type != corev1.SecretTypeOpaque {
		t.Errorf("secret type = %q", sec.Type)
	}
	if sec.Immutable != nil || cm.Immutable != nil {
		t.Error("copies must not be immutable: a rotated source could never be re-synced")
	}

	// The source namespace is never modified.
	src, err := client.CoreV1().ConfigMaps(replicateSrc).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("source configmap: %v", err)
	}
	if src.Data["ca.crt"] != "PEM-V1" {
		t.Errorf("source changed: %v", src.Data)
	}
}

func TestReplicateRefsNoOpWhenEqual(t *testing.T) {
	client := fake.NewSimpleClientset()
	seedReplicationSource(t, client)
	ctx := context.Background()
	refs := []platform.ObjectRef{{Kind: "configMap", Name: "jaiscloud-ca-cert"}}
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("first ReplicateRefs: %v", err)
	}

	client.ClearActions()
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("second ReplicateRefs: %v", err)
	}
	for _, a := range client.Actions() {
		if a.GetNamespace() == replicateDst && (a.GetVerb() == "create" || a.GetVerb() == "update") {
			t.Fatalf("equal copy re-written: %s %s %s", a.GetVerb(), a.GetResource().Resource, a.GetNamespace())
		}
	}
}

func TestReplicateRefsUpdatesChangedSource(t *testing.T) {
	client := fake.NewSimpleClientset()
	seedReplicationSource(t, client)
	ctx := context.Background()
	refs := []platform.ObjectRef{
		{Kind: "configMap", Name: "jaiscloud-ca-cert"},
		{Kind: "secret", Name: "db-creds"},
	}
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("initial ReplicateRefs: %v", err)
	}

	// Rotate the source in place.
	if _, err := client.CoreV1().ConfigMaps(replicateSrc).Update(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-ca-cert", Namespace: replicateSrc},
		Data:       map[string]string{"ca.crt": "PEM-V2"},
	}, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("rotate configmap: %v", err)
	}
	if _, err := client.CoreV1().Secrets(replicateSrc).Update(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "db-creds", Namespace: replicateSrc},
		Type:       corev1.SecretTypeOpaque,
		Data:       map[string][]byte{"password": []byte("rotated"), "extra": []byte("x")},
	}, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("rotate secret: %v", err)
	}

	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("re-sync: %v", err)
	}

	cm, err := client.CoreV1().ConfigMaps(replicateDst).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("copied configmap: %v", err)
	}
	if cm.Data["ca.crt"] != "PEM-V2" {
		t.Errorf("configmap not re-synced: %v", cm.Data)
	}
	sec, err := client.CoreV1().Secrets(replicateDst).Get(ctx, "db-creds", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("copied secret: %v", err)
	}
	if string(sec.Data["password"]) != "rotated" || string(sec.Data["extra"]) != "x" {
		t.Errorf("secret not re-synced: %v", sec.Data)
	}
}

func TestReplicateRefsMissingSourceSkipped(t *testing.T) {
	client := fake.NewSimpleClientset()
	ctx := context.Background()
	refs := []platform.ObjectRef{
		{Kind: "configMap", Name: "absent-cm"},
		{Kind: "secret", Name: "absent-secret"},
	}
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("missing source must be skipped, got %v", err)
	}
	if got, _ := client.CoreV1().ConfigMaps(replicateDst).List(ctx, metav1.ListOptions{}); len(got.Items) != 0 {
		t.Fatalf("copied a missing source: %v", got.Items)
	}
	if got, _ := client.CoreV1().Secrets(replicateDst).List(ctx, metav1.ListOptions{}); len(got.Items) != 0 {
		t.Fatalf("copied a missing source: %v", got.Items)
	}
}

func TestReplicateRefsForbiddenReturnsError(t *testing.T) {
	client := fake.NewSimpleClientset()
	client.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, k8serrors.NewForbidden(schema.GroupResource{Resource: "configmaps"}, "jaiscloud-ca-cert", nil)
	})
	err := ReplicateRefs(context.Background(), client, replicateSrc, replicateDst,
		[]platform.ObjectRef{{Kind: "configMap", Name: "jaiscloud-ca-cert"}})
	if err == nil {
		t.Fatal("expected a Forbidden error")
	}
	if !strings.Contains(strings.ToLower(err.Error()), "forbidden") {
		t.Fatalf("error = %v, want a Forbidden", err)
	}
}

func TestReplicateRefsNeverWritesIntoSource(t *testing.T) {
	client := fake.NewSimpleClientset()
	seedReplicationSource(t, client)
	ctx := context.Background()
	client.ClearActions()

	// src == dst: a no-op even though the refs exist.
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateSrc,
		[]platform.ObjectRef{{Kind: "configMap", Name: "jaiscloud-ca-cert"}}); err != nil {
		t.Fatalf("self-copy: %v", err)
	}
	if len(client.Actions()) != 0 {
		t.Fatalf("self-copy performed API calls: %v", client.Actions())
	}

	// A normal copy still only writes the destination namespace.
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst,
		[]platform.ObjectRef{{Kind: "configMap", Name: "jaiscloud-ca-cert"}}); err != nil {
		t.Fatalf("ReplicateRefs: %v", err)
	}
	for _, a := range client.Actions() {
		if a.GetNamespace() == replicateSrc && a.GetVerb() != "get" {
			t.Fatalf("wrote into the source namespace: %s %s %s", a.GetVerb(), a.GetResource().Resource, a.GetNamespace())
		}
	}
}

func TestReplicateRefsKeepsForeignLabels(t *testing.T) {
	client := fake.NewSimpleClientset()
	seedReplicationSource(t, client)
	ctx := context.Background()
	refs := []platform.ObjectRef{{Kind: "configMap", Name: "jaiscloud-ca-cert"}}
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("ReplicateRefs: %v", err)
	}

	// Another controller adds a label to the copy and the source rotates.
	cm, err := client.CoreV1().ConfigMaps(replicateDst).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get copy: %v", err)
	}
	cm.Labels["example.com/owner"] = "someone"
	if _, err := client.CoreV1().ConfigMaps(replicateDst).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("add foreign label: %v", err)
	}
	if _, err := client.CoreV1().ConfigMaps(replicateSrc).Update(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-ca-cert", Namespace: replicateSrc},
		Data:       map[string]string{"ca.crt": "PEM-V2"},
	}, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("rotate source: %v", err)
	}
	if err := ReplicateRefs(ctx, client, replicateSrc, replicateDst, refs); err != nil {
		t.Fatalf("re-sync: %v", err)
	}

	cm, err = client.CoreV1().ConfigMaps(replicateDst).Get(ctx, "jaiscloud-ca-cert", metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get re-synced copy: %v", err)
	}
	if cm.Data["ca.crt"] != "PEM-V2" {
		t.Errorf("data not re-synced: %v", cm.Data)
	}
	if cm.Labels["example.com/owner"] != "someone" {
		t.Errorf("re-sync dropped a foreign label: %v", cm.Labels)
	}
}

func TestEnsureNamespaceReplicationRBAC(t *testing.T) {
	client := fake.NewSimpleClientset()
	ctx := context.Background()
	subject := RBACSubject{Name: "jaiscloud-gcp", Namespace: "jaiscloud-gcp"}
	if err := EnsureNamespaceReplicationRBAC(ctx, client, replicateDst, subject); err != nil {
		t.Fatalf("EnsureNamespaceReplicationRBAC: %v", err)
	}
	rb, err := client.RbacV1().RoleBindings(replicateDst).Get(ctx, ReplicatorRoleBindingName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get rolebinding: %v", err)
	}
	if rb.RoleRef.Name != ReplicatorClusterRoleName {
		t.Errorf("roleRef = %q, want %q", rb.RoleRef.Name, ReplicatorClusterRoleName)
	}
	if len(rb.Subjects) != 1 || rb.Subjects[0].Name != "jaiscloud-gcp" {
		t.Errorf("subjects = %v", rb.Subjects)
	}
	// Idempotent.
	if err := EnsureNamespaceReplicationRBAC(ctx, client, replicateDst, subject); err != nil {
		t.Fatalf("second EnsureNamespaceReplicationRBAC: %v", err)
	}
}
