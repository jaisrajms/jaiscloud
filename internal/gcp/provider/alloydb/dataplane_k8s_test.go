package alloydb

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	authzv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

func newFakeK8s(allowed bool) *fake.Clientset {
	ns := &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "jaiscloud-gcp"}}
	client := fake.NewSimpleClientset(ns)
	client.PrependReactor("create", "selfsubjectaccessreviews", func(action k8stesting.Action) (bool, runtime.Object, error) {
		ssar := action.(k8stesting.CreateAction).GetObject().(*authzv1.SelfSubjectAccessReview)
		ssar.Status.Allowed = allowed
		if !allowed {
			ssar.Status.Reason = "missing"
		}
		return true, ssar, nil
	})
	return client
}

func TestK8sPreflightRequiresRBAC(t *testing.T) {
	client := newFakeK8s(false)
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "inst-1",
		K8sNamespace: "jaiscloud-gcp", K8sClient: client,
	})
	if err != nil {
		t.Fatal(err)
	}
	err = dp.Preflight(context.Background())
	if err == nil || !strings.Contains(err.Error(), "RBAC missing permissions") {
		t.Fatalf("Preflight error = %v, want RBAC missing permissions", err)
	}
	if !strings.Contains(err.Error(), "pods/exec") && !strings.Contains(err.Error(), "create pods") {
		t.Fatalf("Preflight error should name missing permissions: %v", err)
	}
}

func TestK8sDriverDefaultsAndManifestModeGuard(t *testing.T) {
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "inst-1",
		K8sNamespace: "jaiscloud-gcp", K8sClient: newFakeK8s(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	if dp.podName != "jaiscloud-alloydb-inst-1" || dp.pvcName != dp.podName+"-data" || dp.namespace != "jaiscloud-gcp" {
		t.Fatalf("unexpected k8s names: pod=%s pvc=%s ns=%s", dp.podName, dp.pvcName, dp.namespace)
	}
	labels := dp.k8sLabels()
	if labels["jaiscloud.io/service"] != "alloydb" || labels["jaiscloud.io/managed-by"] != "jaiscloud" || labels["app"] != dp.podName {
		t.Fatalf("unexpected labels: %v", labels)
	}
	// A docker snapshot manifest must be rejected by a k8s driver even before runtime checks.
	dp.cfg.Mode = "isolated"
	if err := dp.ValidateRestore(context.Background(), t.TempDir(), false); err == nil {
		t.Fatal("expected error for missing/incompatible manifest")
	}
	_ = metav1.Now
}

func TestK8sLifecycleFakeClient(t *testing.T) {
	client := newFakeK8s(true)
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "inst-1",
		K8sNamespace: "jaiscloud-gcp", K8sClient: client, ReadyTimeout: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := dp.ensureK8sPVC(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC not created: %v", err)
	}
	// idempotent second call
	if err := dp.ensureK8sPVC(ctx); err != nil {
		t.Fatal(err)
	}
	if err := dp.ensureK8sService(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Services(dp.namespace).Get(ctx, dp.serviceName, metav1.GetOptions{}); err != nil {
		t.Fatalf("Service not created: %v", err)
	}
	if err := dp.createK8sPod(ctx); err != nil {
		t.Fatal(err)
	}
	pod, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if pod.Spec.Containers[0].Image != "postgres:18-alpine" || pod.Spec.Volumes[0].PersistentVolumeClaim.ClaimName != dp.pvcName {
		t.Fatalf("unexpected pod spec: %+v", pod.Spec)
	}
	for _, e := range pod.Spec.Containers[0].Env {
		if e.Name == "PGDATA" && e.Value != "/var/lib/postgresql/data" {
			t.Fatalf("PGDATA = %q", e.Value)
		}
	}
	if !dp.serverExists(ctx) {
		t.Fatal("serverExists false with pod")
	}
	// Ensure on a never-ready pod times out with actionable error.
	_, err = dp.Ensure(ctx)
	if err == nil || !strings.Contains(err.Error(), "did not become ready") {
		t.Fatalf("Ensure never-ready error = %v", err)
	}
	// mark pod ready; waitK8sPodByNameReady passes
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	_, _ = client.CoreV1().Pods(dp.namespace).UpdateStatus(ctx, pod, metav1.UpdateOptions{})
	if err := dp.waitK8sPodReady(ctx); err != nil {
		t.Fatalf("waitK8sPodReady: %v", err)
	}
	// helper pod creation + readiness
	if err := dp.createHelperPod(ctx, "helper-x", []string{"sh", "-c", "sleep 3600"}); err != nil {
		t.Fatal(err)
	}
	hp, err := client.CoreV1().Pods(dp.namespace).Get(ctx, "helper-x", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	hp.Status.Phase = corev1.PodRunning
	_, _ = client.CoreV1().Pods(dp.namespace).UpdateStatus(ctx, hp, metav1.UpdateOptions{})
	if err := dp.waitK8sPodByNameReady(ctx, "helper-x"); err != nil {
		t.Fatalf("helper ready: %v", err)
	}
	// stopK8s deletes Pod, keeps PVC
	if err := dp.stopK8s(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("pod not deleted by stopK8s: %v", err)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC should be retained after stopK8s: %v", err)
	}
	// resetK8s deletes everything
	dp.resetK8s(ctx)
	if _, err := client.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("PVC not deleted by resetK8s: %v", err)
	}
}

func TestK8sErrorConditions(t *testing.T) {
	ctx := context.Background()
	// nil client
	dp, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "k8s", Version: 18, K8sNamespace: "ns"})
	if _, err := dp.Ensure(ctx); err == nil || !strings.Contains(err.Error(), "client is not configured") {
		t.Fatalf("nil client Ensure = %v", err)
	}
	if err := dp.Preflight(ctx); err == nil || !strings.Contains(err.Error(), "client is not configured") {
		t.Fatalf("nil client Preflight = %v", err)
	}
	if err := dp.stopK8s(ctx); err != nil {
		t.Fatalf("nil client stopK8s = %v", err)
	}
	dp.resetK8s(ctx)
	if dp.serverExists(ctx) {
		t.Fatal("nil client serverExists should be false")
	}

	// missing namespace preflight
	client := newFakeK8s(true)
	dp2, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "k8s", Version: 18, K8sNamespace: "missing-ns", K8sClient: client})
	if err := dp2.Preflight(ctx); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("missing namespace preflight = %v", err)
	}
	// allowed RBAC preflight passes
	dp3, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "k8s", Version: 18, K8sNamespace: "jaiscloud-gcp", K8sClient: newFakeK8s(true)})
	if err := dp3.Preflight(ctx); err != nil {
		t.Fatalf("allowed preflight: %v", err)
	}

	// snapshot paths without rest config fail clearly
	a := t.TempDir()
	if err := dp3.captureK8sPGDATA(ctx, io.Discard); err == nil || !strings.Contains(err.Error(), "rest config missing") {
		t.Fatalf("captureK8sPGDATA = %v", err)
	}
	if err := dp3.restoreK8s(ctx, snapshotUnit{PostgresMajor: 18}, "missing.tar"); err == nil || !strings.Contains(err.Error(), "rest config missing") {
		t.Fatalf("restoreK8s = %v", err)
	}
	// helper readiness timeout
	if err := dp3.createHelperPod(ctx, "pending-helper", []string{"true"}); err != nil {
		t.Fatal(err)
	}
	oldReadyTimeout := dp3.cfg.ReadyTimeout
	dp3.cfg.ReadyTimeout = 30 * time.Millisecond
	defer func() { dp3.cfg.ReadyTimeout = oldReadyTimeout }()
	if err := dp3.waitK8sPodByNameReady(ctx, "pending-helper"); err == nil || !strings.Contains(err.Error(), "not ready") {
		t.Fatalf("pending helper = %v", err)
	}
	_ = a
}
