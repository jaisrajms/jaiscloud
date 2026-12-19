package alloydb

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"jaiscloud/internal/store"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"
	k8stesting "k8s.io/client-go/testing"
)

func newReadyFakeK8s() *fake.Clientset {
	client := newFakeK8s(true)
	client.PrependReactor("create", "pods", func(action k8stesting.Action) (bool, runtime.Object, error) {
		pod := action.(k8stesting.CreateAction).GetObject().(*corev1.Pod).DeepCopy()
		if pod.Namespace == "" {
			pod.Namespace = "jaiscloud-gcp"
		}
		if pod.Status.Phase == "" {
			pod.Status.Phase = corev1.PodRunning
		}
		pod.Status.Conditions = append(pod.Status.Conditions, corev1.PodCondition{Type: corev1.PodReady, Status: corev1.ConditionTrue})
		if err := client.Tracker().Create(corev1.SchemeGroupVersion.WithResource("pods"), pod, pod.Namespace); err != nil {
			return true, nil, err
		}
		return true, pod, nil
	})
	return client
}

func TestK8sLifecycleEnsureReconcileDoctorUnit(t *testing.T) {
	ctx := context.Background()
	withFakePg(t, newFakePg(18))
	client := newReadyFakeK8s()
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "unit-k8s",
		K8sNamespace: "jaiscloud-gcp", K8sClient: client,
		K8sConfig: &rest.Config{Host: "http://127.0.0.1:1"}, ReadyTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	dp.skipRuntimeCheck = true

	// Doctor before provisioning reports component config without secrets.
	doc, _ := dp.Doctor(ctx).(map[string]any)
	if doc["runtime"] != "k8s" || doc["pod"] != dp.podName || doc["namespace"] != "jaiscloud-gcp" || doc["pvc"] != dp.pvcName {
		t.Fatalf("doctor = %#v", doc)
	}

	ep, err := dp.Ensure(ctx)
	if err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	if ep.Port != 5432 || ep.Host == "" {
		t.Fatalf("endpoint = %+v", ep)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC missing: %v", err)
	}
	if _, err := client.CoreV1().Services(dp.namespace).Get(ctx, dp.serviceName, metav1.GetOptions{}); err != nil {
		t.Fatalf("Service missing: %v", err)
	}
	// Reconcile with pod+PVC present re-ensures successfully.
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup existing: %v", err)
	}
	// Close stops the Pod and retains PVC.
	if err := dp.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if _, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("pod still present after Close: %v", err)
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("PVC removed by Close: %v", err)
	}
	// Reconcile with PVC but no Pod recreates it.
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup PVC only: %v", err)
	}
	// Reset with no PVC/pod is a no-op path; then reconcile sees nothing.
	dp.Reset(ctx)
	if err := dp.ReconcileStartup(ctx); err != nil {
		t.Fatalf("ReconcileStartup empty: %v", err)
	}
}

func TestK8sSnapshotUnit(t *testing.T) {
	ctx := context.Background()
	withFakePg(t, newFakePg(18))
	oldExec := k8sExecStream
	t.Cleanup(func() { k8sExecStream = oldExec })
	client := newReadyFakeK8s()
	dp, err := NewSharedDataPlane(DataPlaneConfig{
		Mode: "shared", Runtime: "k8s", Version: 18, InstanceID: "unit-k8s-snap",
		K8sNamespace: "jaiscloud-gcp", K8sClient: client,
		K8sConfig: &rest.Config{Host: "http://127.0.0.1:1"}, ReadyTimeout: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	dp.skipRuntimeCheck = true
	if _, err := dp.Ensure(ctx); err != nil {
		t.Fatalf("Ensure: %v", err)
	}
	// exec failure cleans up the helper pod and propagates the error.
	k8sExecStream = func(context.Context, *rest.Config, kubernetes.Interface, string, string, string, []string, io.Reader, io.Writer, io.Writer) error {
		return fmt.Errorf("exec refused")
	}
	if err := dp.captureK8sPGDATA(ctx, io.Discard); err == nil || !strings.Contains(err.Error(), "exec refused") {
		t.Fatalf("captureK8sPGDATA exec error = %v", err)
	}
	if _, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName+"-snap", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("snapshot helper pod not cleaned up: %v", err)
	}
	// capture success streams PGDATA tar and removes helper pod.
	pgdata := makePGDATATarForTest(t)
	k8sExecStream = func(_ context.Context, _ *rest.Config, _ kubernetes.Interface, _ string, pod, _ string, cmd []string, _ io.Reader, stdout, _ io.Writer) error {
		if len(cmd) == 0 || cmd[0] != "tar" {
			return fmt.Errorf("unexpected cmd %v", cmd)
		}
		_, err := stdout.Write(pgdata)
		return err
	}
	var out bytes.Buffer
	if err := dp.captureK8sPGDATA(ctx, &out); err != nil {
		t.Fatalf("captureK8sPGDATA: %v", err)
	}
	if !bytes.Equal(out.Bytes(), pgdata) {
		t.Fatalf("captured %d bytes, want %d", out.Len(), len(pgdata))
	}
	if _, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("postgres pod not deleted before snapshot: %v", err)
	}
	// restore missing archive error.
	if err := dp.restoreK8s(ctx, snapshotUnit{PostgresMajor: 18}, "/nonexistent/archive"); err == nil || !strings.Contains(err.Error(), "no such file") {
		t.Fatalf("restoreK8s missing archive = %v", err)
	}
	// restore exec failure cleans up helper pod.
	archive := filepath.Join(t.TempDir(), "pgdata.tar")
	if err := os.WriteFile(archive, pgdata, 0o600); err != nil {
		t.Fatal(err)
	}
	k8sExecStream = func(context.Context, *rest.Config, kubernetes.Interface, string, string, string, []string, io.Reader, io.Writer, io.Writer) error {
		return fmt.Errorf("upload refused")
	}
	if err := dp.restoreK8s(ctx, snapshotUnit{PostgresMajor: 18}, archive); err == nil || !strings.Contains(err.Error(), "upload refused") {
		t.Fatalf("restoreK8s exec error = %v", err)
	}
	if _, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName+"-restore", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatalf("restore helper pod not cleaned up: %v", err)
	}
	// restore success consumes stdin, recreates PVC/Pod/Service and is ready.
	var restored []byte
	k8sExecStream = func(_ context.Context, _ *rest.Config, _ kubernetes.Interface, _ string, _ string, _ string, cmd []string, stdin io.Reader, _, _ io.Writer) error {
		if len(cmd) == 0 || cmd[0] != "tar" {
			return fmt.Errorf("unexpected cmd %v", cmd)
		}
		b, err := io.ReadAll(stdin)
		restored = append(restored, b...)
		return err
	}
	if err := dp.restoreK8s(ctx, snapshotUnit{PostgresMajor: 18}, archive); err != nil {
		t.Fatalf("restoreK8s: %v", err)
	}
	if !bytes.Equal(restored, pgdata) {
		t.Fatalf("restored %d bytes, want %d", len(restored), len(pgdata))
	}
	if _, err := client.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err != nil {
		t.Fatalf("restored PVC missing: %v", err)
	}
	if _, err := client.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{}); err != nil {
		t.Fatalf("restored Postgres pod missing: %v", err)
	}
	dp.lockTestSnapshot()
}

func (dp *SharedDataPlane) lockTestSnapshot() {
	unlock := dp.LockMutations()
	unlock()
	unlock = dp.LockSnapshot()
	unlock()
}

func TestProviderAccessorsAndLocking(t *testing.T) {
	dp, _ := NewSharedDataPlane(DataPlaneConfig{Mode: "shared", Runtime: "docker", Version: 18, InstanceID: "acc"})
	p := New(store.NewMemoryResourceStore(), WithDataPlane(dp))
	if p.DataPlane() != dp {
		t.Fatal("DataPlane accessor mismatch")
	}
	p.SetKMSStore(nil)
	routes := p.Routes()
	if len(routes) == 0 || routes["AlloyDB.CreateCluster"] == nil {
		t.Fatalf("routes = %d", len(routes))
	}
}
