package dataproc

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"jaiscloud/internal/clock"
	dpstore "jaiscloud/internal/gcp/store/dataproc"
	"jaiscloud/internal/platform"
	"jaiscloud/internal/store"
)

// TestRunJob_SubmitClientModeWithFakeK8s exercises the k8s path with a fake
// clientset: the spark-submit k8s Job is created (submission path), and the
// owner-patch/cleanup wiring is exercised without a live cluster.
func TestRunJob_SubmitClientModeWithFakeK8s(t *testing.T) {
	k8s := fake.NewSimpleClientset()
	p := NewService(dpstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		WithK8s(k8s, "jaiscloud", nil),
		WithSparkImage("spark:test"),
	)
	t.Cleanup(func() { p.Shutdown(context.Background()) })

	j := dpstore.Job{
		ProjectID: "proj",
		Region:    "us-central1",
		JobID:     "j1",
		Type:      "pysparkJob",
		TypeJob:   []byte(`{"mainPythonFileUri":"gs://b/main.py"}`),
		Status:    dpstore.JobStatus{State: "RUNNING", StateStartTime: clock.Now().UTC()},
	}
	if err := p.store.CreateJob(context.Background(), "proj", "us-central1", j); err != nil {
		t.Fatalf("create job: %v", err)
	}

	// Run in a goroutine; the fake clientset means SubmitClientMode creates a
	// k8s Job but WaitTerminal blocks (no controller). Cancel after a short
	// window to exercise the cancel-context map.
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.runJob(ctx, "proj", "us-central1", j, "", "", nil)
	}()

	// Wait until the spark-submit Job appears, then cancel the core context.
	require.Eventually(t, func() bool {
		jobs, err := k8s.BatchV1().Jobs("jaiscloud").List(context.Background(), metav1.ListOptions{})
		if err != nil || len(jobs.Items) == 0 {
			return false
		}
		ttl := jobs.Items[0].Spec.TTLSecondsAfterFinished
		return ttl != nil && *ttl == 3600
	}, 5*time.Second, 10*time.Millisecond, "spark Job should get the default 1h TTL")

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("runJob did not exit after cancel")
	}
}

func TestService_SparkJobTTLDefaultsAndOverride(t *testing.T) {
	ms := dpstore.NewMemoryStore()
	rs := store.NewMemoryResourceStore()

	s := NewService(ms, rs)
	require.NotNil(t, s.sparkJobTTL)
	require.EqualValues(t, 3600, *s.sparkJobTTL)

	s = NewService(ms, rs, WithSparkJobTTL(5*time.Minute))
	require.NotNil(t, s.sparkJobTTL)
	require.EqualValues(t, 300, *s.sparkJobTTL)

	s = NewService(ms, rs, WithSparkJobTTL(0))
	require.Nil(t, s.sparkJobTTL)
}

// TestRunJobResyncsPlatformRefsBeforeSubmit proves the per-job re-sync: a job
// submitted after the source ConfigMap changed sees the new data in the
// workload namespace before the driver is handed to the executor.
func TestRunJobResyncsPlatformRefsBeforeSubmit(t *testing.T) {
	k8s := fake.NewSimpleClientset()
	ctx := context.Background()
	source := func(data string) *corev1.ConfigMap {
		return &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "app-config", Namespace: "jaiscloud-src"},
			Data:       map[string]string{"key": data},
		}
	}
	_, err := k8s.CoreV1().ConfigMaps("jaiscloud-src").Create(ctx, source("v1"), metav1.CreateOptions{})
	require.NoError(t, err)

	cfg := &platform.PlatformConfig{
		ReplicateRefs: true,
		RefsNamespace: "jaiscloud-src",
		Volumes: []platform.VolumeSpec{{
			Name:   "app-config",
			Source: platform.VolumeSource{Kind: "configMap", ConfigMap: &platform.ConfigMapSource{Name: "app-config"}},
			Mounts: []platform.MountSpec{{MountPath: "/etc/app"}},
		}},
	}
	fe := &fakeExecutor{}
	p := NewService(dpstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		WithK8s(k8s, "jaiscloud", cfg),
		WithExecutor(fe),
		WithSparkImage("spark:test"),
	)
	t.Cleanup(func() { p.Shutdown(context.Background()) })

	runWithSource := func(jobID string) string {
		j := newTestJob()
		j.JobID = jobID
		j.JobUUID = "uuid-" + jobID
		require.NoError(t, p.store.CreateJob(ctx, "proj", "us-central1", j))

		var seen string
		fe.onSubmit = func() {
			cm, gerr := k8s.CoreV1().ConfigMaps("dest-ns").Get(ctx, "app-config", metav1.GetOptions{})
			if gerr == nil {
				seen = cm.Data["key"]
			}
		}
		p.runJobWithCtx(ctx, "proj", "us-central1", j, "", "dest-ns", nil)
		return seen
	}

	require.Equal(t, "v1", runWithSource("j-refs-1"),
		"the copy must exist in the workload namespace before Submit")

	// Rotate the source and submit again: the per-job sync must refresh the copy.
	cm, err := k8s.CoreV1().ConfigMaps("jaiscloud-src").Get(ctx, "app-config", metav1.GetOptions{})
	require.NoError(t, err)
	cm.Data["key"] = "v2"
	_, err = k8s.CoreV1().ConfigMaps("jaiscloud-src").Update(ctx, cm, metav1.UpdateOptions{})
	require.NoError(t, err)
	require.Equal(t, "v2", runWithSource("j-refs-2"),
		"a changed source must be re-synced before the next Submit")
}

// TestSubmitJobAsOperation_K8sDoneFalseThenCompletes verifies the CB-2 contract:
// in k8s mode a SubmitJobAsOperation returns a not-done operation (job still
// RUNNING), and finishJob flips it to done=true with the terminal job response.
func TestSubmitJobAsOperation_K8sDoneFalseThenCompletes(t *testing.T) {
	k8s := fake.NewSimpleClientset()
	p := NewService(dpstore.NewMemoryStore(), store.NewMemoryResourceStore(),
		WithK8s(k8s, "jaiscloud", nil),
		WithSparkImage("spark:test"),
	)
	// Unblock the runJob goroutine spawned by submitJob.
	t.Cleanup(func() { p.Shutdown(context.Background()) })

	ctx := context.Background()
	if _, _, err := p.CreateCluster(ctx, "proj", "us-central1", "c1", gceInput()); err != nil {
		t.Fatalf("create cluster: %v", err)
	}

	op, err := p.SubmitJobAsOperation(ctx, "proj", "us-central1", JobInputFromMap(map[string]any{
		"reference": map[string]any{"jobId": "j1"},
		"placement": map[string]any{"clusterName": "c1"},
		"pysparkJob": map[string]any{
			"mainPythonFileUri": "gs://b/main.py",
		},
	}))
	if err != nil {
		t.Fatalf("SubmitJobAsOperation: %v", err)
	}
	if op.Done {
		t.Fatalf("expected done=false for a still-RUNNING k8s job, got %v", op.Done)
	}

	// Simulate terminal completion: finishJob writes DONE and flips the op.
	j, err := p.store.GetJob(ctx, "proj", "us-central1", "j1")
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	p.finishJob("proj", "us-central1", j, "DONE", "", nil)

	// Operation id == job id, so GetOperation finds it via the job id.
	got, err := p.GetOperation(ctx, "proj", "us-central1", "j1")
	if err != nil {
		t.Fatalf("GetOperation: %v", err)
	}
	if !got.Done {
		t.Fatalf("expected done=true after finishJob, got %v", got.Done)
	}
	var respMap map[string]any
	if err := json.Unmarshal([]byte(got.Response), &respMap); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if state := respMap["status"].(map[string]any)["state"]; state != "DONE" {
		t.Fatalf("expected response status DONE, got %v", state)
	}
}
