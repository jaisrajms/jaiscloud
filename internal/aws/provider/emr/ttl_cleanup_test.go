package emr

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"jaiscloud/internal/events"
	"jaiscloud/internal/store"
)

func TestEMRProvider_SparkJobTTLDefaultsAndOverride(t *testing.T) {
	ms := store.NewMemoryResourceStore()
	bus := events.NewEventBus()

	p := New(ms, bus)
	require.NotNil(t, p.sparkJobTTL)
	assert.EqualValues(t, 3600, *p.sparkJobTTL, "default TTL should be 1h")

	p = New(ms, bus, WithSparkJobTTL(5*time.Minute))
	require.NotNil(t, p.sparkJobTTL)
	assert.EqualValues(t, 300, *p.sparkJobTTL)

	p = New(ms, bus, WithSparkJobTTL(0))
	assert.Nil(t, p.sparkJobTTL, "zero disables the TTL")
}

func TestEMRProvider_NewCleansOrphans(t *testing.T) {
	ctx := context.Background()
	client := fake.NewSimpleClientset()
	labels := map[string]string{
		"app.kubernetes.io/managed-by": "jaiscloud",
		"jaiscloud.io/instance-id":     "inst-1",
	}
	failed := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "terminal-job", Namespace: "jaiscloud", Labels: labels},
		Status: batchv1.JobStatus{
			Failed: 1,
			Conditions: []batchv1.JobCondition{{
				Type: batchv1.JobFailed, Status: corev1.ConditionTrue, Message: "BackoffLimitExceeded",
			}},
		},
	}
	_, err := client.BatchV1().Jobs("jaiscloud").Create(ctx, failed, metav1.CreateOptions{})
	require.NoError(t, err)

	suspended := true
	suspendedJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{Name: "suspended-job", Namespace: "jaiscloud", Labels: labels},
		Spec:       batchv1.JobSpec{Suspend: &suspended},
	}
	_, err = client.BatchV1().Jobs("jaiscloud").Create(ctx, suspendedJob, metav1.CreateOptions{})
	require.NoError(t, err)

	p := New(store.NewMemoryResourceStore(), events.NewEventBus(),
		WithK8s(client, "jaiscloud", nil),
		WithInstanceID("inst-1"),
	)
	t.Cleanup(func() { p.Shutdown(ctx) })

	_, err = client.BatchV1().Jobs("jaiscloud").Get(ctx, "terminal-job", metav1.GetOptions{})
	assert.True(t, apierrors.IsNotFound(err), "terminal Job should be deleted on startup, got err=%v", err)

	got, err := client.BatchV1().Jobs("jaiscloud").Get(ctx, "suspended-job", metav1.GetOptions{})
	require.NoError(t, err)
	if got.Spec.Suspend != nil {
		assert.False(t, *got.Spec.Suspend, "suspended Job should be re-adopted")
	}
}
