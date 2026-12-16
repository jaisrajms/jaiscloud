package sparkhelpers

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
)

func TestJobTTLSeconds(t *testing.T) {
	assert.Nil(t, JobTTLSeconds(0), "zero disables the TTL")
	assert.Nil(t, JobTTLSeconds(-time.Second), "negative disables the TTL")

	got := JobTTLSeconds(time.Hour)
	require.NotNil(t, got)
	assert.EqualValues(t, 3600, *got)

	got = JobTTLSeconds(1500 * time.Millisecond)
	require.NotNil(t, got)
	assert.EqualValues(t, 2, *got, "fractional seconds round up")
}

func TestSubmitClientMode_PropagatesTTL(t *testing.T) {
	k8s := fake.NewSimpleClientset()
	ctx := context.Background()

	ttl := int32(120)
	job := ClientModeJob{
		JobID:                   "ttl-job",
		Namespace:               "jaiscloud",
		Image:                   "spark-test:latest",
		EntryPoint:              JarEntryPoint{JarURI: "local:///app.jar"},
		TTLSecondsAfterFinished: &ttl,
	}
	handle, err := SubmitClientMode(ctx, k8s, job)
	require.NoError(t, err)

	created, err := k8s.BatchV1().Jobs("jaiscloud").Get(ctx, handle.JobName, metav1.GetOptions{})
	require.NoError(t, err)
	require.NotNil(t, created.Spec.TTLSecondsAfterFinished)
	assert.Equal(t, ttl, *created.Spec.TTLSecondsAfterFinished)

	// A nil TTL leaves the Job field unset (TTL disabled).
	job.JobID = "no-ttl-job"
	job.TTLSecondsAfterFinished = nil
	handle, err = SubmitClientMode(ctx, k8s, job)
	require.NoError(t, err)
	created, err = k8s.BatchV1().Jobs("jaiscloud").Get(ctx, handle.JobName, metav1.GetOptions{})
	require.NoError(t, err)
	assert.Nil(t, created.Spec.TTLSecondsAfterFinished)
}
