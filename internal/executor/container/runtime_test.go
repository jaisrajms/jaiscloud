package container

import (
	"context"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"jaiscloud/internal/docker"
	"jaiscloud/internal/executor/lambdaruntime"
)

type runtimeProfile struct{ testProfile }

func (runtimeProfile) Name() string { return "lambda" }

func (runtimeProfile) RuntimeEnv(cfg Config, req Request) []EnvVar {
	env := testProfile{}.RuntimeEnv(cfg, req)
	if req.RuntimeAPI {
		env = append(env, EnvVar{Name: "AWS_LAMBDA_RUNTIME_API", Value: "127.0.0.1:9001"})
	}
	return env
}

func TestK8sRuntimeImagePodHasNativeSidecarAndNoService(t *testing.T) {
	client := fake.NewSimpleClientset()
	e := &K8sExecutor{
		cfg: Config{
			Namespace:                 "jaiscloud",
			InstanceID:                "testinst",
			RuntimeSidecarImage:       "jaiscloud:test",
			JaisCloudEndpoint:         "http://jc:4566",
			RuntimeStartupTimeoutSecs: 1,
			ImagePullSecrets:          []string{"registry-creds"},
		},
		profile: runtimeProfile{},
		client:  client,
		runtime: lambdaruntime.New(time.Second),
		pods:    make(map[string]*warmPod),
	}
	pod, err := e.createPod(context.Background(), Request{FunctionName: "img", Image: "example/fn:1", TimeoutSecs: 3})
	require.NoError(t, err)
	require.True(t, pod.runtimeAPI)
	require.NotEmpty(t, pod.runtimeToken)

	got, err := client.CoreV1().Pods("jaiscloud").Get(context.Background(), pod.name, metav1.GetOptions{})
	require.NoError(t, err)
	require.Len(t, got.Spec.InitContainers, 1)
	sidecar := got.Spec.InitContainers[0]
	assert.Equal(t, "jaiscloud-runtime", sidecar.Name)
	require.NotNil(t, sidecar.RestartPolicy)
	assert.Equal(t, "Always", string(*sidecar.RestartPolicy))
	assert.Equal(t, []string{runtimeSidecarArg}, sidecar.Args)
	require.NotNil(t, sidecar.StartupProbe)
	assert.NotNil(t, sidecar.StartupProbe.TCPSocket)
	assert.Equal(t, 9002, sidecar.StartupProbe.TCPSocket.Port.IntValue())

	require.Len(t, got.Spec.ImagePullSecrets, 1)
	assert.Equal(t, "registry-creds", got.Spec.ImagePullSecrets[0].Name)
	require.Len(t, got.Spec.Containers, 1)
	assert.Nil(t, got.Spec.Containers[0].ReadinessProbe)
	assert.Empty(t, got.Spec.Containers[0].Ports)

	_, err = client.CoreV1().Services("jaiscloud").Get(context.Background(), pod.name, metav1.GetOptions{})
	assert.Error(t, err, "runtime pods are reached outbound by their sidecar, not through a Service")
}

func TestDockerRuntimeImageSharesSidecarNamespace(t *testing.T) {
	fake := &fakeDockerTransport{}
	client := docker.New(docker.Config{Client: &http.Client{Transport: fake}})
	e := NewDockerExecutor(
		Config{
			Mode:                      "docker",
			InstanceID:                "rt",
			Network:                   "jaiscloud-net",
			RuntimeSidecarImage:       "jaiscloud:test",
			JaisCloudEndpoint:         "http://host.docker.internal:4566",
			RuntimeStartupTimeoutSecs: 1,
		},
		runtimeProfile{}, nil, WithDockerClient(client),
	)
	defer e.Close()
	c, err := e.startRuntimeContainer(context.Background(), Request{FunctionName: "img", Image: "example/fn:1", TimeoutSecs: 3}, "example/fn:1")
	require.NoError(t, err)
	require.True(t, c.runtimeAPI)
	require.NotEmpty(t, c.sidecarID)
	require.Len(t, fake.createBodies, 2, "sidecar then function")

	sidecar := fake.createBodies[0]
	assert.Equal(t, []any{runtimeSidecarArg}, sidecar["Cmd"])
	sidecarEnv := envValues(sidecar["Env"])
	assert.NotEmpty(t, sidecarEnv[envRuntimeToken])
	assert.Equal(t, "http://host.docker.internal:4566/_jaiscloud/lambda/runtime", sidecarEnv[envRuntimeUpstream])

	fn := fake.createBodies[1]
	hostCfg, _ := fn["HostConfig"].(map[string]any)
	assert.Equal(t, "container:"+c.sidecarID, hostCfg["NetworkMode"])
	fnEnv := envValues(fn["Env"])
	assert.Equal(t, "127.0.0.1:9001", fnEnv["AWS_LAMBDA_RUNTIME_API"])
	assert.Empty(t, fnEnv[envRuntimeToken], "function code must not receive the sidecar credential")
}

func envValues(v any) map[string]string {
	out := map[string]string{}
	items, _ := v.([]any)
	for _, item := range items {
		s, _ := item.(string)
		if i := strings.IndexByte(s, '='); i >= 0 {
			out[s[:i]] = s[i+1:]
		}
	}
	return out
}
