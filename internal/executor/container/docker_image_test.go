package container

import (
	"context"
	"testing"

	"jaiscloud/internal/docker"
	"net/http"
)

type recordingCodeLoader struct {
	called bool
}

func (l *recordingCodeLoader) LoadCode(context.Context, string, string, string) ([]byte, error) {
	l.called = true
	return []byte("zip"), nil
}

// An image-backed function must not fetch or bind a code archive: the image
// carries its own code. The code loader is present but must not be called.
func TestDockerExecutor_ImageFunctionSkipsCodeMount(t *testing.T) {
	fake := &fakeDockerTransport{}
	client := docker.New(docker.Config{Client: &http.Client{Transport: fake}})
	loader := &recordingCodeLoader{}

	e := NewDockerExecutor(
		Config{Mode: "docker", InstanceID: "img", Network: "jaiscloud-net"},
		testProfile{}, nil, WithDockerClient(client),
	)
	defer e.Close()
	e.SetCodeLoader(loader)

	_, _, codeDir, _, err := e.startContainer(context.Background(), Request{
		FunctionName: "imgfn",
		AccountID:    "acct",
		Image:        "example.com/fn:1",
	}, "example.com/fn:1", 9101)
	if err != nil {
		t.Fatalf("startContainer: %v", err)
	}
	if loader.called {
		t.Fatal("code loader must not be called for an image function")
	}
	if codeDir != "" {
		t.Fatalf("codeDir = %q, want empty (no code mount)", codeDir)
	}
	if fake.createBody == nil {
		t.Fatal("no container create body captured")
	}
	hostCfg, _ := fake.createBody["HostConfig"].(map[string]any)
	if binds, _ := hostCfg["Binds"].([]any); len(binds) != 0 {
		t.Fatalf("image function must not bind a code archive, got Binds: %v", binds)
	}
}
