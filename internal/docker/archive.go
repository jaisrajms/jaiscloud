package docker

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
)

// ContainerState is the subset of `docker inspect` state used by data-plane
// lifecycle code.
type ContainerState struct {
	Running   bool   `json:"Running"`
	ExitCode  int    `json:"ExitCode"`
	Status    string `json:"Status"`
	StartedAt string `json:"StartedAt"`
}

// ContainerInspect returns the container's runtime state.
func (c *Client) ContainerInspect(ctx context.Context, idOrName string) (ContainerState, error) {
	body, status, err := c.Call(ctx, http.MethodGet, "/containers/"+url.PathEscape(idOrName)+"/json", nil)
	if err != nil {
		return ContainerState{}, err
	}
	if status == http.StatusNotFound {
		return ContainerState{}, ErrNotFound
	}
	if status >= 300 {
		return ContainerState{}, fmt.Errorf("docker inspect %s: HTTP %d: %s", idOrName, status, strings.TrimSpace(string(body)))
	}
	var resp struct {
		State ContainerState `json:"State"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return ContainerState{}, fmt.Errorf("docker inspect %s: %w", idOrName, err)
	}
	return resp.State, nil
}

// ErrNotFound is returned when a container or archive path does not exist.
var ErrNotFound = fmt.Errorf("docker: not found")

// ContainerStart starts an existing container.
func (c *Client) ContainerStart(ctx context.Context, idOrName string) error {
	body, status, err := c.Call(ctx, http.MethodPost, "/containers/"+url.PathEscape(idOrName)+"/start", nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotModified {
		return nil
	}
	if status >= 300 {
		return fmt.Errorf("docker start %s: HTTP %d: %s", idOrName, status, strings.TrimSpace(string(body)))
	}
	return nil
}

// ContainerStop stops a container gracefully with the given timeout; a
// timeout of 0 uses Docker's default.
func (c *Client) ContainerStop(ctx context.Context, idOrName string, timeoutSeconds int) error {
	path := "/containers/" + url.PathEscape(idOrName) + "/stop"
	if timeoutSeconds > 0 {
		path += fmt.Sprintf("?t=%d", timeoutSeconds)
	}
	body, status, err := c.Call(ctx, http.MethodPost, path, nil)
	if err != nil {
		return err
	}
	if status == http.StatusNotFound || status == http.StatusNotModified {
		return nil
	}
	if status >= 300 {
		return fmt.Errorf("docker stop %s: HTTP %d: %s", idOrName, status, strings.TrimSpace(string(body)))
	}
	return nil
}

// ArchiveGet streams a tar archive of path from the container's filesystem.
func (c *Client) ArchiveGet(ctx context.Context, idOrName, path string) (io.ReadCloser, error) {
	u := "/containers/" + url.PathEscape(idOrName) + "/archive?path=" + url.QueryEscape(path)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://docker/"+APIVersion+u, nil)
	if err != nil {
		return nil, err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusNotFound {
		resp.Body.Close()
		return nil, ErrNotFound
	}
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		return nil, fmt.Errorf("docker archive get %s: HTTP %d: %s", idOrName, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return resp.Body, nil
}

// ArchivePut streams a tar archive into the container filesystem at path.
func (c *Client) ArchivePut(ctx context.Context, idOrName, path string, r io.Reader) error {
	u := "/containers/" + url.PathEscape(idOrName) + "/archive?path=" + url.QueryEscape(path)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "http://docker/"+APIVersion+u, r)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-tar")
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("docker archive put %s: HTTP %d: %s", idOrName, resp.StatusCode, strings.TrimSpace(string(b)))
	}
	return nil
}
