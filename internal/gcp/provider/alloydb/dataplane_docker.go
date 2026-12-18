package alloydb

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"

	"jaiscloud/internal/docker"
	"jaiscloud/internal/model"
)

func (dp *SharedDataPlane) containerName() string {
	return "jaiscloud-alloydb-" + docker.ShortInstance(dp.cfg.InstanceID)
}

func (dp *SharedDataPlane) ensureDocker(ctx context.Context) error {
	name := dp.containerName()
	state, err := dp.dockerClient.ContainerInspect(ctx, name)
	if err == nil {
		if !strings.HasPrefix(name, "jaiscloud-alloydb-") {
			return fmt.Errorf("alloydb data plane: refusing unexpected container name %q", name)
		}
		if !state.Running {
			if err := dp.dockerClient.ContainerStart(ctx, name); err != nil {
				return model.NewProviderError("Unavailable", fmt.Sprintf("start AlloyDB data plane container: %v", err), 503)
			}
		}
		dp.containerID = name
		if dp.addressing.Containerized() {
			dp.host = name
			dp.port = 5432
		} else {
			dp.host = dp.cfg.Host
			dp.port = dp.cfg.Port
		}
		return dp.waitReady(ctx)
	}
	if !errors.Is(err, docker.ErrNotFound) {
		// Inspect failure means daemon/transport problem.
		return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB data plane Docker daemon unavailable: %v", err), 503)
	}
	if !dp.localImagePresent(ctx) {
		if err := dp.dockerPull(ctx); err != nil {
			return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB data plane %v", err), 503)
		}
	}
	body := dp.dockerCreateBody()
	b, err := json.Marshal(body)
	if err != nil {
		return err
	}
	id, err := dp.dockerClient.Create(ctx, name, b)
	if err != nil {
		return model.NewProviderError("Unavailable", fmt.Sprintf("create AlloyDB data plane container: %v", err), 503)
	}
	if err := dp.dockerClient.ContainerStart(ctx, id); err != nil {
		_ = dp.dockerClient.Remove(context.WithoutCancel(ctx), id)
		return model.NewProviderError("Unavailable", fmt.Sprintf("start AlloyDB data plane container: %v", err), 503)
	}
	dp.containerID = id
	if dp.addressing.Containerized() {
		dp.host = name
		dp.port = 5432
	} else {
		dp.host = dp.cfg.Host
		dp.port = dp.cfg.Port
	}
	if err := dp.waitReady(ctx); err != nil {
		_ = dp.dockerClient.Remove(context.WithoutCancel(ctx), id)
		dp.containerID = ""
		return err
	}
	return nil
}

func (dp *SharedDataPlane) dockerCreateBody() map[string]any {
	labels := map[string]string{
		docker.LabelService:         "alloydb",
		"jaiscloud.io/alloydb-role": "shared",
	}
	if dp.cfg.InstanceID != "" {
		labels[docker.LabelInstance] = dp.cfg.InstanceID
	}
	hostCfg := map[string]any{"AutoRemove": false}
	exposed := map[string]any{"5432/tcp": map[string]any{}}
	if !dp.addressing.Containerized() {
		hostCfg["PortBindings"] = dp.addressing.PortBindings(5432, dp.cfg.Port)
	} else {
		hostCfg["NetworkMode"] = dp.addressing.Network
	}
	body := map[string]any{
		"Image": dp.image,
		"Env": []string{
			"POSTGRES_USER=postgres",
			"POSTGRES_PASSWORD=postgres",
			"POSTGRES_DB=postgres",
			"PGDATA=" + dp.cfg.Pgdata,
		},
		"Labels":       labels,
		"ExposedPorts": exposed,
		"HostConfig":   hostCfg,
	}
	if dp.addressing.Containerized() {
		body["NetworkingConfig"] = dp.addressing.NetworkingConfig(dp.containerName())
	}
	return body
}

func (dp *SharedDataPlane) preflightDocker(ctx context.Context) error {
	if _, status, err := dp.dockerClient.Call(ctx, "GET", "/_ping", nil); err != nil || status != 200 {
		if err == nil {
			err = fmt.Errorf("HTTP %d", status)
		}
		return fmt.Errorf("Docker daemon unavailable: %v (start Docker or set --executor-mode/use persistent mode)", err)
	}
	addr := docker.ResolveAddressing(os.Getenv(docker.EnvNetwork))
	if err := addr.Validate(); err != nil {
		return fmt.Errorf("Docker addressing invalid: %w", err)
	}
	dp.addressing = addr
	// Existing container can be attached without binding a new port.
	if _, err := dp.dockerClient.ContainerInspect(ctx, dp.containerName()); errors.Is(err, docker.ErrNotFound) {
		if !addr.Containerized() {
			ln, lerr := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", dp.cfg.Port))
			if lerr != nil {
				return fmt.Errorf("AlloyDB data plane port %d is already in use: %v (choose JAISCLOUD_ALLOYDB_PORT or free the port)", dp.cfg.Port, lerr)
			}
			_ = ln.Close()
		}
	}
	if !dp.localImagePresent(ctx) {
		// Local presence is a warning only; the image is pulled lazily on first CreateCluster.
		// Preflight stays read-only/offline-friendly.
	}
	return nil
}

func (dp *SharedDataPlane) resetDocker(ctx context.Context) {
	_ = dp.dockerClient.Remove(ctx, dp.containerName())
}

func (dp *SharedDataPlane) stopDocker(ctx context.Context) error {
	if _, err := dp.dockerClient.ContainerInspect(ctx, dp.containerName()); err != nil {
		return nil
	}
	if err := dp.dockerClient.ContainerStop(ctx, dp.containerName(), 30); err != nil {
		return model.NewProviderError("Unavailable", fmt.Sprintf("stop AlloyDB data plane container: %v", err), 503)
	}
	return nil
}
