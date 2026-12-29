package alloydb

import (
	"archive/tar"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"jaiscloud/internal/clock"
	"os"
	"path/filepath"
	"strings"
	"time"

	"jaiscloud/internal/k8shelpers"
	"jaiscloud/internal/model"
	"jaiscloud/internal/snapshottypes"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

// k8sExecStream is a test seam around the Kubernetes exec transport.
var k8sExecStream = k8shelpers.ExecStream

const (
	alloydbSnapshotFormat  = 1
	alloydbManifestName    = "dataplanes/alloydb/manifest.json"
	alloydbUnitArchiveName = "units/shared/pgdata.tar"
)

type snapshotManifest struct {
	FormatVersion int            `json:"format_version"`
	Service       string         `json:"service"`
	Mode          string         `json:"mode"`
	Runtime       string         `json:"runtime"`
	CreatedAt     string         `json:"created_at,omitempty"`
	Units         []snapshotUnit `json:"units"`
}

type snapshotUnit struct {
	ID            string `json:"id"`
	Image         string `json:"image"`
	PostgresMajor int    `json:"postgres_major"`
	Pgdata        string `json:"pgdata"`
	Archive       string `json:"archive"`
	SizeBytes     int64  `json:"size_bytes"`
	SHA256        string `json:"sha256"`
}

// Name implements snapshottypes.DataPlaneSnapshotter.
func (dp *SharedDataPlane) Name() string { return "alloydb" }

// CreateSnapshot writes dataplanes/alloydb entries (PGDATA volume tar + manifest).
func (dp *SharedDataPlane) CreateSnapshot(ctx context.Context, tw snapshottypes.TarWriter, metadataOnly bool) error {
	if dp == nil || !dp.Enabled() || metadataOnly {
		return nil
	}
	if !dp.serverExists(ctx) {
		// No server provisioned yet -> metadata-only snapshot (no data section).
		return nil
	}
	if _, err := dp.Ensure(ctx); err != nil {
		return fmt.Errorf("alloydb snapshot: ensure server: %w", err)
	}

	// Capture PGDATA archive into a temp file while the DB is quiesced, then
	// always restart/readiness on exit.
	tmp, err := os.CreateTemp("", "jaiscloud-alloydb-pgdata-*.tar")
	if err != nil {
		return fmt.Errorf("alloydb snapshot: create temp archive: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	defer tmp.Close()

	var captureErr error
	if dp.cfg.Runtime == "docker" {
		captureErr = dp.captureDockerPGDATA(ctx, tmp)
	} else {
		captureErr = dp.captureK8sPGDATA(ctx, tmp)
	}
	// Always restart/readiness after quiesce, even if archive failed.
	restartCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), dp.cfg.ReadyTimeout+30*time.Second)
	defer cancel()
	if restartErr := dp.restartAfterSnapshot(restartCtx); restartErr != nil {
		if captureErr == nil {
			return fmt.Errorf("alloydb snapshot: restart server: %w", restartErr)
		}
		return fmt.Errorf("alloydb snapshot: %v (restart also failed: %v)", captureErr, restartErr)
	}
	if captureErr != nil {
		return captureErr
	}

	info, err := tmp.Stat()
	if err != nil {
		return err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h := sha256.New()
	if _, err := io.Copy(h, tmp); err != nil {
		return err
	}
	if _, err := tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}
	unit := snapshotUnit{
		ID:            "shared",
		Image:         dp.image,
		PostgresMajor: dp.cfg.Version,
		Pgdata:        dp.pgdataPath,
		Archive:       alloydbUnitArchiveName,
		SizeBytes:     info.Size(),
		SHA256:        hex.EncodeToString(h.Sum(nil)),
	}
	if err := writeTarFile(tw, "dataplanes/alloydb/"+alloydbUnitArchiveName, tmp, info.Size()); err != nil {
		return err
	}
	manifest := snapshotManifest{
		FormatVersion: alloydbSnapshotFormat,
		Service:       "alloydb",
		Mode:          dp.cfg.Mode,
		Runtime:       dp.cfg.Runtime,
		CreatedAt:     clock.RealNow().UTC().Format(time.RFC3339),
		Units:         []snapshotUnit{unit},
	}
	mb, err := json.Marshal(manifest)
	if err != nil {
		return err
	}
	return writeTarBytes(tw, alloydbManifestName, mb)
}

func writeTarFile(tw snapshottypes.TarWriter, name string, r io.Reader, size int64) error {
	hdr := &tar.Header{Name: name, Typeflag: tar.TypeReg, Size: size, Mode: 0o600}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	_, err := io.Copy(tw, r)
	return err
}

func writeTarBytes(tw snapshottypes.TarWriter, name string, b []byte) error {
	return writeTarFile(tw, name, strings.NewReader(string(b)), int64(len(b)))
}

func (dp *SharedDataPlane) captureDockerPGDATA(ctx context.Context, out io.Writer) error {
	// Stop gracefully; verify stopped state before reading files.
	if err := dp.dockerClient.ContainerStop(ctx, dp.containerName(), 30); err != nil {
		return fmt.Errorf("alloydb snapshot: stop container: %w", err)
	}
	st, err := dp.dockerClient.ContainerInspect(ctx, dp.containerName())
	if err != nil {
		return fmt.Errorf("alloydb snapshot: inspect stopped container: %w", err)
	}
	if st.Running {
		return fmt.Errorf("alloydb snapshot: container did not stop cleanly")
	}
	rc, err := dp.dockerClient.ArchiveGet(ctx, dp.containerName(), dp.pgdataPath)
	if err != nil {
		return fmt.Errorf("alloydb snapshot: read PGDATA archive: %w", err)
	}
	defer rc.Close()
	// Normalise paths to be relative to container root (no leading slash), so
	// restore can PUT the archive at "/" and recreate the exact layout.
	return normalizeArchive(rc, out, strings.TrimPrefix(dp.pgdataPath, "/"))
}

func normalizeArchive(src io.Reader, dst io.Writer, pgdataRel string) error {
	tr := tar.NewReader(src)
	tw := tar.NewWriter(dst)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		name := strings.TrimPrefix(filepath.ToSlash(hdr.Name), "./")
		name = strings.TrimPrefix(name, "/")
		// Docker archive of a path may include the full path, only the base
		// directory, or relative contents; normalize so every entry sits under
		// pgdataRel.
		if name != pgdataRel && !strings.HasPrefix(name, pgdataRel+"/") {
			if name == "." || name == "" {
				continue
			}
			base := filepath.Base(pgdataRel)
			if name == base || strings.HasPrefix(name, base+"/") {
				name = pgdataRel + strings.TrimPrefix(name, base)
			} else {
				name = pgdataRel + "/" + name
			}
		}
		hdr.Name = name
		if err := tw.WriteHeader(hdr); err != nil {
			return err
		}
		if hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA {
			if _, err := io.Copy(tw, tr); err != nil {
				return err
			}
		}
	}
	return tw.Close()
}

func (dp *SharedDataPlane) restartAfterSnapshot(ctx context.Context) error {
	if dp.cfg.Runtime == "docker" {
		if err := dp.dockerClient.ContainerStart(ctx, dp.containerName()); err != nil {
			return err
		}
		if err := dp.waitReady(ctx); err != nil {
			return err
		}
		dp.containerID = dp.containerName()
		return nil
	}
	// K8s: recreate the Postgres Pod if snapshot had deleted it.
	return dp.ensureK8s(ctx)
}

func (dp *SharedDataPlane) captureK8sPGDATA(ctx context.Context, out io.Writer) error {
	if dp.k8sClient == nil || dp.k8sConfig == nil {
		return fmt.Errorf("alloydb snapshot: Kubernetes client/rest config missing")
	}
	// Delete Postgres Pod (keep PVC) then run a helper Pod that streams a tar of
	// the data volume through exec.
	if err := dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, dp.podName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete postgres pod before snapshot: %w", err)
	}
	if err := dp.waitPodGone(ctx, dp.podName); err != nil {
		return fmt.Errorf("postgres pod did not terminate before snapshot: %w", err)
	}
	helperName := dp.podName + "-snap"
	forced := int64(5)
	if err := dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, helperName, metav1.DeleteOptions{GracePeriodSeconds: &forced}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete stale helper pod: %w", err)
	}
	if err := dp.createHelperPod(ctx, helperName, []string{"sh", "-c", "sleep 3600"}); err != nil {
		return err
	}
	if err := dp.waitK8sPodByNameReady(ctx, helperName); err != nil {
		_ = dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(context.WithoutCancel(ctx), helperName, metav1.DeleteOptions{})
		return err
	}
	rel := strings.TrimPrefix(dp.pgdataPath, "/")
	cmd := []string{"tar", "-C", "/", "-cf", "-", rel}
	err := k8sExecStream(ctx, dp.k8sConfig, dp.k8sClient, dp.namespace, helperName, "postgres", cmd, nil, out, io.Discard)
	delErr := dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(context.WithoutCancel(ctx), helperName, metav1.DeleteOptions{})
	if delErr != nil && !apierrors.IsNotFound(delErr) && err == nil {
		err = delErr
	}
	if werr := dp.waitPodGone(context.WithoutCancel(ctx), helperName); werr != nil && err == nil {
		err = werr
	}
	return err
}

func (dp *SharedDataPlane) helperPod(helperName string, cmd []string) *corev1.Pod {
	automount := false
	labels := dp.k8sLabels()
	delete(labels, "jaiscloud.io/alloydb-component")
	labels["jaiscloud.io/alloydb-helper"] = "snapshot"
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: helperName, Namespace: dp.namespace, Labels: labels},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyNever,
			AutomountServiceAccountToken: &automount,
			Containers: []corev1.Container{{
				Name:         "postgres",
				Image:        dp.image,
				Command:      cmd,
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: dp.cfg.Pgdata}},
			}},
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: dp.pvcName},
				},
			}},
		},
	}
}

func (dp *SharedDataPlane) createHelperPod(ctx context.Context, name string, cmd []string) error {
	if err := dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, name, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete stale helper pod: %w", err)
	}
	if err := dp.waitPodGone(ctx, name); err != nil {
		return fmt.Errorf("stale helper pod not removed: %w", err)
	}
	_, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Create(ctx, dp.helperPod(name, cmd), metav1.CreateOptions{})
	if err != nil {
		return fmt.Errorf("create helper pod: %w", err)
	}
	return nil
}

func (dp *SharedDataPlane) waitK8sPodByNameReady(ctx context.Context, name string) error {
	deadline := clock.RealNow().Add(dp.cfg.ReadyTimeout)
	for clock.RealNow().Before(deadline) {
		pod, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Get(ctx, name, metav1.GetOptions{})
		lastStatus := ""
		if err == nil {
			lastStatus = string(pod.Status.Phase) + " " + pod.Status.Reason + " " + pod.Status.Message
			if pod.Status.Phase == corev1.PodRunning || pod.Status.Phase == corev1.PodSucceeded {
				return nil
			}
			if pod.Status.Phase == corev1.PodFailed {
				return fmt.Errorf("helper pod failed: %s", pod.Status.Message)
			}
		} else {
			lastStatus = err.Error()
		}
		if clock.RealNow().After(deadline) {
			return fmt.Errorf("pod %s not ready within %s (%s)", name, dp.cfg.ReadyTimeout, lastStatus)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return fmt.Errorf("pod %s not ready within %s", name, dp.cfg.ReadyTimeout)
}

func (dp *SharedDataPlane) waitPodGone(ctx context.Context, name string) error {
	deadline := clock.RealNow().Add(60 * time.Second)
	for clock.RealNow().Before(deadline) {
		_, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("pod %s did not terminate within 60s", name)
}

func (dp *SharedDataPlane) readStagedManifest(stagedDir string) (*snapshotManifest, error) {
	b, err := os.ReadFile(filepath.Join(stagedDir, "manifest.json"))
	if err != nil {
		return nil, err
	}
	var m snapshotManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("alloydb snapshot: invalid manifest: %w", err)
	}
	if m.FormatVersion != alloydbSnapshotFormat || m.Service != "alloydb" {
		return nil, fmt.Errorf("alloydb snapshot: unsupported manifest format/service (%d/%s)", m.FormatVersion, m.Service)
	}
	return &m, nil
}

func (dp *SharedDataPlane) dockerAvailable(ctx context.Context) bool {
	if dp.dockerClient == nil {
		return false
	}
	_, status, err := dp.dockerClient.Call(ctx, "GET", "/_ping", nil)
	return err == nil && status == 200
}

func (dp *SharedDataPlane) validateUnit(stagedDir string, u snapshotUnit) error {
	if cleanPath(u.Pgdata) != cleanPath(dp.cfg.Pgdata) {
		return fmt.Errorf("alloydb snapshot PGDATA path %q does not match configured %q; set JAISCLOUD_ALLOYDB_PGDATA to match", u.Pgdata, dp.cfg.Pgdata)
	}
	if u.PostgresMajor != dp.cfg.Version {
		return fmt.Errorf("alloydb snapshot requires PostgreSQL %d but this emulator is configured for %d; set JAISCLOUD_SQL_POSTGRES_VERSION=%d to restore", u.PostgresMajor, dp.cfg.Version, u.PostgresMajor)
	}
	if u.PostgresMajor < 13 || u.PostgresMajor > 18 {
		return fmt.Errorf("alloydb snapshot: unsupported postgres_major %d", u.PostgresMajor)
	}
	clean := filepath.Clean(u.Archive)
	if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
		return fmt.Errorf("alloydb snapshot: unsafe archive path %q", u.Archive)
	}
	path := filepath.Join(stagedDir, clean)
	info, err := os.Stat(path)
	if err != nil {
		return fmt.Errorf("alloydb snapshot: missing archive %q: %w", u.Archive, err)
	}
	if info.Size() != u.SizeBytes {
		return fmt.Errorf("alloydb snapshot: archive size mismatch (got %d want %d)", info.Size(), u.SizeBytes)
	}
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	if len(u.SHA256) != 64 {
		return fmt.Errorf("alloydb snapshot: sha256 is required (64 hex chars)")
	}
	if _, err := hex.DecodeString(u.SHA256); err != nil {
		return fmt.Errorf("alloydb snapshot: invalid sha256: %v", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != u.SHA256 {
		return fmt.Errorf("alloydb snapshot: archive checksum mismatch")
	}
	return validatePGDATATar(path, dp.cfg.Pgdata)
}

func cleanPath(p string) string {
	return strings.TrimSuffix(strings.TrimPrefix(filepath.ToSlash(p), "/"), "/")
}

// validatePGDATATar rejects tar members that could escape PGDATA or which the
// Docker/Kubernetes restore extractors would materialise as special files.
func validatePGDATATar(archivePath, pgdata string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	tr := tar.NewReader(f)
	wantRoot := cleanPath(pgdata)
	foundFile := false
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("alloydb snapshot: invalid PGDATA tar: %w", err)
		}
		name := hdr.Name
		if strings.HasPrefix(name, "/") || strings.Contains(name, "\\") {
			return fmt.Errorf("alloydb snapshot: unsafe tar member %q", name)
		}
		clean := filepath.ToSlash(filepath.Clean(name))
		if clean == ".." || strings.HasPrefix(clean, "../") || clean == "." || strings.Contains(clean, "/../") {
			return fmt.Errorf("alloydb snapshot: unsafe tar member %q", name)
		}
		if clean != wantRoot && !strings.HasPrefix(clean, wantRoot+"/") {
			return fmt.Errorf("alloydb snapshot: tar member %q is outside PGDATA %q", name, pgdata)
		}
		switch hdr.Typeflag {
		case tar.TypeReg, tar.TypeRegA:
			foundFile = true
		case tar.TypeDir:
		default:
			return fmt.Errorf("alloydb snapshot: unsupported tar member type %d for %q", hdr.Typeflag, name)
		}
	}
	if !foundFile {
		return fmt.Errorf("alloydb snapshot: PGDATA tar contains no files")
	}
	return nil
}

// InspectSnapshot validates staged dataplanes/alloydb entries read-only.
func (dp *SharedDataPlane) InspectSnapshot(ctx context.Context, stagedDir string) (map[string]any, error) {
	m, err := dp.readStagedManifest(stagedDir)
	if err != nil {
		return nil, err
	}
	valid := true
	var reason string
	if m.Mode != dp.cfg.Mode || m.Runtime != dp.cfg.Runtime {
		valid = false
		reason = fmt.Sprintf("snapshot mode/runtime %s/%s does not match this emulator %s/%s", m.Mode, m.Runtime, dp.cfg.Mode, dp.cfg.Runtime)
	}
	for _, u := range m.Units {
		if err := dp.validateUnit(stagedDir, u); err != nil {
			valid = false
			reason = err.Error()
			break
		}
	}
	images := make([]string, 0, len(m.Units))
	for _, u := range m.Units {
		images = append(images, u.Image)
	}
	return map[string]any{
		"mode":    m.Mode,
		"runtime": m.Runtime,
		"units":   len(m.Units),
		"images":  images,
		"postgres_majors": func() []int {
			out := make([]int, 0, len(m.Units))
			for _, u := range m.Units {
				out = append(out, u.PostgresMajor)
			}
			return out
		}(),
		"valid":            valid,
		"reason":           reason,
		"requires_owner":   false,
		"docker_available": dp.cfg.Runtime != "docker" || dp.dockerAvailable(ctx),
		"runtime_matches":  m.Runtime == dp.cfg.Runtime,
		"mode_matches":     m.Mode == dp.cfg.Mode,
	}, nil
}

// ValidateRestore checks the staged snapshot before any store mutation.
func (dp *SharedDataPlane) ValidateRestore(ctx context.Context, stagedDir string, metadataOnly bool) error {
	if metadataOnly {
		return nil
	}
	m, err := dp.readStagedManifest(stagedDir)
	if err != nil {
		return err
	}
	if m.Mode != dp.cfg.Mode || m.Runtime != dp.cfg.Runtime {
		return model.NewProviderError("FailedPrecondition", fmt.Sprintf("alloydb snapshot mode/runtime %s/%s does not match this emulator %s/%s; restore into the same mode and runtime or use metadata_only=true", m.Mode, m.Runtime, dp.cfg.Mode, dp.cfg.Runtime), 409)
	}
	for _, u := range m.Units {
		if err := dp.validateUnit(stagedDir, u); err != nil {
			return model.NewProviderError("InvalidArgument", err.Error(), 400)
		}
	}
	if dp.skipRuntimeCheck {
		return nil
	}
	if dp.cfg.Runtime == "docker" {
		if _, status, err := dp.dockerClient.Call(ctx, "GET", "/_ping", nil); err != nil || status != 200 {
			if err == nil {
				err = fmt.Errorf("HTTP %d", status)
			}
			return model.NewProviderError("Unavailable", fmt.Sprintf("Docker daemon unavailable for snapshot restore: %v", err), 503)
		}
	} else {
		if dp.k8sClient == nil || dp.k8sConfig == nil {
			return model.NewProviderError("Unavailable", "Kubernetes client unavailable for snapshot restore", 503)
		}
		if _, err := dp.k8sClient.Discovery().ServerVersion(); err != nil {
			return model.NewProviderError("Unavailable", fmt.Sprintf("Kubernetes API unavailable for snapshot restore: %v", err), 503)
		}
	}
	return nil
}

// Restore creates a fresh server and loads the staged PGDATA archive.
func (dp *SharedDataPlane) Restore(ctx context.Context, stagedDir string) error {
	unlock := dp.SnapshotLock()
	defer unlock()
	m, err := dp.readStagedManifest(stagedDir)
	if err != nil {
		return err
	}
	if len(m.Units) == 0 {
		return nil
	}
	u := m.Units[0]
	archivePath := filepath.Join(stagedDir, filepath.Clean(u.Archive))
	if dp.cfg.Runtime == "docker" {
		return dp.restoreDocker(ctx, u, archivePath)
	}
	return dp.restoreK8s(ctx, u, archivePath)
}

func (dp *SharedDataPlane) restoreDocker(ctx context.Context, u snapshotUnit, archivePath string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	// Fresh server: remove previous container if any.
	_ = dp.dockerClient.Remove(ctx, dp.containerName())
	if !dp.localImagePresent(ctx) {
		if err := dp.dockerPull(ctx); err != nil {
			return fmt.Errorf("alloydb restore: %w", err)
		}
	}
	body, err := json.Marshal(dp.dockerCreateBody())
	if err != nil {
		return err
	}
	id, err := dp.dockerClient.Create(ctx, dp.containerName(), body)
	if err != nil {
		return fmt.Errorf("alloydb restore: create container: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = dp.dockerClient.Remove(context.WithoutCancel(ctx), id)
			if dp.containerID == id {
				dp.containerID = ""
			}
		}
	}()
	if err := dp.dockerClient.ArchivePut(ctx, id, "/", f); err != nil {
		return fmt.Errorf("alloydb restore: upload PGDATA: %w", err)
	}
	if err := dp.dockerClient.ContainerStart(ctx, id); err != nil {
		return fmt.Errorf("alloydb restore: start container: %w", err)
	}
	dp.containerID = id
	if dp.addressing.Containerized() {
		dp.host = dp.containerName()
		dp.port = 5432
	} else {
		dp.host = dp.cfg.Host
		dp.port = dp.cfg.Port
	}
	if err := dp.waitReady(ctx); err != nil {
		return err
	}
	if dp.cfg.Version != u.PostgresMajor {
		return fmt.Errorf("alloydb restore: server major mismatch")
	}
	cleanup = false
	return nil
}

func (dp *SharedDataPlane) restoreK8s(ctx context.Context, u snapshotUnit, archivePath string) error {
	if dp.k8sClient == nil || dp.k8sConfig == nil {
		return fmt.Errorf("alloydb restore: Kubernetes client/rest config missing")
	}
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer f.Close()
	dp.resetK8s(ctx)
	if err := dp.waitPVCGone(ctx, dp.pvcName); err != nil {
		return fmt.Errorf("alloydb restore: previous PVC still terminating: %w", err)
	}
	if err := dp.ensureK8sPVC(ctx); err != nil {
		return err
	}
	helperName := dp.podName + "-restore"
	if err := dp.createHelperPod(ctx, helperName, []string{"sh", "-c", "sleep 3600"}); err != nil {
		return err
	}
	if err := dp.waitK8sPodByNameReady(ctx, helperName); err != nil {
		_ = dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(context.WithoutCancel(ctx), helperName, metav1.DeleteOptions{})
		return err
	}
	cmd := []string{"tar", "-C", "/", "-xf", "-"}
	if err := k8sExecStream(ctx, dp.k8sConfig, dp.k8sClient, dp.namespace, helperName, "postgres", cmd, f, io.Discard, io.Discard); err != nil {
		_ = dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(context.WithoutCancel(ctx), helperName, metav1.DeleteOptions{})
		return fmt.Errorf("alloydb restore: upload PGDATA to Kubernetes volume: %w", err)
	}
	if err := dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, helperName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return err
	}
	if err := dp.waitPodGone(ctx, helperName); err != nil {
		return fmt.Errorf("alloydb restore: helper pod still terminating: %w", err)
	}
	if err := dp.ensureK8s(ctx); err != nil {
		return err
	}
	if dp.cfg.Version != u.PostgresMajor {
		return fmt.Errorf("alloydb restore: server major mismatch")
	}
	return nil
}

// CleanupRestore removes resources created by a failed restore.
func (dp *SharedDataPlane) CleanupRestore(ctx context.Context) { dp.Reset(ctx) }

// keep imports used across build tags / future helper usage.
var (
	_ = corev1.Pod{}
	_ = intstr.FromInt32
	_ = resource.MustParse
)
