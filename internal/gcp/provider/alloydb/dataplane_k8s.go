package alloydb

import (
	"context"
	"fmt"
	"jaiscloud/internal/clock"
	"strings"
	"time"

	"jaiscloud/internal/model"

	authzv1 "k8s.io/api/authorization/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
)

func (dp *SharedDataPlane) k8sLabels() map[string]string {
	return map[string]string{
		"app":                            dp.podName,
		"jaiscloud.io/service":           "alloydb",
		"jaiscloud.io/managed-by":        "jaiscloud",
		"jaiscloud.io/alloydb-role":      "shared",
		"jaiscloud.io/alloydb-component": "postgres",
		"jaiscloud.io/deployment-key":    dp.cfg.InstanceID,
	}
}

func (dp *SharedDataPlane) ensureK8s(ctx context.Context) error {
	if dp.k8sClient == nil {
		return model.NewProviderError("FailedPrecondition", "AlloyDB data plane Kubernetes client is not configured", 400)
	}
	if err := dp.ensureK8sPVC(ctx); err != nil {
		return err
	}
	// Pod may exist from a previous run / restart.
	pod, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{})
	if err == nil {
		if pod.DeletionTimestamp != nil || pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
			_ = dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, dp.podName, metav1.DeleteOptions{})
			if werr := dp.waitPodGone(ctx, dp.podName); werr != nil {
				return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB Kubernetes Pod still terminating: %v", werr), 503)
			}
			pod = nil
		}
	} else if apierrors.IsNotFound(err) {
		pod = nil
	} else {
		return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB data plane Kubernetes API error: %v", err), 503)
	}
	if pod == nil {
		if err := dp.createK8sPod(ctx); err != nil {
			return err
		}
	}
	if err := dp.ensureK8sService(ctx); err != nil {
		return err
	}
	if err := dp.waitK8sPodReady(ctx); err != nil {
		return err
	}
	// Resolve endpoint: Service ClusterIP (preferred for AlloyDB ipAddress).
	svc, err := dp.k8sClient.CoreV1().Services(dp.namespace).Get(ctx, dp.serviceName, metav1.GetOptions{})
	if err != nil {
		return model.NewProviderError("Unavailable", fmt.Sprintf("resolve AlloyDB Kubernetes Service: %v", err), 503)
	}
	host := svc.Spec.ClusterIP
	if host == "" || host == corev1.ClusterIPNone {
		host = dp.serviceName + "." + dp.namespace + ".svc.cluster.local"
	}
	dp.host = host
	dp.port = 5432
	return dp.waitReady(ctx)
}

func (dp *SharedDataPlane) ensureK8sPVC(ctx context.Context) error {
	if pvc, err := dp.k8sClient.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err == nil {
		if pvc.DeletionTimestamp != nil {
			if werr := dp.waitPVCGone(ctx, dp.pvcName); werr != nil {
				return model.NewProviderError("Unavailable", fmt.Sprintf("previous AlloyDB Kubernetes PVC still terminating: %v", werr), 503)
			}
		} else {
			return nil
		}
	} else if !apierrors.IsNotFound(err) {
		return model.NewProviderError("Unavailable", fmt.Sprintf("check AlloyDB Kubernetes PVC: %v", err), 503)
	}
	pvc := &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{Name: dp.pvcName, Namespace: dp.namespace, Labels: dp.k8sLabels()},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{corev1.ResourceStorage: resource.MustParse("1Gi")},
			},
		},
	}
	if _, err := dp.k8sClient.CoreV1().PersistentVolumeClaims(dp.namespace).Create(ctx, pvc, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return model.NewProviderError("Unavailable", fmt.Sprintf("create AlloyDB Kubernetes PVC: %v", err), 503)
	}
	return nil
}

func (dp *SharedDataPlane) createK8sPod(ctx context.Context) error {
	labels := dp.k8sLabels()
	automount := false
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: dp.podName, Namespace: dp.namespace, Labels: labels},
		Spec: corev1.PodSpec{
			RestartPolicy:                corev1.RestartPolicyAlways,
			AutomountServiceAccountToken: &automount,
			Containers: []corev1.Container{{
				Name:  "postgres",
				Image: dp.image,
				Env: []corev1.EnvVar{
					{Name: "POSTGRES_USER", Value: "postgres"},
					{Name: "POSTGRES_PASSWORD", Value: "postgres"},
					{Name: "POSTGRES_DB", Value: "postgres"},
					{Name: "PGDATA", Value: dp.cfg.Pgdata},
				},
				Ports:        []corev1.ContainerPort{{Name: "postgres", ContainerPort: 5432}},
				VolumeMounts: []corev1.VolumeMount{{Name: "data", MountPath: dp.cfg.Pgdata}},
				ReadinessProbe: &corev1.Probe{
					ProbeHandler:        corev1.ProbeHandler{Exec: &corev1.ExecAction{Command: []string{"pg_isready", "-h", "127.0.0.1", "-p", "5432", "-U", "postgres"}}},
					InitialDelaySeconds: 2,
					PeriodSeconds:       2,
				},
			}},
			Volumes: []corev1.Volume{{
				Name: "data",
				VolumeSource: corev1.VolumeSource{
					PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: dp.pvcName},
				},
			}},
		},
	}
	if _, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Create(ctx, pod, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return model.NewProviderError("Unavailable", fmt.Sprintf("create AlloyDB Kubernetes Pod: %v", err), 503)
	}
	return nil
}

func (dp *SharedDataPlane) ensureK8sService(ctx context.Context) error {
	if _, err := dp.k8sClient.CoreV1().Services(dp.namespace).Get(ctx, dp.serviceName, metav1.GetOptions{}); err == nil {
		return nil
	} else if !apierrors.IsNotFound(err) {
		return model.NewProviderError("Unavailable", fmt.Sprintf("check AlloyDB Kubernetes Service: %v", err), 503)
	}
	labels := dp.k8sLabels()
	svc := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: dp.serviceName, Namespace: dp.namespace, Labels: labels},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: map[string]string{"app": dp.podName, "jaiscloud.io/alloydb-component": "postgres"},
			Ports:    []corev1.ServicePort{{Name: "postgres", Port: 5432, TargetPort: intstr.FromInt32(5432)}},
		},
	}
	if _, err := dp.k8sClient.CoreV1().Services(dp.namespace).Create(ctx, svc, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
		return model.NewProviderError("Unavailable", fmt.Sprintf("create AlloyDB Kubernetes Service: %v", err), 503)
	}
	return nil
}

func (dp *SharedDataPlane) waitK8sPodReady(ctx context.Context) error {
	deadline := clock.RealNow().Add(dp.cfg.ReadyTimeout)
	for clock.RealNow().Before(deadline) {
		pod, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{})
		if err == nil {
			for _, cond := range pod.Status.Conditions {
				if cond.Type == corev1.PodReady && cond.Status == corev1.ConditionTrue {
					return nil
				}
			}
			if pod.Status.Phase == corev1.PodFailed {
				return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB Kubernetes Pod failed: %s", pod.Status.Message), 503)
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(300 * time.Millisecond):
		}
	}
	return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB Kubernetes Pod did not become ready within %s", dp.cfg.ReadyTimeout), 503)
}

func (dp *SharedDataPlane) serverExists(ctx context.Context) bool {
	if dp.cfg.Runtime == "docker" {
		_, err := dp.dockerClient.ContainerInspect(ctx, dp.containerName())
		return err == nil
	}
	if dp.k8sClient == nil {
		return false
	}
	if _, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{}); err == nil {
		return true
	}
	if _, err := dp.k8sClient.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err == nil {
		return true
	}
	return false
}

func (dp *SharedDataPlane) stopK8s(ctx context.Context) error {
	if dp.k8sClient == nil {
		return nil
	}
	if err := dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, dp.podName, metav1.DeleteOptions{}); err != nil && !apierrors.IsNotFound(err) {
		return model.NewProviderError("Unavailable", fmt.Sprintf("delete AlloyDB Kubernetes Pod: %v", err), 503)
	}
	if err := dp.waitPodGone(ctx, dp.podName); err != nil {
		return model.NewProviderError("Unavailable", fmt.Sprintf("AlloyDB Kubernetes Pod still terminating: %v", err), 503)
	}
	return nil
}

func (dp *SharedDataPlane) resetK8s(ctx context.Context) {
	if dp.k8sClient == nil {
		return
	}
	_ = dp.k8sClient.CoreV1().Pods(dp.namespace).Delete(ctx, dp.podName, metav1.DeleteOptions{})
	_ = dp.k8sClient.CoreV1().Services(dp.namespace).Delete(ctx, dp.serviceName, metav1.DeleteOptions{})
	_ = dp.k8sClient.CoreV1().PersistentVolumeClaims(dp.namespace).Delete(ctx, dp.pvcName, metav1.DeleteOptions{})
	_ = dp.waitPVCGone(ctx, dp.pvcName)
}

func (dp *SharedDataPlane) waitPVCGone(ctx context.Context, name string) error {
	deadline := clock.RealNow().Add(60 * time.Second)
	for clock.RealNow().Before(deadline) {
		_, err := dp.k8sClient.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(200 * time.Millisecond):
		}
	}
	return fmt.Errorf("PVC %s did not terminate within 60s", name)
}

func (dp *SharedDataPlane) reconcileK8s(ctx context.Context) error {
	if dp.k8sClient == nil {
		return nil
	}
	hasPVC := false
	if _, err := dp.k8sClient.CoreV1().PersistentVolumeClaims(dp.namespace).Get(ctx, dp.pvcName, metav1.GetOptions{}); err == nil {
		hasPVC = true
	}
	podExists := false
	if _, err := dp.k8sClient.CoreV1().Pods(dp.namespace).Get(ctx, dp.podName, metav1.GetOptions{}); err == nil {
		podExists = true
	}
	if hasPVC && !podExists {
		if err := dp.ensureK8s(ctx); err != nil {
			return err
		}
	} else if podExists {
		if err := dp.ensureK8s(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (dp *SharedDataPlane) preflightK8s(ctx context.Context) error {
	if dp.k8sClient == nil {
		return fmt.Errorf("Kubernetes client is not configured; run in Kubernetes executor mode or set kube config")
	}
	if _, err := dp.k8sClient.Discovery().ServerVersion(); err != nil {
		return fmt.Errorf("Kubernetes API unreachable: %w", err)
	}
	if _, err := dp.k8sClient.CoreV1().Namespaces().Get(ctx, dp.namespace, metav1.GetOptions{}); err != nil {
		if apierrors.IsForbidden(err) {
			// cluster-scoped namespace get may be forbidden; pod create check below decides
		} else if apierrors.IsNotFound(err) {
			return fmt.Errorf("Kubernetes namespace %q not found; create it or set JAISCLOUD_K8S_NAMESPACE", dp.namespace)
		}
	}
	checks := []struct {
		resource, verb string
	}{
		{"pods", "create"}, {"pods", "delete"}, {"pods", "get"}, {"pods", "list"},
		{"services", "create"}, {"services", "delete"}, {"services", "get"},
		{"persistentvolumeclaims", "create"}, {"persistentvolumeclaims", "delete"}, {"persistentvolumeclaims", "get"},
		{"pods/exec", "create"},
	}
	var missing []string
	for _, c := range checks {
		ssar := &authzv1.SelfSubjectAccessReview{
			Spec: authzv1.SelfSubjectAccessReviewSpec{
				ResourceAttributes: &authzv1.ResourceAttributes{
					Namespace: dp.namespace,
					Resource:  strings.Split(c.resource, "/")[0],
					Subresource: func() string {
						if i := strings.Index(c.resource, "/"); i >= 0 {
							return c.resource[i+1:]
						}
						return ""
					}(),
					Verb: c.verb,
				},
			},
		}
		resp, err := dp.k8sClient.AuthorizationV1().SelfSubjectAccessReviews().Create(ctx, ssar, metav1.CreateOptions{})
		if err != nil {
			return fmt.Errorf("Kubernetes RBAC preflight failed: %w", err)
		}
		if !resp.Status.Allowed {
			missing = append(missing, c.verb+" "+c.resource)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("Kubernetes RBAC missing permissions in namespace %q: %s; update deploy/k8s/rbac-gcp.yaml", dp.namespace, strings.Join(missing, ", "))
	}
	if _, err := dp.k8sClient.StorageV1().StorageClasses().List(ctx, metav1.ListOptions{}); err != nil {
		// listing storageclasses may be forbidden; PVC create check above is primary
		if !apierrors.IsForbidden(err) && !apierrors.IsUnauthorized(err) {
			return fmt.Errorf("Kubernetes storage preflight failed: %w", err)
		}
	}
	return nil
}
