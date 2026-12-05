package k8shelpers

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"reflect"

	corev1 "k8s.io/api/core/v1"
	k8serrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"jaiscloud/internal/platform"
)

// replicatedFromLabel records which namespace a copied ConfigMap/Secret was
// read from. It identifies copies in an adopted namespace (which is left in
// place on teardown) and lets an operator tell them apart from objects the
// namespace's owner created.
const replicatedFromLabel = "jaiscloud.io/replicated-from"

// ReplicateRefs copies each referenced ConfigMap/Secret from srcNS into dstNS,
// creating it when missing and updating it when its data, binary data or type
// differs from the source. It exists because a Kubernetes volume source is
// namespace-local: a workload placed in a per-resource namespace (a Dataproc
// cluster's, a Managed Kafka broker's) cannot mount an object that lives only in
// the emulator's own namespace.
//
// The copy carries only the referenced object's payload — data, binary data and
// Secret type. Source labels, annotations, ownerReferences, resourceVersion and
// the immutable flag are deliberately not copied: the copy holds no ownership
// relationship with the source, and an immutable copy could never be re-synced
// when the source rotates. Copies are labelled OwnerNamespaceLabels("") plus
// replicatedFromLabel so the emulator's substrate identity is visible on them.
//
// A referenced source that does not exist is logged and skipped (the pod then
// reports the mount failure exactly as it did before replication existed); any
// other failure is returned (joined across refs) so the caller can log it. The
// helper never writes into srcNS, and a call with srcNS == dstNS is a no-op.
func ReplicateRefs(ctx context.Context, client kubernetes.Interface, srcNS, dstNS string, refs []platform.ObjectRef) error {
	if client == nil || srcNS == "" || dstNS == "" || srcNS == dstNS || len(refs) == 0 {
		return nil
	}

	var errs []error
	for _, ref := range refs {
		if ref.Name == "" {
			continue
		}
		switch ref.Kind {
		case "configMap":
			if err := replicateConfigMap(ctx, client, srcNS, dstNS, ref.Name); err != nil {
				errs = append(errs, err)
			}
		case "secret":
			if err := replicateSecret(ctx, client, srcNS, dstNS, ref.Name); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func replicateConfigMap(ctx context.Context, client kubernetes.Interface, srcNS, dstNS, name string) error {
	src, err := client.CoreV1().ConfigMaps(srcNS).Get(ctx, name, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		slog.Warn("k8shelpers: referenced configmap missing in source namespace; skipping",
			"configmap", name, "namespace", srcNS)
		return nil
	}
	if err != nil {
		return fmt.Errorf("get configmap %s/%s: %w", srcNS, name, err)
	}
	return upsertConfigMap(ctx, client, dstNS, configMapCopy(src, srcNS, dstNS))
}

func replicateSecret(ctx context.Context, client kubernetes.Interface, srcNS, dstNS, name string) error {
	src, err := client.CoreV1().Secrets(srcNS).Get(ctx, name, metav1.GetOptions{})
	if k8serrors.IsNotFound(err) {
		slog.Warn("k8shelpers: referenced secret missing in source namespace; skipping",
			"secret", name, "namespace", srcNS)
		return nil
	}
	if err != nil {
		return fmt.Errorf("get secret %s/%s: %w", srcNS, name, err)
	}
	return upsertSecret(ctx, client, dstNS, secretCopy(src, srcNS, dstNS))
}

// replicaMeta builds the metadata every copy carries. The payload is filled in
// by the caller.
func replicaMeta(name, srcNS, dstNS string) metav1.ObjectMeta {
	labels := OwnerNamespaceLabels("")
	labels[replicatedFromLabel] = srcNS
	return metav1.ObjectMeta{Name: name, Namespace: dstNS, Labels: labels}
}

func configMapCopy(src *corev1.ConfigMap, srcNS, dstNS string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: replicaMeta(src.Name, srcNS, dstNS),
		Data:       cloneStringMap(src.Data),
		BinaryData: cloneBytesMap(src.BinaryData),
		// Immutable is intentionally nil: an immutable copy could not be updated
		// when the source changes.
	}
}

func secretCopy(src *corev1.Secret, srcNS, dstNS string) *corev1.Secret {
	return &corev1.Secret{
		ObjectMeta: replicaMeta(src.Name, srcNS, dstNS),
		Type:       src.Type,
		Data:       cloneBytesMap(src.Data),
		// StringData is write-only (empty on read); Data carries the payload.
		// Immutable is intentionally nil for the same reason as ConfigMap.
	}
}

// upsertConfigMap creates want when missing and otherwise updates it only when
// its payload differs. It retries once when a concurrent creator wins the
// create/update race.
func upsertConfigMap(ctx context.Context, client kubernetes.Interface, dstNS string, want *corev1.ConfigMap) error {
	for attempt := 0; attempt < 2; attempt++ {
		cur, err := client.CoreV1().ConfigMaps(dstNS).Get(ctx, want.Name, metav1.GetOptions{})
		if k8serrors.IsNotFound(err) {
			_, cerr := client.CoreV1().ConfigMaps(dstNS).Create(ctx, want, metav1.CreateOptions{})
			switch {
			case cerr == nil:
				return nil
			case k8serrors.IsAlreadyExists(cerr):
				continue
			default:
				return fmt.Errorf("create configmap %s/%s: %w", dstNS, want.Name, cerr)
			}
		}
		if err != nil {
			return fmt.Errorf("get configmap %s/%s: %w", dstNS, want.Name, err)
		}
		if replicaLabelsCurrent(cur.Labels, want.Labels) &&
			reflect.DeepEqual(cur.Data, want.Data) && reflect.DeepEqual(cur.BinaryData, want.BinaryData) {
			return nil
		}
		next := want.DeepCopy()
		next.ResourceVersion = cur.ResourceVersion
		mergeMissingLabels(next.Labels, cur.Labels)
		if _, uerr := client.CoreV1().ConfigMaps(dstNS).Update(ctx, next, metav1.UpdateOptions{}); uerr != nil {
			if k8serrors.IsConflict(uerr) {
				continue
			}
			return fmt.Errorf("update configmap %s/%s: %w", dstNS, want.Name, uerr)
		}
		return nil
	}
	return fmt.Errorf("replicate configmap %s/%s: create/update race persisted", dstNS, want.Name)
}

// upsertSecret is upsertConfigMap for Secrets, comparing the type as well.
func upsertSecret(ctx context.Context, client kubernetes.Interface, dstNS string, want *corev1.Secret) error {
	for attempt := 0; attempt < 2; attempt++ {
		cur, err := client.CoreV1().Secrets(dstNS).Get(ctx, want.Name, metav1.GetOptions{})
		if k8serrors.IsNotFound(err) {
			_, cerr := client.CoreV1().Secrets(dstNS).Create(ctx, want, metav1.CreateOptions{})
			switch {
			case cerr == nil:
				return nil
			case k8serrors.IsAlreadyExists(cerr):
				continue
			default:
				return fmt.Errorf("create secret %s/%s: %w", dstNS, want.Name, cerr)
			}
		}
		if err != nil {
			return fmt.Errorf("get secret %s/%s: %w", dstNS, want.Name, err)
		}
		if replicaLabelsCurrent(cur.Labels, want.Labels) &&
			cur.Type == want.Type &&
			reflect.DeepEqual(cur.Data, want.Data) {
			return nil
		}
		next := want.DeepCopy()
		next.ResourceVersion = cur.ResourceVersion
		mergeMissingLabels(next.Labels, cur.Labels)
		if _, uerr := client.CoreV1().Secrets(dstNS).Update(ctx, next, metav1.UpdateOptions{}); uerr != nil {
			if k8serrors.IsConflict(uerr) {
				continue
			}
			return fmt.Errorf("update secret %s/%s: %w", dstNS, want.Name, uerr)
		}
		return nil
	}
	return fmt.Errorf("replicate secret %s/%s: create/update race persisted", dstNS, want.Name)
}

// replicaLabelsCurrent reports whether every desired replica label is already
// present with the expected value, so the no-op path does not leave a copy
// unlabelled (for example one created by an older emulator).
func replicaLabelsCurrent(cur, want map[string]string) bool {
	for k, v := range want {
		if cur[k] != v {
			return false
		}
	}
	return true
}

// mergeMissingLabels preserves labels another actor added to a copy (the
// desired replica labels win on conflict) so a re-sync does not churn them.
func mergeMissingLabels(dst, cur map[string]string) {
	for k, v := range cur {
		if _, ok := dst[k]; !ok {
			dst[k] = v
		}
	}
}

func cloneStringMap(in map[string]string) map[string]string {
	if in == nil {
		return nil
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func cloneBytesMap(in map[string][]byte) map[string][]byte {
	if in == nil {
		return nil
	}
	out := make(map[string][]byte, len(in))
	for k, v := range in {
		out[k] = append([]byte(nil), v...)
	}
	return out
}
