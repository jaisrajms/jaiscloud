package platform

import (
	"reflect"
	"testing"
)

func TestReferencedObjectsNilConfig(t *testing.T) {
	var cfg *PlatformConfig
	if got := cfg.ReferencedObjects(); got != nil {
		t.Fatalf("nil config: got %v, want nil", got)
	}
}

func TestReferencedObjectsCollectsTLSAndVolumes(t *testing.T) {
	optional := true
	cfg := &PlatformConfig{
		TLS: TLSConfig{
			Enabled: true,
			CASources: []CASource{
				{Name: "ca", Source: CASourceRef{Kind: "configMap", Name: "jaiscloud-ca-cert", Key: "ca.crt"}},
				{Name: "ca2", Source: CASourceRef{Kind: "secret", Name: "ca-secret", Key: "ca.crt"}},
			},
			ClientCert: &CASource{
				Name:   "client",
				Source: CASourceRef{Kind: "secret", Name: "client-cert", Key: "tls.p12"},
			},
		},
		Volumes: []VolumeSpec{
			{Name: "creds", Source: VolumeSource{Kind: "secret", Secret: &SecretSource{Name: "db-creds", Optional: &optional}}},
			{Name: "conf", Source: VolumeSource{Kind: "configMap", ConfigMap: &ConfigMapSource{Name: "app-conf"}}},
			{
				Name: "projected",
				Source: VolumeSource{Kind: "projected", Projected: &ProjectedSource{Sources: []ProjectionElement{
					{ConfigMap: &ConfigMapSource{Name: "proj-cm"}},
					{Secret: &ConfigMapSource{Name: "proj-secret"}},
					{ServiceAccountToken: &SATokenProjection{Audience: "aud", Path: "token"}},
				}}},
			},
			{Name: "scratch", Source: VolumeSource{Kind: "emptyDir", EmptyDir: &EmptyDirSource{}}},
		},
	}

	want := []ObjectRef{
		{Kind: "configMap", Name: "jaiscloud-ca-cert"},
		{Kind: "secret", Name: "ca-secret"},
		{Kind: "secret", Name: "client-cert"},
		{Kind: "secret", Name: "db-creds"},
		{Kind: "configMap", Name: "app-conf"},
		{Kind: "configMap", Name: "proj-cm"},
		{Kind: "secret", Name: "proj-secret"},
	}
	if got := cfg.ReferencedObjects(); !reflect.DeepEqual(got, want) {
		t.Fatalf("ReferencedObjects:\n got %v\nwant %v", got, want)
	}
}

func TestReferencedObjectsSkipsTLSWhenDisabled(t *testing.T) {
	cfg := &PlatformConfig{
		TLS: TLSConfig{
			Enabled: false,
			// The default CA source is always populated; with TLS off the pod
			// never mounts it, so it must not be copied.
			CASources: []CASource{
				{Name: "ca", Source: CASourceRef{Kind: "configMap", Name: "jaiscloud-ca-cert", Key: "ca.crt"}},
			},
		},
	}
	if got := cfg.ReferencedObjects(); len(got) != 0 {
		t.Fatalf("TLS disabled: got %v, want no refs", got)
	}
}

func TestReferencedObjectsSkipsTLSWithNoCASources(t *testing.T) {
	// PlatformFragmentsCorev1 emits neither the CA sources nor the client cert
	// when there is no CA source, so neither should be copied.
	cfg := &PlatformConfig{TLS: TLSConfig{
		Enabled:    true,
		ClientCert: &CASource{Name: "client", Source: CASourceRef{Kind: "secret", Name: "client-cert", Key: "tls.p12"}},
	}}
	if got := cfg.ReferencedObjects(); len(got) != 0 {
		t.Fatalf("no CA sources: got %v, want no TLS refs", got)
	}
}

func TestReferencedObjectsDeduplicates(t *testing.T) {
	cfg := &PlatformConfig{
		TLS: TLSConfig{
			Enabled: true,
			CASources: []CASource{
				{Name: "ca", Source: CASourceRef{Kind: "configMap", Name: "shared", Key: "ca.crt"}},
			},
		},
		Volumes: []VolumeSpec{
			{Name: "same", Source: VolumeSource{Kind: "configMap", ConfigMap: &ConfigMapSource{Name: "shared"}}},
			{Name: "empty", Source: VolumeSource{Kind: "configMap", ConfigMap: &ConfigMapSource{Name: ""}}},
		},
	}
	want := []ObjectRef{{Kind: "configMap", Name: "shared"}}
	if got := cfg.ReferencedObjects(); !reflect.DeepEqual(got, want) {
		t.Fatalf("dedup: got %v, want %v", got, want)
	}
}

func TestReferencedObjectsIgnoresMismatchedVolumePointers(t *testing.T) {
	// A kind without its typed pointer must not panic or produce an empty ref.
	cfg := &PlatformConfig{Volumes: []VolumeSpec{
		{Name: "bad-secret", Source: VolumeSource{Kind: "secret"}},
		{Name: "bad-cm", Source: VolumeSource{Kind: "configMap"}},
		{Name: "bad-projected", Source: VolumeSource{Kind: "projected"}},
	}}
	if got := cfg.ReferencedObjects(); len(got) != 0 {
		t.Fatalf("got %v, want no refs", got)
	}
}
