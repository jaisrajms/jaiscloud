package platform

// ObjectRef identifies a ConfigMap or Secret by name, relative to the namespace
// the platform overlay's source objects live in. Kind is "configMap" or
// "secret", matching CASourceRef.Kind and VolumeSource.Kind.
type ObjectRef struct {
	Kind string
	Name string
}

// ReferencedObjects returns every ConfigMap and Secret the platform overlay's
// pod fragments refer to, deduplicated by (kind, name): the TLS CA sources and
// client certificate, the extra volumes of kind secret/configMap, and the
// secret/configMap elements of projected volumes.
//
// TLS sources are collected only when the overlay actually emits them
// (TLS.Enabled and at least one CA source, the same guard
// PlatformFragmentsCorev1 uses). The default CA source (jaiscloud-ca-cert) is
// always populated in PlatformConfig even with TLS off, so copying a CA the pod
// never mounts would just log a missing-source warning on every job.
func (cfg *PlatformConfig) ReferencedObjects() []ObjectRef {
	if cfg == nil {
		return nil
	}

	var refs []ObjectRef
	seen := make(map[ObjectRef]struct{})
	add := func(kind, name string) {
		if name == "" {
			return
		}
		ref := ObjectRef{Kind: kind, Name: name}
		if _, ok := seen[ref]; ok {
			return
		}
		seen[ref] = struct{}{}
		refs = append(refs, ref)
	}

	if cfg.TLS.Enabled && len(cfg.TLS.CASources) > 0 {
		for _, ca := range cfg.TLS.CASources {
			add(ca.Source.Kind, ca.Source.Name)
		}
		if cfg.TLS.ClientCert != nil {
			add(cfg.TLS.ClientCert.Source.Kind, cfg.TLS.ClientCert.Source.Name)
		}
	}

	for _, vs := range cfg.Volumes {
		src := vs.Source
		switch src.Kind {
		case "configMap":
			if src.ConfigMap != nil {
				add("configMap", src.ConfigMap.Name)
			}
		case "secret":
			if src.Secret != nil {
				add("secret", src.Secret.Name)
			}
		case "projected":
			if src.Projected == nil {
				continue
			}
			for _, el := range src.Projected.Sources {
				if el.ConfigMap != nil {
					add("configMap", el.ConfigMap.Name)
				}
				if el.Secret != nil {
					add("secret", el.Secret.Name)
				}
			}
		}
	}

	return refs
}
