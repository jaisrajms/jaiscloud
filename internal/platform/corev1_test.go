package platform

import "testing"

// TestPlatformFragmentsCorev1CarriesOptional is the regression for the silently
// dropped `optional` field: a platform ConfigMap/Secret volume marked optional
// must reach the pod spec as optional, or a missing object blocks the pod.
func TestPlatformFragmentsCorev1CarriesOptional(t *testing.T) {
	optional := true
	cfg := &PlatformConfig{Volumes: []VolumeSpec{
		{
			Name:   "optional-cm",
			Source: VolumeSource{Kind: "configMap", ConfigMap: &ConfigMapSource{Name: "cm", Optional: &optional}},
			Mounts: []MountSpec{{MountPath: "/etc/cm"}},
		},
		{
			Name:   "optional-secret",
			Source: VolumeSource{Kind: "secret", Secret: &SecretSource{Name: "sec", Optional: &optional}},
			Mounts: []MountSpec{{MountPath: "/etc/sec"}},
		},
		{
			Name:   "required-cm",
			Source: VolumeSource{Kind: "configMap", ConfigMap: &ConfigMapSource{Name: "required"}},
			Mounts: []MountSpec{{MountPath: "/etc/required"}},
		},
	}}

	_, vols, _, _ := PlatformFragmentsCorev1(cfg)
	byName := make(map[string]int, len(vols))
	for i := range vols {
		byName[vols[i].Name] = i
	}

	cm := vols[byName["optional-cm"]].ConfigMap
	if cm == nil || cm.Optional == nil || !*cm.Optional {
		t.Errorf("optional ConfigMap volume lost optional=true: %+v", cm)
	}
	sec := vols[byName["optional-secret"]].Secret
	if sec == nil || sec.Optional == nil || !*sec.Optional {
		t.Errorf("optional Secret volume lost optional=true: %+v", sec)
	}
	if got := vols[byName["required-cm"]].ConfigMap; got == nil || got.Optional != nil {
		t.Errorf("required ConfigMap volume must keep optional unset: %+v", got)
	}
}
