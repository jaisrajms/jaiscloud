package iamauth

import (
	"context"
	"strings"

	kmspb "cloud.google.com/go/kms/apiv1/kmspb"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"jaiscloud/internal/gcp/resource"
	"jaiscloud/internal/model"
)

func newKMSAdapter() Adapter {
	t := NewTableAdapter("kms", kmsRESTOperations())
	kmsWithGRPC(t)
	return t
}

// ─── KMS resource helpers ────────────────────────────────────────────────────

type kmsResolved struct {
	resource    Resource
	project     string
	policyType  string
	policyID    string
	resourceTyp string
	fullName    string
	ok          bool
}

func parseKMSResource(name, defaultProject string) kmsResolved {
	full := strings.TrimPrefix(strings.TrimSpace(name), "/")
	if full == "" {
		return kmsResolved{}
	}
	project := defaultProject
	if strings.HasPrefix(full, "projects/") {
		parts := strings.Split(full, "/")
		if len(parts) >= 2 {
			project = parts[1]
		}
	} else {
		full = resource.ProjectPrefix + project + "/" + full
	}
	// Version-scoped names resolve to the owning crypto key.
	if i := strings.Index(full, "/cryptoKeyVersions/"); i > 0 {
		full = full[:i]
	}
	parts := strings.Split(full, "/")
	locIdx := -1
	for i, p := range parts {
		if p == "locations" && i+1 < len(parts) {
			locIdx = i
			break
		}
	}
	if locIdx < 0 || locIdx+1 >= len(parts) {
		// Project/location-level resource.
		return kmsResolved{
			resource:    ProjectResource("kms", project),
			project:     project,
			resourceTyp: "project",
			fullName:    full,
			policyType:  ProjectPolicyType,
			policyID:    project,
			ok:          true,
		}
	}
	loc := parts[locIdx+1]
	if locIdx+2 >= len(parts) {
		return kmsResolved{resource: ProjectResource("kms", project), project: project, resourceTyp: "project", fullName: full, ok: true}
	}
	if parts[locIdx+2] == "keyRings" && locIdx+3 < len(parts) {
		kr := parts[locIdx+3]
		keyringFull := strings.Join(parts[:locIdx+4], "/")
		if locIdx+4 < len(parts) && parts[locIdx+4] == "cryptoKeys" && locIdx+5 < len(parts) {
			key := parts[locIdx+5]
			keyFull := strings.Join(parts[:locIdx+6], "/")
			return kmsResolved{
				resource:    PolicyResource("kms", "cryptoKey", keyFull, project, PolicyTypeCryptoKey, loc+"/"+kr+"/"+key),
				project:     project,
				policyType:  PolicyTypeCryptoKey,
				policyID:    loc + "/" + kr + "/" + key,
				resourceTyp: "cryptoKey",
				fullName:    keyFull,
				ok:          true,
			}
		}
		if locIdx+4 < len(parts) && parts[locIdx+4] == "importJobs" && locIdx+5 < len(parts) {
			job := parts[locIdx+5]
			jobFull := strings.Join(parts[:locIdx+6], "/")
			return kmsResolved{
				resource:    PolicyResource("kms", "importJob", jobFull, project, PolicyTypeImportJob, loc+"/"+kr+"/"+job),
				project:     project,
				policyType:  PolicyTypeImportJob,
				policyID:    loc + "/" + kr + "/" + job,
				resourceTyp: "importJob",
				fullName:    jobFull,
				ok:          true,
			}
		}
		return kmsResolved{
			resource:    PolicyResource("kms", "keyRing", keyringFull, project, PolicyTypeKeyRing, loc+"/"+kr),
			project:     project,
			policyType:  PolicyTypeKeyRing,
			policyID:    loc + "/" + kr,
			resourceTyp: "keyRing",
			fullName:    keyringFull,
			ok:          true,
		}
	}
	// Location-scoped (including generateRandomBytes).
	return kmsResolved{
		resource:    ProjectResource("kms", project),
		project:     project,
		resourceTyp: "project",
		fullName:    strings.Join(parts[:locIdx+2], "/"),
		ok:          true,
	}
}

func kmsRESTResolved(nr *model.NormalizedRequest, action string, env *AdapterEnv) (kmsResolved, error) {
	project := ProjectOf(nr, env)
	name := StringParam(nr, "name")
	if name == "" {
		if body := BodyMap(nr); body != nil {
			name, _ = body["name"].(string)
		}
	}
	if name == "" {
		loc := StringParam(nr, "location")
		switch action {
		case "GenerateRandomBytes":
			name = "locations/" + loc
		case "KeyRingCreate", "KeyRingList":
			name = "locations/" + loc
		case "CryptoKeyCreate", "ImportJobCreate", "CryptoKeyList", "ImportJobList":
			if kr := StringParam(nr, "keyRing"); kr != "" {
				name = "locations/" + loc + "/keyRings/" + kr
			} else {
				name = "locations/" + loc
			}
		}
	}
	res := parseKMSResource(name, project)
	if !res.ok {
		return kmsResolved{}, evalErr("invalid KMS resource name", nil)
	}
	return res, nil
}

func kmsRESTOp(perm string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		_ = ctx
		r, err := kmsRESTResolved(nr, nr.Action, env)
		if err != nil {
			return Resource{}, err
		}
		return r.resource, nil
	}
}

func kmsRESTOpineOp(action, perm string) func(context.Context, *AdapterEnv, *model.NormalizedRequest) (Resource, error) {
	return func(ctx context.Context, env *AdapterEnv, nr *model.NormalizedRequest) (Resource, error) {
		r, err := kmsRESTResolved(nr, action, env)
		if err != nil {
			return Resource{}, err
		}
		return r.resource, nil
	}
}

func kmsRESTOperations() map[string]TableSpec {
	ops := map[string]struct {
		perm string
		typ  string
	}{
		"KeyRingCreate":                     {"cloudkms.keyRings.create", "project"},
		"KeyRingList":                       {"cloudkms.keyRings.list", "project"},
		"KeyRingGet":                        {"cloudkms.keyRings.get", "keyRing"},
		"KeyRingDelete":                     {"cloudkms.keyRings.delete", "keyRing"},
		"KeyRingGetIamPolicy":               {"cloudkms.keyRings.getIamPolicy", "keyRing"},
		"KeyRingSetIamPolicy":               {"cloudkms.keyRings.setIamPolicy", "keyRing"},
		"KeyRingTestIamPermissions":         {"cloudkms.keyRings.testIamPermissions", "keyRing"},
		"CryptoKeyCreate":                   {"cloudkms.cryptoKeys.create", "keyRing"},
		"CryptoKeyList":                     {"cloudkms.cryptoKeys.list", "keyRing"},
		"CryptoKeyGet":                      {"cloudkms.cryptoKeys.get", "cryptoKey"},
		"CryptoKeyUpdate":                   {"cloudkms.cryptoKeys.update", "cryptoKey"},
		"CryptoKeyDelete":                   {"cloudkms.cryptoKeys.delete", "cryptoKey"},
		"CryptoKeyUpdatePrimaryVersion":     {"cloudkms.cryptoKeys.update", "cryptoKey"},
		"CryptoKeyGetIamPolicy":             {"cloudkms.cryptoKeys.getIamPolicy", "cryptoKey"},
		"CryptoKeySetIamPolicy":             {"cloudkms.cryptoKeys.setIamPolicy", "cryptoKey"},
		"CryptoKeyTestIamPermissions":       {"cloudkms.cryptoKeys.testIamPermissions", "cryptoKey"},
		"CryptoKeyEncrypt":                  {"cloudkms.cryptoKeyVersions.useToEncrypt", "cryptoKey"},
		"CryptoKeyDecrypt":                  {"cloudkms.cryptoKeyVersions.useToDecrypt", "cryptoKey"},
		"CryptoKeyVersionCreate":            {"cloudkms.cryptoKeyVersions.create", "cryptoKey"},
		"CryptoKeyVersionList":              {"cloudkms.cryptoKeyVersions.list", "cryptoKey"},
		"CryptoKeyVersionGet":               {"cloudkms.cryptoKeyVersions.get", "cryptoKey"},
		"CryptoKeyVersionUpdate":            {"cloudkms.cryptoKeyVersions.update", "cryptoKey"},
		"CryptoKeyVersionDestroy":           {"cloudkms.cryptoKeyVersions.destroy", "cryptoKey"},
		"CryptoKeyVersionRestore":           {"cloudkms.cryptoKeyVersions.restore", "cryptoKey"},
		"CryptoKeyVersionDelete":            {"cloudkms.cryptoKeyVersions.delete", "cryptoKey"},
		"CryptoKeyVersionAsymmetricSign":    {"cloudkms.cryptoKeyVersions.useToSign", "cryptoKey"},
		"CryptoKeyVersionAsymmetricDecrypt": {"cloudkms.cryptoKeyVersions.useToDecrypt", "cryptoKey"},
		"CryptoKeyVersionMacSign":           {"cloudkms.cryptoKeyVersions.useToMac", "cryptoKey"},
		"CryptoKeyVersionMacVerify":         {"cloudkms.cryptoKeyVersions.useToVerify", "cryptoKey"},
		"CryptoKeyVersionRawEncrypt":        {"cloudkms.cryptoKeyVersions.useToRawEncrypt", "cryptoKey"},
		"CryptoKeyVersionRawDecrypt":        {"cloudkms.cryptoKeyVersions.useToRawDecrypt", "cryptoKey"},
		"CryptoKeyVersionGetPublicKey":      {"cloudkms.cryptoKeyVersions.viewPublicKey", "cryptoKey"},
		"CryptoKeyVersionImport":            {"cloudkms.cryptoKeyVersions.import", "cryptoKey"},
		"CryptoKeyVersionImportTrusted":     {"cloudkms.cryptoKeyVersions.import", "cryptoKey"},
		"CryptoKeyVersionExportTrusted":     {"cloudkms.cryptoKeyVersions.export", "cryptoKey"},
		"CryptoKeyVersionDecapsulate":       {"cloudkms.cryptoKeyVersions.useToDecrypt", "cryptoKey"},
		"ImportJobCreate":                   {"cloudkms.importJobs.create", "keyRing"},
		"ImportJobGet":                      {"cloudkms.importJobs.get", "importJob"},
		"ImportJobList":                     {"cloudkms.importJobs.list", "keyRing"},
		"ImportJobGetIamPolicy":             {"cloudkms.importJobs.getIamPolicy", "importJob"},
		"ImportJobSetIamPolicy":             {"cloudkms.importJobs.setIamPolicy", "importJob"},
		"ImportJobTestIamPermissions":       {"cloudkms.importJobs.testIamPermissions", "importJob"},
		"GenerateRandomBytes":               {"cloudkms.locations.generateRandomBytes", "project"},
	}
	out := make(map[string]TableSpec, len(ops))
	for action, spec := range ops {
		op := Operation{Permissions: []string{spec.perm}, ResourceType: spec.typ}
		if strings.HasSuffix(action, "TestIamPermissions") {
			op.FilterPermissions = true
		}
		a := action
		out[action] = TableSpec{
			Operation: op,
			Resource:  kmsRESTOpineOp(a, spec.perm),
		}
	}
	return out
}

func protoFieldDescriptor(md protoreflect.MessageDescriptor, field string) protoreflect.FieldDescriptor {
	for _, candidate := range []string{field, lowerFirst(field), snakeField(field)} {
		if fd := md.Fields().ByName(protoreflect.Name(candidate)); fd != nil {
			return fd
		}
	}
	return nil
}

func lowerFirst(s string) string {
	if s == "" {
		return s
	}
	return strings.ToLower(s[:1]) + s[1:]
}

func snakeField(s string) string {
	var b strings.Builder
	for i, r := range s {
		if r >= 'A' && r <= 'Z' {
			if i > 0 {
				b.WriteByte('_')
			}
			b.WriteRune(r + ('a' - 'A'))
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}

func protoString(req any, field string) string {
	pm, ok := req.(proto.Message)
	if !ok || pm == nil {
		return ""
	}
	m := pm.ProtoReflect()
	fd := protoFieldDescriptor(m.Descriptor(), field)
	if fd == nil || fd.Kind() != protoreflect.StringKind {
		return ""
	}
	return m.Get(fd).String()
}

func protoNestedString(req any, field, nested string) string {
	pm, ok := req.(proto.Message)
	if !ok || pm == nil {
		return ""
	}
	m := pm.ProtoReflect()
	fd := protoFieldDescriptor(m.Descriptor(), field)
	if fd == nil || fd.Kind() != protoreflect.MessageKind {
		return ""
	}
	if !m.Has(fd) {
		return ""
	}
	nm := m.Get(fd).Message()
	nfd := protoFieldDescriptor(nm.Descriptor(), nested)
	if nfd == nil || nfd.Kind() != protoreflect.StringKind {
		return ""
	}
	return nm.Get(nfd).String()
}

func kmsGRPCResolve(env *AdapterEnv, name string) (kmsResolved, error) {
	project := ""
	if env != nil {
		project = env.DefaultProject
	}
	r := parseKMSResource(name, project)
	if !r.ok {
		return kmsResolved{}, evalErr("invalid KMS gRPC resource name", nil)
	}
	return r, nil
}

func kmsGRPCNameOf(req any) string {
	for _, f := range []string{"Name", "Parent"} {
		if s := protoString(req, f); s != "" {
			return s
		}
	}
	for _, pair := range [][2]string{{"CryptoKey", "Name"}, {"CryptoKeyVersion", "Name"}, {"ImportJob", "Name"}, {"KeyRing", "Name"}} {
		if s := protoNestedString(req, pair[0], pair[1]); s != "" {
			return s
		}
	}
	return ""
}

func kmsGRPCChecks(perm, reqField string) func(context.Context, *AdapterEnv, any) ([]Check, error) {
	return func(ctx context.Context, env *AdapterEnv, req any) ([]Check, error) {
		name := protoString(req, reqField)
		if name == "" {
			name = kmsGRPCNameOf(req)
		}
		r, err := kmsGRPCResolve(env, name)
		if err != nil {
			return nil, err
		}
		return []Check{{Permission: perm, Resource: r.resource}}, nil
	}
}

func kmsWithGRPC(a *TableAdapter) {
	methods := map[string]GRPCSpec{}
	add := func(method, perm, field string) {
		methods[method] = GRPCSpec{
			Operation: Operation{Service: "kms", Permissions: []string{perm}, ResourceType: "kms"},
			Resolve:   kmsGRPCChecks(perm, field),
		}
	}
	add(kmspb.KeyManagementService_ListKeyRings_FullMethodName, "cloudkms.keyRings.list", "Parent")
	add(kmspb.KeyManagementService_CreateKeyRing_FullMethodName, "cloudkms.keyRings.create", "Parent")
	add(kmspb.KeyManagementService_GetKeyRing_FullMethodName, "cloudkms.keyRings.get", "Name")
	add(kmspb.KeyManagementService_ListCryptoKeys_FullMethodName, "cloudkms.cryptoKeys.list", "Parent")
	add(kmspb.KeyManagementService_CreateCryptoKey_FullMethodName, "cloudkms.cryptoKeys.create", "Parent")
	add(kmspb.KeyManagementService_GetCryptoKey_FullMethodName, "cloudkms.cryptoKeys.get", "Name")
	add(kmspb.KeyManagementService_UpdateCryptoKey_FullMethodName, "cloudkms.cryptoKeys.update", "CryptoKey")
	add(kmspb.KeyManagementService_DeleteCryptoKey_FullMethodName, "cloudkms.cryptoKeys.delete", "Name")
	add(kmspb.KeyManagementService_UpdateCryptoKeyPrimaryVersion_FullMethodName, "cloudkms.cryptoKeys.update", "Name")
	add(kmspb.KeyManagementService_ListCryptoKeyVersions_FullMethodName, "cloudkms.cryptoKeyVersions.list", "Parent")
	add(kmspb.KeyManagementService_CreateCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.create", "Parent")
	add(kmspb.KeyManagementService_GetCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.get", "Name")
	add(kmspb.KeyManagementService_UpdateCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.update", "CryptoKeyVersion")
	add(kmspb.KeyManagementService_DestroyCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.destroy", "Name")
	add(kmspb.KeyManagementService_RestoreCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.restore", "Name")
	add(kmspb.KeyManagementService_DeleteCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.delete", "Name")
	add(kmspb.KeyManagementService_Encrypt_FullMethodName, "cloudkms.cryptoKeyVersions.useToEncrypt", "Name")
	add(kmspb.KeyManagementService_Decrypt_FullMethodName, "cloudkms.cryptoKeyVersions.useToDecrypt", "Name")
	add(kmspb.KeyManagementService_RawEncrypt_FullMethodName, "cloudkms.cryptoKeyVersions.useToRawEncrypt", "Name")
	add(kmspb.KeyManagementService_RawDecrypt_FullMethodName, "cloudkms.cryptoKeyVersions.useToRawDecrypt", "Name")
	add(kmspb.KeyManagementService_AsymmetricSign_FullMethodName, "cloudkms.cryptoKeyVersions.useToSign", "Name")
	add(kmspb.KeyManagementService_AsymmetricDecrypt_FullMethodName, "cloudkms.cryptoKeyVersions.useToDecrypt", "Name")
	add(kmspb.KeyManagementService_MacSign_FullMethodName, "cloudkms.cryptoKeyVersions.useToMac", "Name")
	add(kmspb.KeyManagementService_MacVerify_FullMethodName, "cloudkms.cryptoKeyVersions.useToVerify", "Name")
	add(kmspb.KeyManagementService_Decapsulate_FullMethodName, "cloudkms.cryptoKeyVersions.useToDecrypt", "Name")
	add(kmspb.KeyManagementService_GetPublicKey_FullMethodName, "cloudkms.cryptoKeyVersions.viewPublicKey", "Name")
	add(kmspb.KeyManagementService_ImportCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.import", "Parent")
	add(kmspb.KeyManagementService_ImportTrustedKeyWrappedCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.import", "Parent")
	add(kmspb.KeyManagementService_ExportTrustedKeyWrappedCryptoKeyVersion_FullMethodName, "cloudkms.cryptoKeyVersions.export", "Name")
	add(kmspb.KeyManagementService_ListImportJobs_FullMethodName, "cloudkms.importJobs.list", "Parent")
	add(kmspb.KeyManagementService_CreateImportJob_FullMethodName, "cloudkms.importJobs.create", "Parent")
	add(kmspb.KeyManagementService_GetImportJob_FullMethodName, "cloudkms.importJobs.get", "Name")
	add(kmspb.KeyManagementService_GenerateRandomBytes_FullMethodName, "cloudkms.locations.generateRandomBytes", "Location")
	add(kmspb.KeyManagementService_GetRetiredResource_FullMethodName, "cloudkms.cryptoKeys.get", "Name")
	add(kmspb.KeyManagementService_ListRetiredResources_FullMethodName, "cloudkms.cryptoKeys.list", "Parent")
	a.WithGRPC(methods)
}

var _ = kmspb.KeyManagementService_GetRetiredResource_FullMethodName

func protoStringSliceField(req any, field string) []string {
	pm, ok := req.(proto.Message)
	if !ok || pm == nil {
		return nil
	}
	m := pm.ProtoReflect()
	fd := protoFieldDescriptor(m.Descriptor(), field)
	if fd == nil || !fd.IsList() || fd.Kind() != protoreflect.StringKind {
		return nil
	}
	list := m.Get(fd).List()
	out := make([]string, 0, list.Len())
	for i := 0; i < list.Len(); i++ {
		out = append(out, list.Get(i).String())
	}
	return out
}
