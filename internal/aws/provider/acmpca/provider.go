// Package acmpca implements the AWS Certificate Manager Private Certificate
// Authority API (acm-pca, target prefix ACMPrivateCA) as a metadata-only
// service. Certificates and CSRs are generated with throwaway keys; no real
// trust chain is created.
package acmpca

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"math/big"
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"

	"jaiscloud/internal/aws/arn"
	authzpolicy "jaiscloud/internal/aws/authz/policy"
	"jaiscloud/internal/clock"
	"jaiscloud/internal/model"
	"jaiscloud/internal/provider"
	"jaiscloud/internal/store"
)

const (
	rtCA          = "acmpca_ca"
	rtCertificate = "acmpca_certificate"
)

const (
	statusPending = "PENDING_CERTIFICATE"
	statusActive  = "ACTIVE"
	statusDeleted = "DELETED"
)

type Provider struct {
	resources store.ResourceStore
}

func New(resources store.ResourceStore) *Provider {
	return &Provider{resources: resources}
}

func (p *Provider) Routes() map[string]provider.HandlerFunc {
	return map[string]provider.HandlerFunc{
		"ACMPrivateCA.CreateCertificateAuthority":            p.CreateCertificateAuthority,
		"ACMPrivateCA.DescribeCertificateAuthority":          p.DescribeCertificateAuthority,
		"ACMPrivateCA.ListCertificateAuthorities":            p.ListCertificateAuthorities,
		"ACMPrivateCA.UpdateCertificateAuthority":            p.UpdateCertificateAuthority,
		"ACMPrivateCA.DeleteCertificateAuthority":            p.DeleteCertificateAuthority,
		"ACMPrivateCA.RestoreCertificateAuthority":           p.RestoreCertificateAuthority,
		"ACMPrivateCA.GetCertificateAuthorityCsr":            p.GetCertificateAuthorityCsr,
		"ACMPrivateCA.GetCertificateAuthorityCertificate":    p.GetCertificateAuthorityCertificate,
		"ACMPrivateCA.ImportCertificateAuthorityCertificate": p.ImportCertificateAuthorityCertificate,
		"ACMPrivateCA.IssueCertificate":                      p.IssueCertificate,
		"ACMPrivateCA.GetCertificate":                        p.GetCertificate,
		"ACMPrivateCA.RevokeCertificate":                     p.RevokeCertificate,
		"ACMPrivateCA.TagCertificateAuthority":               p.TagCertificateAuthority,
		"ACMPrivateCA.UntagCertificateAuthority":             p.UntagCertificateAuthority,
		"ACMPrivateCA.ListTags":                              p.ListTags,
		"ACMPrivateCA.PutPolicy":                             p.PutPolicy,
		"ACMPrivateCA.GetPolicy":                             p.GetPolicy,
		"ACMPrivateCA.DeletePolicy":                          p.DeletePolicy,
	}
}

type caData struct {
	ARN                        string            `json:"Arn"`
	Status                     string            `json:"Status"`
	PreviousStatus             string            `json:"PreviousStatus,omitempty"`
	Type                       string            `json:"Type"`
	Configuration              map[string]any    `json:"CertificateAuthorityConfiguration,omitempty"`
	RevocationConfiguration    map[string]any    `json:"RevocationConfiguration,omitempty"`
	KeyStorageSecurityStandard string            `json:"KeyStorageSecurityStandard,omitempty"`
	UsageMode                  string            `json:"UsageMode,omitempty"`
	Serial                     string            `json:"Serial"`
	CreatedAt                  time.Time         `json:"CreatedAt"`
	UpdatedAt                  time.Time         `json:"UpdatedAt"`
	NotBefore                  time.Time         `json:"NotBefore"`
	NotAfter                   time.Time         `json:"NotAfter"`
	RestorableUntil            time.Time         `json:"RestorableUntil,omitempty"`
	CSR                        string            `json:"Csr,omitempty"`
	Certificate                string            `json:"Certificate,omitempty"`
	CertificateChain           string            `json:"CertificateChain,omitempty"`
	Policy                     string            `json:"Policy,omitempty"`
	Tags                       map[string]string `json:"Tags,omitempty"`
}

type certificateData struct {
	ARN         string    `json:"CertificateArn"`
	CAARN       string    `json:"CertificateAuthorityArn"`
	Certificate string    `json:"Certificate"`
	Chain       string    `json:"CertificateChain,omitempty"`
	Status      string    `json:"Status"`
	CreatedAt   time.Time `json:"CreatedAt"`
}

func str(params map[string]any, key string) string {
	v, _ := params[key].(string)
	return v
}

func caErr(code, msg string, status int) error {
	return model.NewProviderError(code, msg, status)
}

func notFound(msg string) error {
	return caErr("ResourceNotFoundException", msg, http.StatusBadRequest)
}

func caARN(region, account, id string) string {
	return arn.ResourceID(region, account)("acmpca-certificate-authority", id)
}

func certARN(caARN, id string) string {
	return caARN + "/certificate/" + id
}

func (p *Provider) saveCA(ctx context.Context, nr *model.NormalizedRequest, ca caData) error {
	data, _ := json.Marshal(ca)
	id := ca.ARN[strings.LastIndex(ca.ARN, "/")+1:]
	return p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtCA, ID: id, Data: data})
}

func (p *Provider) loadCA(ctx context.Context, nr *model.NormalizedRequest, arnStr string) (caData, error) {
	if arnStr == "" {
		return caData{}, caErr("InvalidArnException", "CertificateAuthorityArn is required", http.StatusBadRequest)
	}
	// The field is an ARN, not an ID: AWS rejects anything that is not a
	// certificate-authority ARN for this account and region.
	parsed, err := arn.Parse(arnStr)
	if err != nil || parsed.Service != "acm-pca" ||
		!strings.HasPrefix(parsed.Resource, "certificate-authority/") {
		return caData{}, caErr("InvalidArnException", "Invalid certificate authority ARN: "+arnStr, http.StatusBadRequest)
	}
	if parsed.AccountID != "" && parsed.AccountID != nr.AccountID {
		return caData{}, caErr("InvalidArnException", "Invalid certificate authority ARN: "+arnStr, http.StatusBadRequest)
	}
	if parsed.Region != "" && parsed.Region != nr.Region {
		return caData{}, caErr("InvalidArnException", "Invalid certificate authority ARN: "+arnStr, http.StatusBadRequest)
	}
	id := parsed.Resource[strings.LastIndex(parsed.Resource, "/")+1:]
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtCA, id)
	if err != nil {
		return caData{}, notFound("The certificate authority " + arnStr + " does not exist")
	}
	var ca caData
	if json.Unmarshal(e.Data, &ca) != nil {
		return caData{}, notFound("The certificate authority " + arnStr + " does not exist")
	}
	return ca, nil
}

func tagMap(v any) map[string]string {
	out := map[string]string{}
	switch tags := v.(type) {
	case []any:
		for _, item := range tags {
			if m, ok := item.(map[string]any); ok {
				k, _ := m["Key"].(string)
				if k == "" {
					k, _ = m["key"].(string)
				}
				if k != "" {
					val, _ := m["Value"].(string)
					if val == "" {
						val, _ = m["value"].(string)
					}
					out[k] = val
				}
			}
		}
	case map[string]any:
		for k, val := range tags {
			out[k] = fmt.Sprint(val)
		}
	}
	return out
}

func tagsWire(tags map[string]string) []map[string]any {
	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := make([]map[string]any, 0, len(keys))
	for _, k := range keys {
		out = append(out, map[string]any{"Key": k, "Value": tags[k]})
	}
	return out
}

func nameFromSubject(subject map[string]any) pkix.Name {
	get := func(key string) string {
		v, _ := subject[key].(string)
		return v
	}
	name := pkix.Name{CommonName: get("CommonName")}
	if v := get("Organization"); v != "" {
		name.Organization = []string{v}
	}
	if v := get("OrganizationalUnit"); v != "" {
		name.OrganizationalUnit = []string{v}
	}
	if v := get("Country"); v != "" {
		name.Country = []string{v}
	}
	if v := get("State"); v != "" {
		name.Province = []string{v}
	}
	if v := get("Locality"); v != "" {
		name.Locality = []string{v}
	}
	if name.CommonName == "" {
		name.CommonName = "JaisCloud Private CA"
	}
	return name
}

// generateCSR creates a CSR and a self-signed placeholder CA certificate with a
// throwaway key. The caller keeps only the PEM encodings.
func generateCSR(subject map[string]any) (csrB64, certB64, serial string, notBefore, notAfter time.Time, err error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return "", "", "", time.Time{}, time.Time{}, err
	}
	name := nameFromSubject(subject)
	now := clock.Now()
	notBefore, notAfter = now, now.AddDate(10, 0, 0)

	csrDER, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{Subject: name}, key)
	if err != nil {
		return "", "", "", time.Time{}, time.Time{}, err
	}
	csrPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE REQUEST", Bytes: csrDER})

	serialNum, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		return "", "", "", time.Time{}, time.Time{}, err
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serialNum,
		Subject:               name,
		NotBefore:             notBefore,
		NotAfter:              notAfter,
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign | x509.KeyUsageDigitalSignature,
	}
	certDER, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return "", "", "", time.Time{}, time.Time{}, err
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	return base64.StdEncoding.EncodeToString(csrPEM),
		base64.StdEncoding.EncodeToString(certPEM),
		strings.ToUpper(hex.EncodeToString(serialNum.Bytes())),
		notBefore, notAfter, nil
}

func decodePEM(b64 string) []byte {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return []byte(b64)
	}
	return raw
}

func (p *Provider) CreateCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	config, _ := nr.Params["CertificateAuthorityConfiguration"].(map[string]any)
	subject, _ := config["Subject"].(map[string]any)
	csr, cert, serial, notBefore, notAfter, err := generateCSR(subject)
	if err != nil {
		return nil, caErr("InvalidArgsException", "could not generate CA key material: "+err.Error(), http.StatusBadRequest)
	}
	id := uuid.NewString()
	now := clock.Now()
	revocation, _ := nr.Params["RevocationConfiguration"].(map[string]any)
	ca := caData{
		ARN:                        caARN(nr.Region, nr.AccountID, id),
		Status:                     statusPending,
		Type:                       str(nr.Params, "CertificateAuthorityType"),
		Configuration:              config,
		RevocationConfiguration:    revocation,
		KeyStorageSecurityStandard: str(nr.Params, "KeyStorageSecurityStandard"),
		UsageMode:                  str(nr.Params, "UsageMode"),
		Serial:                     serial,
		CreatedAt:                  now,
		UpdatedAt:                  now,
		NotBefore:                  notBefore,
		NotAfter:                   notAfter,
		CSR:                        csr,
		Certificate:                cert,
		Tags:                       tagMap(nr.Params["Tags"]),
	}
	if ca.Type == "" {
		ca.Type = "ROOT"
	}
	if ca.UsageMode == "" {
		ca.UsageMode = "GENERAL_PURPOSE"
	}
	if ca.KeyStorageSecurityStandard == "" {
		ca.KeyStorageSecurityStandard = "FIPS_140_2_LEVEL_3_OR_HIGHER"
	}
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"CertificateAuthorityArn": ca.ARN}), nil
}

func caWire(ca caData) map[string]any {
	out := map[string]any{
		"Arn":                               ca.ARN,
		"CreatedAt":                         ca.CreatedAt.Unix(),
		"LastStateChangeAt":                 ca.UpdatedAt.Unix(),
		"Type":                              ca.Type,
		"Serial":                            ca.Serial,
		"Status":                            ca.Status,
		"NotBefore":                         ca.NotBefore.Unix(),
		"NotAfter":                          ca.NotAfter.Unix(),
		"CertificateAuthorityConfiguration": ca.Configuration,
		"KeyStorageSecurityStandard":        ca.KeyStorageSecurityStandard,
		"UsageMode":                         ca.UsageMode,
	}
	if ca.RevocationConfiguration != nil {
		out["RevocationConfiguration"] = ca.RevocationConfiguration
	}
	if !ca.RestorableUntil.IsZero() {
		out["RestorableUntil"] = ca.RestorableUntil.Unix()
	}
	return out
}

func (p *Provider) DescribeCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"CertificateAuthority": caWire(ca)}), nil
}

func (p *Provider) ListCertificateAuthorities(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	entries, err := p.resources.List(ctx, nr.AccountID, nr.Region, rtCA, "")
	if err != nil {
		return nil, err
	}
	cas := make([]map[string]any, 0, len(entries))
	for _, e := range entries {
		var ca caData
		if json.Unmarshal(e.Data, &ca) == nil {
			cas = append(cas, caWire(ca))
		}
	}
	sort.Slice(cas, func(i, j int) bool {
		return fmt.Sprint(cas[i]["Arn"]) < fmt.Sprint(cas[j]["Arn"])
	})
	return provider.OK(map[string]any{"CertificateAuthorities": cas}), nil
}

func (p *Provider) UpdateCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	if ca.Status == statusDeleted {
		return nil, caErr("InvalidStateException", "The certificate authority is deleted", http.StatusBadRequest)
	}
	if revocation, ok := nr.Params["RevocationConfiguration"].(map[string]any); ok {
		ca.RevocationConfiguration = revocation
	}
	if status := str(nr.Params, "Status"); status != "" {
		if status == statusActive && ca.Certificate == "" {
			return nil, caErr("InvalidStateException", "The certificate authority has no certificate", http.StatusBadRequest)
		}
		ca.Status = status
	}
	ca.UpdatedAt = clock.Now()
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) DeleteCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	days := 30
	if v, ok := nr.Params["PermanentDeletionTimeInDays"].(float64); ok && v > 0 {
		days = int(v)
	}
	if days < 7 {
		days = 7
	}
	if days > 30 {
		days = 30
	}
	ca.PreviousStatus = ca.Status
	ca.Status = statusDeleted
	ca.RestorableUntil = clock.Now().AddDate(0, 0, days)
	ca.UpdatedAt = clock.Now()
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) RestoreCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	if ca.Status != statusDeleted {
		return nil, caErr("InvalidStateException", "The certificate authority is not deleted", http.StatusBadRequest)
	}
	ca.Status = ca.PreviousStatus
	if ca.Status == "" || ca.Status == statusDeleted {
		ca.Status = statusPending
	}
	ca.RestorableUntil = time.Time{}
	ca.UpdatedAt = clock.Now()
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) GetCertificateAuthorityCsr(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	if ca.Status == statusDeleted {
		return nil, caErr("InvalidStateException", "The certificate authority is deleted", http.StatusBadRequest)
	}
	return provider.OK(map[string]any{"Csr": ca.CSR}), nil
}

func (p *Provider) GetCertificateAuthorityCertificate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	if ca.Certificate == "" {
		return nil, notFound("The certificate authority has no certificate")
	}
	return provider.OK(map[string]any{
		"Certificate":      ca.Certificate,
		"CertificateChain": ca.CertificateChain,
	}), nil
}

func (p *Provider) ImportCertificateAuthorityCertificate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	cert := str(nr.Params, "Certificate")
	if cert == "" {
		return nil, caErr("InvalidRequestException", "Certificate is required", http.StatusBadRequest)
	}
	ca.Certificate = cert
	ca.CertificateChain = str(nr.Params, "CertificateChain")
	if block, _ := pem.Decode(decodePEM(cert)); block != nil {
		if parsed, parseErr := x509.ParseCertificate(block.Bytes); parseErr == nil {
			ca.Serial = strings.ToUpper(hex.EncodeToString(parsed.SerialNumber.Bytes()))
			ca.NotBefore = parsed.NotBefore
			ca.NotAfter = parsed.NotAfter
		}
	}
	ca.Status = statusActive
	ca.UpdatedAt = clock.Now()
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func validityDuration(v any) time.Duration {
	m, _ := v.(map[string]any)
	value := 365.0
	if n, ok := m["Value"].(float64); ok && n > 0 {
		value = n
	}
	unit, _ := m["Type"].(string)
	switch strings.ToUpper(unit) {
	case "YEARS":
		return time.Duration(value * 365 * 24 * float64(time.Hour))
	case "MONTHS":
		return time.Duration(value * 30 * 24 * float64(time.Hour))
	default:
		return time.Duration(value * 24 * float64(time.Hour))
	}
}

// issueCertificate generates a throwaway self-signed leaf certificate for the
// CSR subject. No trust chain is required for the emulator.
func issueCertificate(csrB64 string, validity any) (string, error) {
	var subject pkix.Name
	if block, _ := pem.Decode(decodePEM(csrB64)); block != nil {
		if parsed, err := x509.ParseCertificateRequest(block.Bytes); err == nil {
			subject = parsed.Subject
		}
	}
	if subject.CommonName == "" {
		subject.CommonName = "JaisCloud Issued Certificate"
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return "", err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		return "", err
	}
	now := clock.Now()
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               subject,
		NotBefore:             now,
		NotAfter:              now.Add(validityDuration(validity)),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})), nil
}

func (p *Provider) IssueCertificate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	if ca.Status != statusActive {
		return nil, caErr("InvalidStateException", "The certificate authority is not active", http.StatusBadRequest)
	}
	csr := str(nr.Params, "Csr")
	if csr == "" {
		return nil, caErr("InvalidArgsException", "Csr is required", http.StatusBadRequest)
	}
	cert, err := issueCertificate(csr, nr.Params["Validity"])
	if err != nil {
		return nil, caErr("InvalidArgsException", "could not issue certificate: "+err.Error(), http.StatusBadRequest)
	}
	id := uuid.NewString()
	entry := certificateData{
		ARN:         certARN(ca.ARN, id),
		CAARN:       ca.ARN,
		Certificate: cert,
		Status:      "ISSUED",
		CreatedAt:   clock.Now(),
	}
	data, _ := json.Marshal(entry)
	if err := p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtCertificate, ID: id, Data: data}); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"CertificateArn": entry.ARN}), nil
}

func certificateID(arn string) string {
	return arn[strings.LastIndex(arn, "/")+1:]
}

func (p *Provider) GetCertificate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := str(nr.Params, "CertificateArn")
	if arn == "" {
		return nil, caErr("InvalidArnException", "CertificateArn is required", http.StatusBadRequest)
	}
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtCertificate, certificateID(arn))
	if err != nil {
		return nil, notFound("The certificate " + arn + " does not exist")
	}
	var cert certificateData
	if json.Unmarshal(e.Data, &cert) != nil {
		return nil, notFound("The certificate " + arn + " does not exist")
	}
	return provider.OK(map[string]any{
		"Certificate":      cert.Certificate,
		"CertificateChain": cert.Chain,
	}), nil
}

func (p *Provider) RevokeCertificate(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	arn := str(nr.Params, "CertificateArn")
	if arn == "" {
		return nil, caErr("InvalidArnException", "CertificateArn is required", http.StatusBadRequest)
	}
	e, err := p.resources.Get(ctx, nr.AccountID, nr.Region, rtCertificate, certificateID(arn))
	if err != nil {
		return nil, notFound("The certificate " + arn + " does not exist")
	}
	var cert certificateData
	if json.Unmarshal(e.Data, &cert) == nil {
		cert.Status = "REVOKED"
		data, _ := json.Marshal(cert)
		_ = p.resources.Upsert(ctx, nr.AccountID, nr.Region, store.ResourceEntry{Type: rtCertificate, ID: certificateID(arn), Data: data})
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) TagCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	if ca.Tags == nil {
		ca.Tags = map[string]string{}
	}
	for k, v := range tagMap(nr.Params["Tags"]) {
		ca.Tags[k] = v
	}
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) UntagCertificateAuthority(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	for k := range tagMap(nr.Params["Tags"]) {
		delete(ca.Tags, k)
	}
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) ListTags(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "CertificateAuthorityArn"))
	if err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{"Tags": tagsWire(ca.Tags)}), nil
}

func (p *Provider) PutPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "ResourceArn"))
	if err != nil {
		return nil, err
	}
	policy := str(nr.Params, "Policy")
	if err := authzpolicy.ValidateResourcePolicyDocument(policy); err != nil {
		return nil, caErr("InvalidPolicyException", "Policy is not a valid policy document: "+err.Error(), http.StatusBadRequest)
	}
	ca.Policy = policy
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}

func (p *Provider) GetPolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "ResourceArn"))
	if err != nil {
		return nil, err
	}
	if ca.Policy == "" {
		return nil, notFound("The certificate authority has no policy")
	}
	return provider.OK(map[string]any{"Policy": ca.Policy}), nil
}

func (p *Provider) DeletePolicy(ctx context.Context, nr *model.NormalizedRequest) (*model.ProviderResponse, error) {
	ca, err := p.loadCA(ctx, nr, str(nr.Params, "ResourceArn"))
	if err != nil {
		return nil, err
	}
	ca.Policy = ""
	if err := p.saveCA(ctx, nr, ca); err != nil {
		return nil, err
	}
	return provider.OK(map[string]any{}), nil
}
