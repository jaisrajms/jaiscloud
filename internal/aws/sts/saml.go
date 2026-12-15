package sts

import (
	"bytes"
	"crypto"
	"crypto/rsa"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/sha512"
	"crypto/subtle"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"jaiscloud/internal/clock"
)

const (
	samlAssertionNamespace = "urn:oasis:names:tc:SAML:2.0:assertion"
	samlProtocolNamespace  = "urn:oasis:names:tc:SAML:2.0:protocol"
	xmldsigNamespace       = "http://www.w3.org/2000/09/xmldsig#"
	xmlExcC14NNamespace    = "http://www.w3.org/2001/10/xml-exc-c14n#"

	xmldsigEnvelopedTransform = "http://www.w3.org/2000/09/xmldsig#enveloped-signature"
)

// SAMLTrustAnchor is a configured SAML identity provider trust anchor. It is
// keyed in STS by the IAM SAML provider ARN that a role trust policy names as
// its Federated principal.
type SAMLTrustAnchor struct {
	ProviderARN  string
	Issuer       string
	Certificates []*x509.Certificate
}

// ParseSAMLProviderConfigs parses the explicit SAML provider configuration map.
//
// The key is the SAML provider ARN (for example
// arn:aws:iam::123456789012:saml-provider/corp). Each value is either:
//
//   - an IdP metadata XML document (raw or base64-encoded), from which the
//     EntityDescriptor entityID and signing X509Certificate(s) are read; or
//   - "<issuer>|<certificate>" where the certificate is PEM, base64 PEM, or
//     base64 DER.
//
// Configuration is intentionally separate from IAM SAML provider APIs (which
// are not modelled in this emulator), mirroring OIDC issuer configuration for
// AssumeRoleWithWebIdentity.
func ParseSAMLProviderConfigs(raw map[string]string) (map[string]SAMLTrustAnchor, error) {
	anchors := make(map[string]SAMLTrustAnchor, len(raw))
	for providerARN, value := range raw {
		arn := strings.TrimSpace(providerARN)
		if arn == "" {
			return nil, errors.New("SAML provider ARN must not be empty")
		}
		anchor, err := parseSAMLTrustAnchor(arn, value)
		if err != nil {
			return nil, fmt.Errorf("SAML provider %q: %w", arn, err)
		}
		anchors[arn] = anchor
	}
	return anchors, nil
}

// SetSAMLTrustAnchors wires configured SAML provider trust anchors used by
// AssumeRoleWithSAML verification when STS trust enforcement is enabled.
func (p *STSProvider) SetSAMLTrustAnchors(anchors map[string]SAMLTrustAnchor) {
	if p == nil {
		return
	}
	p.samlAnchors = anchors
}

// SetSAMLProviderConfigs parses and wires the explicit SAML provider config map.
func (p *STSProvider) SetSAMLProviderConfigs(raw map[string]string) error {
	anchors, err := ParseSAMLProviderConfigs(raw)
	if err != nil {
		return err
	}
	p.SetSAMLTrustAnchors(anchors)
	return nil
}

func parseSAMLTrustAnchor(providerARN, value string) (SAMLTrustAnchor, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return SAMLTrustAnchor{}, errors.New("configuration is empty")
	}
	if strings.HasPrefix(trimmed, "<") {
		return anchorFromSAMLMetadata(providerARN, []byte(trimmed))
	}
	if decoded, err := decodeBase64Loose(trimmed); err == nil {
		if text := strings.TrimSpace(string(decoded)); strings.HasPrefix(text, "<") {
			return anchorFromSAMLMetadata(providerARN, []byte(text))
		}
	}
	issuer, certSpec, ok := strings.Cut(trimmed, "|")
	if !ok {
		return SAMLTrustAnchor{}, errors.New("expected IdP metadata XML (raw or base64) or <issuer>|<certificate>")
	}
	issuer = strings.TrimSpace(issuer)
	if issuer == "" {
		return SAMLTrustAnchor{}, errors.New("issuer must not be empty")
	}
	certs, err := parseSAMLCertificateSpec(certSpec)
	if err != nil {
		return SAMLTrustAnchor{}, err
	}
	return SAMLTrustAnchor{ProviderARN: providerARN, Issuer: issuer, Certificates: certs}, nil
}

func anchorFromSAMLMetadata(providerARN string, metadata []byte) (SAMLTrustAnchor, error) {
	root, err := parseSAMLXML(metadata)
	if err != nil {
		return SAMLTrustAnchor{}, fmt.Errorf("invalid SAML metadata XML: %w", err)
	}
	if root.local != "EntityDescriptor" {
		return SAMLTrustAnchor{}, errors.New("SAML metadata root must be EntityDescriptor")
	}
	entityID, _ := root.attr("entityID")
	entityID = strings.TrimSpace(entityID)
	if entityID == "" {
		return SAMLTrustAnchor{}, errors.New("SAML metadata EntityDescriptor has no entityID")
	}
	var rawCerts []string
	var walk func(*samlXMLNode, bool)
	walk = func(node *samlXMLNode, signingKey bool) {
		if node.local == "KeyDescriptor" {
			use, _ := node.attr("use")
			use = strings.TrimSpace(use)
			signingKey = use == "" || use == "signing"
		}
		if node.local == "X509Certificate" && signingKey {
			if text := strings.TrimSpace(node.textContent()); text != "" {
				rawCerts = append(rawCerts, text)
			}
		}
		for _, c := range node.children {
			if c.element {
				walk(c, signingKey)
			}
		}
	}
	walk(root, false)
	if len(rawCerts) == 0 {
		return SAMLTrustAnchor{}, errors.New("SAML metadata has no signing X509Certificate")
	}
	var certs []*x509.Certificate
	for _, raw := range rawCerts {
		der, err := decodeBase64Loose(raw)
		if err != nil {
			return SAMLTrustAnchor{}, fmt.Errorf("SAML metadata certificate is not valid base64: %w", err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			return SAMLTrustAnchor{}, fmt.Errorf("SAML metadata certificate is invalid: %w", err)
		}
		certs = append(certs, cert)
	}
	return SAMLTrustAnchor{ProviderARN: providerARN, Issuer: entityID, Certificates: certs}, nil
}

func parseSAMLCertificateSpec(spec string) ([]*x509.Certificate, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return nil, errors.New("certificate must not be empty")
	}
	var data []byte
	if strings.Contains(trimmed, "-----BEGIN CERTIFICATE-----") {
		data = []byte(trimmed)
	} else {
		decoded, err := decodeBase64Loose(trimmed)
		if err != nil {
			return nil, fmt.Errorf("certificate is not valid PEM or base64: %w", err)
		}
		data = decoded
	}
	var certs []*x509.Certificate
	if bytes.Contains(data, []byte("-----BEGIN CERTIFICATE-----")) {
		rest := data
		for {
			var block *pem.Block
			block, rest = pem.Decode(rest)
			if block == nil {
				break
			}
			if block.Type != "CERTIFICATE" {
				continue
			}
			cert, err := x509.ParseCertificate(block.Bytes)
			if err != nil {
				return nil, fmt.Errorf("certificate is invalid: %w", err)
			}
			certs = append(certs, cert)
		}
	} else {
		cert, err := x509.ParseCertificate(data)
		if err != nil {
			return nil, fmt.Errorf("certificate is invalid: %w", err)
		}
		certs = append(certs, cert)
	}
	if len(certs) == 0 {
		return nil, errors.New("certificate is invalid")
	}
	return certs, nil
}

func decodeBase64Loose(s string) ([]byte, error) {
	compact := strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\n', '\r':
			return -1
		}
		return r
	}, s)
	if compact == "" {
		return nil, errors.New("empty base64")
	}
	if b, err := base64.StdEncoding.DecodeString(compact); err == nil {
		return b, nil
	}
	if b, err := base64.RawStdEncoding.DecodeString(compact); err == nil {
		return b, nil
	}
	return nil, errors.New("invalid base64")
}

// verifiedSAMLAssertion is the signed, validated subset of a SAML assertion
// consumed by STS and trust-policy condition context.
type verifiedSAMLAssertion struct {
	Issuer            string
	Subject           string
	SubjectType       string
	NameQualifier     string
	Recipient         string
	NotOnOrAfter      time.Time
	ConditionAttrs    map[string]string
	RoleSessionName   string
	PrincipalTags     map[string]string
	TransitiveTagKeys []string
	SourceIdentity    string
}

var samlRoleSessionNamePattern = regexp.MustCompile(`^[a-zA-Z_0-9+=,.@-]{2,64}$`)

const (
	samlRoleSessionNameAttr = "https://aws.amazon.com/SAML/Attributes/RoleSessionName"
	samlPrincipalTagPrefix  = "https://aws.amazon.com/SAML/Attributes/PrincipalTag:"
	samlTransitiveTagKeys   = "https://aws.amazon.com/SAML/Attributes/TransitiveTagKeys"
	samlSourceIdentityAttr  = "https://aws.amazon.com/SAML/Attributes/SourceIdentity"

	samlNameIDFormatPrefix20 = "urn:oasis:names:tc:SAML:2.0:nameid-format:"
	samlNameIDFormatPrefix11 = "urn:oasis:names:tc:SAML:1.1:nameid-format:"
)

var samlSourceIdentityPattern = regexp.MustCompile(`^[a-zA-Z_0-9+=,.@-]{2,256}$`)

type samlProviderARNInfo struct {
	Partition    string
	AccountID    string
	FriendlyName string
}

func parseSAMLProviderARN(providerARN string) (samlProviderARNInfo, error) {
	parts := strings.SplitN(strings.TrimSpace(providerARN), ":", 6)
	if len(parts) != 6 || parts[0] != "arn" || parts[1] == "" || parts[2] != "iam" ||
		parts[3] != "" || parts[4] == "" || !strings.HasPrefix(parts[5], "saml-provider/") {
		return samlProviderARNInfo{}, fmt.Errorf("invalid SAML provider ARN %q", providerARN)
	}
	name := strings.TrimPrefix(parts[5], "saml-provider/")
	if name == "" {
		return samlProviderARNInfo{}, fmt.Errorf("invalid SAML provider ARN %q", providerARN)
	}
	return samlProviderARNInfo{Partition: parts[1], AccountID: parts[4], FriendlyName: name}, nil
}

func verifySAMLAssertion(raw, providerARN string, anchor *SAMLTrustAnchor, now time.Time) (*verifiedSAMLAssertion, error) {
	if anchor == nil || len(anchor.Certificates) == 0 {
		return nil, errors.New("no trusted certificate is configured for the SAML provider")
	}
	if strings.TrimSpace(anchor.Issuer) == "" {
		return nil, errors.New("SAML provider has no configured issuer")
	}
	providerInfo, err := parseSAMLProviderARN(providerARN)
	if err != nil {
		return nil, err
	}
	certs := validSAMLCertificates(anchor.Certificates, now)
	if len(certs) == 0 {
		return nil, errors.New("no valid trusted signing certificate is configured for the SAML provider")
	}
	document, err := decodeSAMLAssertionXML(raw)
	if err != nil {
		return nil, err
	}
	root, err := parseSAMLXML(document)
	if err != nil {
		return nil, err
	}

	var assertion *samlXMLNode
	responseRoot := false
	switch {
	case root.local == "Response" && root.uri == samlProtocolNamespace:
		responseRoot = true
		child := root.childrenNS(samlAssertionNamespace, "Assertion")
		if len(child) != 1 {
			return nil, errors.New("Response must contain exactly one Assertion")
		}
		assertion = child[0]
	case root.local == "Assertion" && root.uri == samlAssertionNamespace:
		assertion = root
	default:
		return nil, errors.New("document root is not a SAML Response or Assertion")
	}
	assertionCount := 0
	walkXML(root, func(n *samlXMLNode) {
		if n.local == "Assertion" && n.uri == samlAssertionNamespace {
			assertionCount++
		}
	})
	if assertionCount != 1 {
		return nil, errors.New("document must contain exactly one Assertion")
	}

	// Reject duplicate ID attributes so a signature reference cannot be
	// redirected to a wrapping element.
	ids := map[string]int{}
	walkXML(root, func(n *samlXMLNode) {
		if id, ok := n.attr("ID"); ok {
			ids[id]++
		}
	})
	for _, count := range ids {
		if count > 1 {
			return nil, errors.New("duplicate ID attribute in SAML document")
		}
	}
	assertionID, _ := assertion.attr("ID")
	if strings.TrimSpace(assertionID) == "" {
		return nil, errors.New("SAML assertion is missing its ID")
	}

	var signature *samlXMLNode
	signatureCount := 0
	walkXML(root, func(n *samlXMLNode) {
		if n.local == "Signature" && n.uri == xmldsigNamespace {
			signatureCount++
			if signature == nil {
				signature = n
			}
		}
	})
	if signatureCount == 0 {
		return nil, errors.New("SAML assertion is not signed")
	}
	if signatureCount > 1 {
		return nil, errors.New("SAML document contains multiple signatures")
	}
	signedElement := signature.parent
	if signedElement == nil {
		return nil, errors.New("SAML signature has no parent element")
	}
	if signedElement != assertion && !(responseRoot && signedElement == root) {
		return nil, errors.New("SAML signature must be enveloped directly in the assertion or Response")
	}
	if err := verifySAMLElementSignature(root, signedElement, signature, certs); err != nil {
		return nil, err
	}

	issuerNode := assertion.childNS(samlAssertionNamespace, "Issuer")
	if issuerNode == nil {
		return nil, errors.New("SAML assertion is missing Issuer")
	}
	issuer := strings.TrimSpace(issuerNode.textContent())
	if issuer == "" || issuer != anchor.Issuer {
		return nil, errors.New("SAML assertion issuer is not trusted")
	}
	if responseRoot {
		if responseIssuer := root.childLocal("Issuer"); responseIssuer != nil {
			if ri := strings.TrimSpace(responseIssuer.textContent()); ri != "" && ri != issuer {
				return nil, errors.New("SAML Response Issuer does not match Assertion Issuer")
			}
		}
	}

	conditions := assertion.childNS(samlAssertionNamespace, "Conditions")
	if conditions == nil {
		return nil, errors.New("SAML assertion is missing Conditions")
	}
	notBeforeRaw, hasNotBefore := conditions.attr("NotBefore")
	notOnOrAfterRaw, hasNotOnOrAfter := conditions.attr("NotOnOrAfter")
	if !hasNotOnOrAfter || strings.TrimSpace(notOnOrAfterRaw) == "" {
		return nil, errors.New("SAML Conditions is missing NotOnOrAfter")
	}
	notOnOrAfter, err := parseSAMLTime(notOnOrAfterRaw)
	if err != nil {
		return nil, fmt.Errorf("invalid SAML Conditions NotOnOrAfter: %w", err)
	}
	if hasNotBefore && strings.TrimSpace(notBeforeRaw) != "" {
		notBefore, err := parseSAMLTime(notBeforeRaw)
		if err != nil {
			return nil, fmt.Errorf("invalid SAML Conditions NotBefore: %w", err)
		}
		if now.Before(notBefore) {
			return nil, errors.New("SAML assertion is not yet valid")
		}
		if !notBefore.Before(notOnOrAfter) {
			return nil, errors.New("SAML assertion validity window is invalid")
		}
	}
	if !now.Before(notOnOrAfter) {
		return nil, errors.New("SAML assertion has expired")
	}

	restrictions := conditions.childrenNS(samlAssertionNamespace, "AudienceRestriction")
	if len(restrictions) == 0 {
		return nil, errors.New("SAML assertion has no AudienceRestriction")
	}
	for _, restriction := range restrictions {
		audiences := restriction.childrenNS(samlAssertionNamespace, "Audience")
		found := false
		for _, a := range audiences {
			value := strings.TrimSpace(a.textContent())
			if acceptsSAMLAudience(providerARN, value) {
				found = true
				break
			}
		}
		if !found {
			return nil, errors.New("SAML assertion audience is not accepted for the provider partition")
		}
	}

	subject := assertion.childNS(samlAssertionNamespace, "Subject")
	if subject == nil {
		return nil, errors.New("SAML assertion is missing Subject")
	}
	nameID := subject.childNS(samlAssertionNamespace, "NameID")
	if nameID == nil {
		return nil, errors.New("SAML assertion Subject is missing NameID")
	}
	subjectName := strings.TrimSpace(nameID.textContent())
	if subjectName == "" {
		return nil, errors.New("SAML assertion NameID is empty")
	}
	subjectType, _ := nameID.attr("Format")
	subjectType = strings.TrimSpace(subjectType)
	switch {
	case subjectType == "":
		subjectType = "persistent"
	case strings.HasPrefix(subjectType, samlNameIDFormatPrefix20):
		subjectType = strings.TrimPrefix(subjectType, samlNameIDFormatPrefix20)
	case strings.HasPrefix(subjectType, samlNameIDFormatPrefix11):
		subjectType = strings.TrimPrefix(subjectType, samlNameIDFormatPrefix11)
	}
	if subjectType == "" {
		subjectType = "persistent"
	}

	acceptedRecipient := ""
	for _, confirmation := range subject.childrenNS(samlAssertionNamespace, "SubjectConfirmation") {
		method, _ := confirmation.attr("Method")
		if strings.TrimSpace(method) != "urn:oasis:names:tc:SAML:2.0:cm:bearer" {
			continue
		}
		data := confirmation.childNS(samlAssertionNamespace, "SubjectConfirmationData")
		if data == nil {
			continue
		}
		recipient, _ := data.attr("Recipient")
		if !acceptsSAMLRecipient(providerARN, recipient) {
			continue
		}
		confirmationExpiryRaw, ok := data.attr("NotOnOrAfter")
		if !ok || strings.TrimSpace(confirmationExpiryRaw) == "" {
			continue
		}
		confirmationExpiry, err := parseSAMLTime(confirmationExpiryRaw)
		if err != nil || !now.Before(confirmationExpiry) {
			continue
		}
		if notBeforeRaw, ok := data.attr("NotBefore"); ok && strings.TrimSpace(notBeforeRaw) != "" {
			confirmationNotBefore, err := parseSAMLTime(notBeforeRaw)
			if err != nil || now.Before(confirmationNotBefore) {
				continue
			}
		}
		acceptedRecipient = strings.TrimSpace(recipient)
		break
	}
	if acceptedRecipient == "" {
		return nil, errors.New("SAML assertion has no valid bearer SubjectConfirmation recipient")
	}

	attributes := map[string][]string{}
	for _, stmt := range assertion.childrenNS(samlAssertionNamespace, "AttributeStatement") {
		for _, attr := range stmt.childrenNS(samlAssertionNamespace, "Attribute") {
			name, _ := attr.attr("Name")
			name = strings.TrimSpace(name)
			if name == "" {
				continue
			}
			var values []string
			for _, v := range attr.childrenNS(samlAssertionNamespace, "AttributeValue") {
				values = append(values, v.textContent())
			}
			attributes[name] = append(attributes[name], values...)
		}
	}

	result := &verifiedSAMLAssertion{
		Issuer:         issuer,
		Subject:        subjectName,
		SubjectType:    subjectType,
		Recipient:      acceptedRecipient,
		NotOnOrAfter:   notOnOrAfter,
		ConditionAttrs: map[string]string{},
		PrincipalTags:  map[string]string{},
	}

	roleSessionName, hasRoleSessionName := attributes[samlRoleSessionNameAttr]
	if hasRoleSessionName {
		if len(roleSessionName) != 1 || !samlRoleSessionNamePattern.MatchString(roleSessionName[0]) {
			return nil, errors.New("RoleSessionName in AuthnResponse must match [a-zA-Z_0-9+=,.@-]{2,64}")
		}
		result.RoleSessionName = roleSessionName[0]
	}
	if values, ok := attributes[samlSourceIdentityAttr]; ok {
		if len(values) != 1 {
			return nil, errors.New("SAML assertion SourceIdentity attribute must have exactly one valid value")
		}
		value := values[0]
		if !samlSourceIdentityPattern.MatchString(value) || strings.HasPrefix(strings.ToLower(value), "aws:") {
			return nil, errors.New("SAML assertion SourceIdentity attribute is not a valid source identity")
		}
		result.SourceIdentity = value
	}
	for name, values := range attributes {
		if strings.HasPrefix(name, samlPrincipalTagPrefix) {
			key := strings.TrimPrefix(name, samlPrincipalTagPrefix)
			if key == "" {
				return nil, errors.New("PrincipalTag attribute must name a tag key after the colon")
			}
			if len(values) != 1 {
				return nil, fmt.Errorf("session tag %s must carry exactly one AttributeValue", key)
			}
			result.PrincipalTags[key] = values[0]
		}
	}
	if values, ok := attributes[samlTransitiveTagKeys]; ok {
		for _, v := range values {
			if v != "" {
				result.TransitiveTagKeys = append(result.TransitiveTagKeys, v)
			}
		}
	}

	nameQualifierInput := issuer + providerInfo.AccountID + "/" + providerInfo.FriendlyName
	sum := sha1.Sum([]byte(nameQualifierInput))
	result.NameQualifier = base64.StdEncoding.EncodeToString(sum[:])

	for name, values := range attributes {
		if len(values) > 0 {
			result.ConditionAttrs[name] = values[0]
		}
	}
	result.ConditionAttrs["sub"] = result.Subject
	result.ConditionAttrs["name"] = result.Subject
	result.ConditionAttrs["iss"] = result.Issuer
	result.ConditionAttrs["aud"] = result.Recipient
	result.ConditionAttrs["namequalifier"] = result.NameQualifier
	result.ConditionAttrs["sub_type"] = result.SubjectType
	return result, nil
}

func decodeSAMLAssertionXML(raw string) ([]byte, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, errors.New("SAML assertion is empty")
	}
	if len(trimmed) > 4*maxSAMLXMLBytes {
		return nil, errors.New("SAML assertion is too large")
	}
	if strings.HasPrefix(trimmed, "<") {
		return []byte(trimmed), nil
	}
	decoded, err := decodeBase64Loose(trimmed)
	if err != nil {
		return nil, errors.New("SAML assertion is not valid base64")
	}
	return decoded, nil
}

func parseSAMLTime(raw string) (time.Time, error) {
	trimmed := strings.TrimSpace(raw)
	t, err := time.Parse(time.RFC3339Nano, trimmed)
	if err != nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

var samlRegionPattern = `(?:af|ap|ca|eu|il|me|mx|sa|us)-[a-z]+(?:-[a-z]+)*-[0-9]+`
var samlProviderIDPattern = `[A-Z0-9]{22,64}`

var (
	samlAWSSignInURL      = regexp.MustCompile(`^https://signin\.aws\.amazon\.com/saml$`)
	samlAWSRegionalAcsURL = regexp.MustCompile(`^https://` + samlRegionPattern + `\.signin\.aws\.amazon\.com/saml/acs/` + samlProviderIDPattern + `$`)
	samlAWSRegionalURL    = regexp.MustCompile(`^https://` + samlRegionPattern + `\.signin\.aws\.amazon\.com/saml$`)
	samlCNURL             = regexp.MustCompile(`^https://signin\.amazonaws\.cn/saml$`)
	samlGovURL            = regexp.MustCompile(`^https://signin\.amazonaws-us-gov\.com/saml$`)
	samlISOURL            = regexp.MustCompile(`^https://signin\.c2shome\.ic\.gov/saml$`)
	samlISOBURL           = regexp.MustCompile(`^https://signin\.sc2shome\.sgov\.gov/saml$`)
	samlEUSCURL           = regexp.MustCompile(`^https://eusc-[a-z0-9-]+\.signin\.amazonaws-eusc\.eu/saml(?:/acs/` + samlProviderIDPattern + `)?$`)
)

// acceptsSAMLAudience reports whether audience is an accepted Audience value
// for the SAML provider ARN's partition. Unknown partitions fail closed.
func acceptsSAMLAudience(providerARN, audience string) bool {
	info, err := parseSAMLProviderARN(providerARN)
	if err != nil {
		return false
	}
	return acceptsSAMLAudienceForPartition(info.Partition, strings.TrimSpace(audience))
}

func acceptsSAMLAudienceForPartition(partition, audience string) bool {
	switch partition {
	case "aws":
		return audience == "https://signin.aws.amazon.com/saml" || audience == "urn:amazon:webservices"
	case "aws-us-gov":
		return audience == "https://signin.amazonaws-us-gov.com/saml" || audience == "urn:amazon:webservices:govcloud"
	case "aws-cn":
		return audience == "https://signin.amazonaws.cn/saml"
	case "aws-iso":
		return audience == "https://signin.c2shome.ic.gov/saml"
	case "aws-iso-b":
		return audience == "https://signin.sc2shome.sgov.gov/saml"
	case "aws-iso-e", "aws-iso-f":
		return audience == "https://signin.aws.amazon.com/saml" || audience == "urn:amazon:webservices"
	case "aws-eusc":
		return audience == "urn:amazon:webservices"
	default:
		return false
	}
}

// acceptsSAMLRecipient reports whether recipient is an accepted sign-in
// endpoint for the SAML provider ARN's partition. Unknown partitions fail
// closed.
func acceptsSAMLRecipient(providerARN, recipient string) bool {
	info, err := parseSAMLProviderARN(providerARN)
	if err != nil {
		return false
	}
	return acceptsSAMLRecipientForPartition(info.Partition, strings.TrimSpace(recipient))
}

func acceptsSAMLRecipientForPartition(partition, recipient string) bool {
	if recipient == "" {
		return false
	}
	switch partition {
	case "aws":
		return samlAWSSignInURL.MatchString(recipient) ||
			samlAWSRegionalAcsURL.MatchString(recipient) ||
			samlAWSRegionalURL.MatchString(recipient)
	case "aws-us-gov":
		return samlGovURL.MatchString(recipient)
	case "aws-cn":
		return samlCNURL.MatchString(recipient)
	case "aws-iso":
		return samlISOURL.MatchString(recipient)
	case "aws-iso-b":
		return samlISOBURL.MatchString(recipient)
	case "aws-iso-e", "aws-iso-f":
		return samlAWSSignInURL.MatchString(recipient)
	case "aws-eusc":
		return samlEUSCURL.MatchString(recipient)
	default:
		return false
	}
}

func validSAMLCertificates(certs []*x509.Certificate, now time.Time) []*x509.Certificate {
	var out []*x509.Certificate
	for _, cert := range certs {
		if cert == nil {
			continue
		}
		if now.Before(cert.NotBefore) || now.After(cert.NotAfter) {
			continue
		}
		if cert.KeyUsage != 0 && cert.KeyUsage&x509.KeyUsageDigitalSignature == 0 {
			continue
		}
		out = append(out, cert)
	}
	return out
}

func verifySAMLElementSignature(documentRoot, signedElement, signature *samlXMLNode, certs []*x509.Certificate) error {
	signedInfo := signature.childNS(xmldsigNamespace, "SignedInfo")
	if signedInfo == nil {
		return errors.New("SAML signature is missing SignedInfo")
	}
	signatureValueNode := signature.childNS(xmldsigNamespace, "SignatureValue")
	if signatureValueNode == nil {
		return errors.New("SAML signature is missing SignatureValue")
	}
	canonMethods := signedInfo.childrenNS(xmldsigNamespace, "CanonicalizationMethod")
	if len(canonMethods) != 1 {
		return errors.New("SignedInfo must have exactly one CanonicalizationMethod")
	}
	sigMethods := signedInfo.childrenNS(xmldsigNamespace, "SignatureMethod")
	if len(sigMethods) != 1 {
		return errors.New("SignedInfo must have exactly one SignatureMethod")
	}
	references := signedInfo.childrenNS(xmldsigNamespace, "Reference")
	if len(references) != 1 {
		return errors.New("SignedInfo must have exactly one Reference")
	}

	canonAlg, _ := canonMethods[0].attr("Algorithm")
	signedInfoCfg, err := parseC14NAlgorithm(canonAlg)
	if err != nil {
		return err
	}
	if signedInfoCfg.exclusive {
		signedInfoCfg.inclusivePrefixes = readInclusiveNamespacesPrefixes(canonMethods[0])
	}

	sigAlg, _ := sigMethods[0].attr("Algorithm")
	sigHash, err := parseSignatureMethod(sigAlg)
	if err != nil {
		return err
	}

	reference := references[0]
	uri, _ := reference.attr("URI")
	var target *samlXMLNode
	switch {
	case strings.HasPrefix(uri, "#"):
		id := strings.TrimPrefix(uri, "#")
		if id == "" {
			return errors.New("signature reference URI is empty")
		}
		targetID, ok := signedElement.attr("ID")
		if !ok || targetID != id {
			return errors.New("signature reference does not name the signed element ID")
		}
		target = signedElement
	case uri == "":
		if signedElement != documentRoot || documentRoot.local != "Response" {
			return errors.New("signature reference must name the signed assertion ID")
		}
		target = documentRoot
	default:
		return errors.New("unsupported signature reference URI")
	}

	refCfg := c14nConfig{exclusive: false}
	haveEnveloped := false
	haveC14NTransform := false
	if transformNodes := reference.childNS(xmldsigNamespace, "Transforms"); transformNodes != nil {
		for _, transform := range transformNodes.childrenNS(xmldsigNamespace, "Transform") {
			alg, _ := transform.attr("Algorithm")
			switch alg {
			case xmldsigEnvelopedTransform:
				haveEnveloped = true
			case c14nExc10, c14nExc10Comments:
				if haveC14NTransform {
					return errors.New("multiple canonicalization transforms on signature reference")
				}
				cfg, err := parseC14NAlgorithm(alg)
				if err != nil {
					return err
				}
				cfg.inclusivePrefixes = readInclusiveNamespacesPrefixes(transform)
				refCfg = cfg
				haveC14NTransform = true
			default:
				return fmt.Errorf("unsupported signature reference transform %q", alg)
			}
		}
	}
	if !haveEnveloped {
		return errors.New("signature reference is missing enveloped-signature transform")
	}

	digestMethodNodes := reference.childrenNS(xmldsigNamespace, "DigestMethod")
	if len(digestMethodNodes) != 1 {
		return errors.New("signature reference must have exactly one DigestMethod")
	}
	digestAlg, _ := digestMethodNodes[0].attr("Algorithm")
	digestHash, err := parseDigestMethod(digestAlg)
	if err != nil {
		return err
	}
	digestValueNode := reference.childNS(xmldsigNamespace, "DigestValue")
	if digestValueNode == nil {
		return errors.New("signature reference is missing DigestValue")
	}
	expectedDigest, err := decodeBase64Loose(digestValueNode.textContent())
	if err != nil {
		return errors.New("signature DigestValue is not valid base64")
	}

	canonicalTarget := canonicalizeSubtree(target, refCfg, signature)
	actualDigest, err := hashBytes(digestHash, canonicalTarget)
	if err != nil {
		return err
	}
	if len(actualDigest) != len(expectedDigest) || subtle.ConstantTimeCompare(actualDigest, expectedDigest) != 1 {
		return errors.New("SAML assertion digest mismatch")
	}

	canonicalSignedInfo := canonicalizeSubtree(signedInfo, signedInfoCfg, nil)
	signedBytes, err := hashBytes(sigHash, canonicalSignedInfo)
	if err != nil {
		return err
	}
	signatureValue, err := decodeBase64Loose(signatureValueNode.textContent())
	if err != nil || len(signatureValue) == 0 {
		return errors.New("SAML signature value is not valid base64")
	}
	var lastErr error = errors.New("no trusted certificate key matched the signature")
	for _, cert := range certs {
		pub, ok := cert.PublicKey.(*rsa.PublicKey)
		if !ok {
			continue
		}
		if err := rsa.VerifyPKCS1v15(pub, sigHash, signedBytes, signatureValue); err == nil {
			return nil
		} else {
			lastErr = errors.New("SAML signature verification failed")
		}
	}
	return lastErr
}

func readInclusiveNamespacesPrefixes(node *samlXMLNode) map[string]bool {
	if node == nil {
		return nil
	}
	out := map[string]bool{}
	for _, child := range node.children {
		if !child.element || child.local != "InclusiveNamespaces" {
			continue
		}
		if child.uri != "" && child.uri != xmlExcC14NNamespace {
			continue
		}
		prefixList, _ := child.attr("PrefixList")
		for _, p := range strings.Fields(prefixList) {
			out[p] = true
		}
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func parseC14NAlgorithm(uri string) (c14nConfig, error) {
	switch strings.TrimSpace(uri) {
	case c14nExc10:
		return c14nConfig{exclusive: true}, nil
	case c14nExc10Comments:
		return c14nConfig{exclusive: true, withComments: true}, nil
	case c14nIncl10, c14nIncl11:
		return c14nConfig{exclusive: false}, nil
	case c14nIncl10Comments, c14nIncl11Comments:
		return c14nConfig{exclusive: false, withComments: true}, nil
	default:
		return c14nConfig{}, fmt.Errorf("unsupported canonicalization algorithm %q", uri)
	}
}

func parseDigestMethod(uri string) (crypto.Hash, error) {
	switch strings.TrimSpace(uri) {
	case "http://www.w3.org/2001/04/xmlenc#sha256":
		return crypto.SHA256, nil
	case "http://www.w3.org/2001/04/xmldsig-more#sha384":
		return crypto.SHA384, nil
	case "http://www.w3.org/2001/04/xmlenc#sha512":
		return crypto.SHA512, nil
	case "http://www.w3.org/2000/09/xmldsig#sha1":
		return crypto.SHA1, nil
	default:
		return 0, fmt.Errorf("unsupported digest algorithm %q", uri)
	}
}

func parseSignatureMethod(uri string) (crypto.Hash, error) {
	switch strings.TrimSpace(uri) {
	case "http://www.w3.org/2001/04/xmldsig-more#rsa-sha256":
		return crypto.SHA256, nil
	case "http://www.w3.org/2001/04/xmldsig-more#rsa-sha384":
		return crypto.SHA384, nil
	case "http://www.w3.org/2001/04/xmldsig-more#rsa-sha512":
		return crypto.SHA512, nil
	case "http://www.w3.org/2000/09/xmldsig#rsa-sha1":
		return crypto.SHA1, nil
	default:
		return 0, fmt.Errorf("unsupported signature algorithm %q", uri)
	}
}

func hashBytes(h crypto.Hash, data []byte) ([]byte, error) {
	switch h {
	case crypto.SHA1:
		sum := sha1.Sum(data)
		return sum[:], nil
	case crypto.SHA256:
		sum := sha256.Sum256(data)
		return sum[:], nil
	case crypto.SHA384:
		sum := sha512.Sum384(data)
		return sum[:], nil
	case crypto.SHA512:
		sum := sha512.Sum512(data)
		return sum[:], nil
	default:
		return nil, errors.New("unsupported hash algorithm")
	}
}

// verifySAMLAssertionForRequest verifies the assertion for the configured
// provider anchor and the current emulator clock.
func verifySAMLAssertionForRequest(raw, providerARN string, anchor *SAMLTrustAnchor) (*verifiedSAMLAssertion, error) {
	return verifySAMLAssertion(raw, providerARN, anchor, clock.Now().UTC())
}
