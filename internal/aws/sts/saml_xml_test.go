package sts

import (
	"strings"
	"testing"
)

func TestCanonicalizeSubtreeExclusiveC14N(t *testing.T) {
	input := `<a:root xmlns:a="urn:a" xmlns:b="urn:b" z="1" a="2">` +
		`<b:child b:attr="x" xmlns:c="urn:c"> hi &amp; <![CDATA[<y>]]></b:child>` +
		`<!-- comment -->text</a:root>`
	root, err := parseSAMLXML([]byte(input))
	if err != nil {
		t.Fatalf("parseSAMLXML: %v", err)
	}
	got := string(canonicalizeSubtree(root, c14nConfig{exclusive: true}, nil))
	want := `<a:root xmlns:a="urn:a" a="2" z="1">` +
		`<b:child xmlns:b="urn:b" b:attr="x"> hi &amp; &lt;y&gt;</b:child>text</a:root>`
	if got != want {
		t.Fatalf("canonical form mismatch:\n got: %s\nwant: %s", got, want)
	}
}

func TestCanonicalizeSubtreeExclusiveWithInclusivePrefixes(t *testing.T) {
	input := `<a:root xmlns:a="urn:a" xmlns:extra="urn:extra"><a:child>v</a:child></a:root>`
	root, err := parseSAMLXML([]byte(input))
	if err != nil {
		t.Fatalf("parseSAMLXML: %v", err)
	}
	got := string(canonicalizeSubtree(root, c14nConfig{
		exclusive:         true,
		inclusivePrefixes: map[string]bool{"extra": true},
	}, nil))
	want := `<a:root xmlns:a="urn:a" xmlns:extra="urn:extra"><a:child>v</a:child></a:root>`
	if got != want {
		t.Fatalf("canonical form mismatch:\n got: %s\nwant: %s", got, want)
	}
}

func TestCanonicalizeSubtreeExcludesEnvelopedSignature(t *testing.T) {
	input := `<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_1" Version="2.0">` +
		`<saml:Issuer>idp</saml:Issuer>` +
		`<ds:Signature xmlns:ds="http://www.w3.org/2000/09/xmldsig#"><ds:SignedInfo></ds:SignedInfo></ds:Signature>` +
		`<saml:Subject></saml:Subject></saml:Assertion>`
	root, err := parseSAMLXML([]byte(input))
	if err != nil {
		t.Fatalf("parseSAMLXML: %v", err)
	}
	var sig *samlXMLNode
	walkXML(root, func(n *samlXMLNode) {
		if n.local == "Signature" {
			sig = n
		}
	})
	if sig == nil {
		t.Fatal("signature not found")
	}
	got := string(canonicalizeSubtree(root, c14nConfig{exclusive: true}, sig))
	want := `<saml:Assertion xmlns:saml="urn:oasis:names:tc:SAML:2.0:assertion" ID="_1" Version="2.0">` +
		`<saml:Issuer>idp</saml:Issuer><saml:Subject></saml:Subject></saml:Assertion>`
	if got != want {
		t.Fatalf("canonical form mismatch:\n got: %s\nwant: %s", got, want)
	}
}

func TestParseSAMLXMLRejectsDTDAndEntityExpansion(t *testing.T) {
	payloads := []string{
		`<!DOCTYPE lolz [<!ENTITY lol "lol"><!ENTITY lol2 "&lol;&lol;">]><root>&lol2;</root>`,
		`<!DOCTYPE root SYSTEM "http://127.0.0.1/evil.dtd"><root/>`,
		`<root>&unknown;</root>`,
		`<root><child></root>`,
		`<root></root><second/>`,
		`<?xml-stylesheet href="x"?><root/>`,
		`<root>` + strings.Repeat("<a>", maxSAMLXMLDepth+1) + strings.Repeat("</a>", maxSAMLXMLDepth+1) + `</root>`,
	}
	for _, payload := range payloads {
		if _, err := parseSAMLXML([]byte(payload)); err == nil {
			t.Errorf("expected parseSAMLXML to reject %q", payload[:min(len(payload), 60)])
		}
	}
}

func TestParseSAMLXMLAttributeValueNormalization(t *testing.T) {
	input := "<a xmlns:x=\"urn:x\" x:v=\"a&#x9;b\tc\nd&#xA;e\rf\"></a>"
	root, err := parseSAMLXML([]byte(input))
	if err != nil {
		t.Fatalf("parseSAMLXML: %v", err)
	}
	gotAttr, _ := root.attrNS("urn:x", "v")
	// literal tab/LF/CR become spaces; character references stay literal
	if wantAttr := "a\tb c d\ne f"; gotAttr != wantAttr {
		t.Fatalf("normalized attr value = %q, want %q", gotAttr, wantAttr)
	}
	got := string(canonicalizeSubtree(root, c14nConfig{exclusive: true}, nil))
	want := `<a xmlns:x="urn:x" x:v="a&#x9;b c d&#xA;e f"></a>`
	if got != want {
		t.Fatalf("canonical form mismatch:\n got: %s\nwant: %s", got, want)
	}
}

func TestParseSAMLXMLRejectsDuplicateAttributesAndNamespaces(t *testing.T) {
	payloads := []string{
		`<a x="1" x="2"></a>`,
		`<a xmlns="urn:x" xmlns="urn:y"></a>`,
		`<a xmlns:p="urn:x" xmlns:p="urn:y"></a>`,
		`<a xmlns:p="urn:x" xmlns:q="urn:x" p:v="1" q:v="2"></a>`,
	}
	for _, payload := range payloads {
		if _, err := parseSAMLXML([]byte(payload)); err == nil {
			t.Errorf("expected parseSAMLXML to reject %q", payload)
		}
	}
}
