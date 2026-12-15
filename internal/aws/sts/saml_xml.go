package sts

import (
	"bytes"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
)

// This file contains the small, self-contained XML parser and canonicalizer
// used to verify XML signatures on SAML assertions. encoding/xml is used only
// as a tokenizer (RawToken), so namespace prefixes and declarations survive for
// canonicalization. DTDs/directives and general entity expansion are rejected
// before the document is accepted, and size/depth/node limits bound parser work.

const (
	maxSAMLXMLBytes = 2 << 20
	maxSAMLXMLDepth = 64
	maxSAMLXMLNodes = 20000
	maxSAMLXMLAttrs = 128
)

type samlXMLNode struct {
	element   bool
	comment   bool
	text      bool
	prefix    string
	local     string
	uri       string
	attrs     []samlXMLAttr
	children  []*samlXMLNode
	parent    *samlXMLNode
	textValue string
	ns        map[string]string // in-scope namespace bindings at this element
}

type samlXMLAttr struct {
	prefix string
	local  string
	uri    string
	value  string
}

// parseSAMLXML parses a bounded XML document without DTD or entity expansion.
func parseSAMLXML(data []byte) (*samlXMLNode, error) {
	if len(data) == 0 {
		return nil, errors.New("empty XML document")
	}
	if len(data) > maxSAMLXMLBytes {
		return nil, fmt.Errorf("XML document exceeds %d bytes", maxSAMLXMLBytes)
	}
	data = normalizeXMLAttributeWhitespace(data)
	dec := xml.NewDecoder(bytes.NewReader(data))
	dec.Strict = true
	// Never provide a custom Entity map: only the five predefined XML entities
	// are recognized, and unknown entity references fail parsing.

	var root *samlXMLNode
	var stack []*samlXMLNode
	nodes := 0
	for {
		tok, err := dec.RawToken()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("malformed XML: %w", err)
		}
		switch t := tok.(type) {
		case xml.Directive:
			// DOCTYPE declarations (including internal subsets used for entity
			// expansion) are never needed by SAML and are refused.
			return nil, errors.New("XML directives (DTD/DOCTYPE) are not allowed")
		case xml.ProcInst:
			if !strings.EqualFold(t.Target, "xml") {
				return nil, errors.New("XML processing instructions are not allowed")
			}
			if root != nil || len(stack) != 0 {
				return nil, errors.New("XML declaration must precede the root element")
			}
		case xml.Comment:
			if len(stack) == 0 {
				continue
			}
			nodes++
			if nodes > maxSAMLXMLNodes {
				return nil, errors.New("XML document has too many nodes")
			}
			parent := stack[len(stack)-1]
			parent.children = append(parent.children, &samlXMLNode{comment: true, textValue: string(t)})
		case xml.CharData:
			s := string(t)
			if len(stack) == 0 {
				if strings.TrimSpace(s) != "" {
					return nil, errors.New("text is not allowed outside the root element")
				}
				continue
			}
			parent := stack[len(stack)-1]
			if n := len(parent.children); n > 0 && parent.children[n-1].text {
				parent.children[n-1].textValue += s
			} else {
				nodes++
				if nodes > maxSAMLXMLNodes {
					return nil, errors.New("XML document has too many nodes")
				}
				parent.children = append(parent.children, &samlXMLNode{text: true, textValue: s})
			}
		case xml.StartElement:
			if len(stack) >= maxSAMLXMLDepth {
				return nil, errors.New("XML nesting is too deep")
			}
			if len(t.Attr) > maxSAMLXMLAttrs {
				return nil, errors.New("XML element has too many attributes")
			}
			node := &samlXMLNode{
				element: true,
				prefix:  t.Name.Space, // RawToken leaves the raw prefix here
				local:   t.Name.Local,
			}
			ns := map[string]string{"xml": "http://www.w3.org/XML/1998/namespace"}
			if len(stack) > 0 {
				for k, v := range stack[len(stack)-1].ns {
					ns[k] = v
				}
			}
			seenNS := map[string]bool{}
			seenRawAttrs := map[string]bool{}
			for _, a := range t.Attr {
				switch {
				case a.Name.Space == "xmlns":
					if a.Name.Local == "" {
						return nil, errors.New("invalid namespace declaration")
					}
					key := "xmlns:" + a.Name.Local
					if seenNS[key] {
						return nil, fmt.Errorf("duplicate namespace declaration %q", key)
					}
					seenNS[key] = true
					ns[a.Name.Local] = a.Value
				case a.Name.Space == "" && a.Name.Local == "xmlns":
					if seenNS["xmlns"] {
						return nil, errors.New("duplicate default namespace declaration")
					}
					seenNS["xmlns"] = true
					ns[""] = a.Value
				default:
					rawKey := a.Name.Local
					if a.Name.Space != "" {
						rawKey = a.Name.Space + ":" + a.Name.Local
					}
					if seenRawAttrs[rawKey] {
						return nil, fmt.Errorf("duplicate attribute %q", rawKey)
					}
					seenRawAttrs[rawKey] = true
					node.attrs = append(node.attrs, samlXMLAttr{
						prefix: a.Name.Space,
						local:  a.Name.Local,
						value:  a.Value,
					})
				}
			}
			node.ns = ns
			if node.prefix == "" {
				node.uri = ns[""]
			} else {
				uri, ok := ns[node.prefix]
				if !ok {
					return nil, fmt.Errorf("undeclared namespace prefix %q", node.prefix)
				}
				node.uri = uri
			}
			seenExpandedAttrs := map[string]bool{}
			for i := range node.attrs {
				a := &node.attrs[i]
				if a.prefix == "" {
					a.uri = ""
				} else {
					uri, ok := ns[a.prefix]
					if !ok {
						return nil, fmt.Errorf("undeclared namespace prefix %q", a.prefix)
					}
					a.uri = uri
				}
				expanded := a.uri + "\x00" + a.local
				if seenExpandedAttrs[expanded] {
					return nil, fmt.Errorf("duplicate attribute {%s}%s", a.uri, a.local)
				}
				seenExpandedAttrs[expanded] = true
			}
			nodes++
			if nodes > maxSAMLXMLNodes {
				return nil, errors.New("XML document has too many nodes")
			}
			if len(stack) == 0 {
				if root != nil {
					return nil, errors.New("XML document has multiple root elements")
				}
				root = node
			} else {
				parent := stack[len(stack)-1]
				node.parent = parent
				parent.children = append(parent.children, node)
			}
			stack = append(stack, node)
		case xml.EndElement:
			if len(stack) == 0 {
				return nil, errors.New("unexpected end element")
			}
			top := stack[len(stack)-1]
			if top.prefix != t.Name.Space || top.local != t.Name.Local {
				return nil, errors.New("mismatched end element")
			}
			stack = stack[:len(stack)-1]
		}
	}
	if root == nil {
		return nil, errors.New("empty XML document")
	}
	if len(stack) != 0 {
		return nil, errors.New("unclosed XML element")
	}
	return root, nil
}

func (n *samlXMLNode) attr(local string) (string, bool) {
	if n == nil {
		return "", false
	}
	for _, a := range n.attrs {
		if a.prefix == "" && a.local == local {
			return a.value, true
		}
	}
	return "", false
}

func (n *samlXMLNode) attrNS(uri, local string) (string, bool) {
	if n == nil {
		return "", false
	}
	for _, a := range n.attrs {
		if a.uri == uri && a.local == local {
			return a.value, true
		}
	}
	return "", false
}

// childNS returns the first direct child element with the given namespace URI
// and local name. Direct-child traversal intentionally ignores elements nested
// inside the enveloped signature.
func (n *samlXMLNode) childNS(uri, local string) *samlXMLNode {
	if n == nil {
		return nil
	}
	for _, c := range n.children {
		if c.element && c.uri == uri && c.local == local {
			return c
		}
	}
	return nil
}

func (n *samlXMLNode) childrenNS(uri, local string) []*samlXMLNode {
	if n == nil {
		return nil
	}
	var out []*samlXMLNode
	for _, c := range n.children {
		if c.element && c.uri == uri && c.local == local {
			out = append(out, c)
		}
	}
	return out
}

func (n *samlXMLNode) childLocal(local string) *samlXMLNode {
	if n == nil {
		return nil
	}
	for _, c := range n.children {
		if c.element && c.local == local {
			return c
		}
	}
	return nil
}

func (n *samlXMLNode) textContent() string {
	if n == nil {
		return ""
	}
	var sb strings.Builder
	var walk func(*samlXMLNode)
	walk = func(node *samlXMLNode) {
		for _, c := range node.children {
			if c.text {
				sb.WriteString(c.textValue)
			} else if c.element {
				walk(c)
			}
		}
	}
	walk(n)
	return sb.String()
}

// walkXML visits every element node in document order.
func walkXML(n *samlXMLNode, fn func(*samlXMLNode)) {
	if n == nil || !n.element {
		return
	}
	fn(n)
	for _, c := range n.children {
		if c.element {
			walkXML(c, fn)
		}
	}
}

// normalizeXMLAttributeWhitespace applies XML 1.0 attribute-value
// normalization to literal tab/LF/CR characters inside quoted attribute values
// before the tokenizer decodes character references. Character references such
// as &#x9; are copied unchanged so they remain literal characters after parsing.
func normalizeXMLAttributeWhitespace(data []byte) []byte {
	out := make([]byte, 0, len(data))
	i := 0
	for i < len(data) {
		if data[i] != '<' {
			out = append(out, data[i])
			i++
			continue
		}
		if bytes.HasPrefix(data[i:], []byte("<!--")) {
			if end := bytes.Index(data[i+4:], []byte("-->")); end >= 0 {
				end += i + 4 + 3
				out = append(out, data[i:end]...)
				i = end
				continue
			}
			out = append(out, data[i:]...)
			break
		}
		if bytes.HasPrefix(data[i:], []byte("<![CDATA[")) {
			if end := bytes.Index(data[i+9:], []byte("]]>")); end >= 0 {
				end += i + 9 + 3
				out = append(out, data[i:end]...)
				i = end
				continue
			}
			out = append(out, data[i:]...)
			break
		}
		if bytes.HasPrefix(data[i:], []byte("<?")) {
			if end := bytes.Index(data[i+2:], []byte("?>")); end >= 0 {
				end += i + 2 + 2
				out = append(out, data[i:end]...)
				i = end
				continue
			}
			out = append(out, data[i:]...)
			break
		}
		if bytes.HasPrefix(data[i:], []byte("<!")) {
			// Directives are rejected by the parser; copy them verbatim so the
			// directive token reaches the decoder unchanged.
			end := bytes.IndexByte(data[i:], '>')
			if end < 0 {
				out = append(out, data[i:]...)
				break
			}
			end += i + 1
			out = append(out, data[i:end]...)
			i = end
			continue
		}
		// Start or end tag. Copy markup while normalizing quoted attribute values.
		out = append(out, '<')
		i++
		var quote byte
		for i < len(data) {
			c := data[i]
			if quote != 0 {
				if c == '&' {
					out = append(out, c)
					i++
					for i < len(data) {
						out = append(out, data[i])
						if data[i] == ';' {
							i++
							break
						}
						if data[i] == quote || data[i] == '<' {
							break
						}
						i++
					}
					continue
				}
				if c == quote {
					out = append(out, c)
					i++
					quote = 0
					continue
				}
				if c == '\r' {
					if i+1 < len(data) && data[i+1] == '\n' {
						i += 2
					} else {
						i++
					}
					out = append(out, ' ')
					continue
				}
				if c == '\n' || c == '\t' {
					out = append(out, ' ')
					i++
					continue
				}
				out = append(out, c)
				i++
				continue
			}
			if c == '"' || c == '\'' {
				quote = c
				out = append(out, c)
				i++
				continue
			}
			out = append(out, c)
			i++
			if c == '>' {
				break
			}
		}
	}
	return out
}

const (
	c14nExc10          = "http://www.w3.org/2001/10/xml-exc-c14n#"
	c14nExc10Comments  = "http://www.w3.org/2001/10/xml-exc-c14n#WithComments"
	c14nIncl10         = "http://www.w3.org/TR/2001/REC-xml-c14n-20010315"
	c14nIncl10Comments = "http://www.w3.org/TR/2001/REC-xml-c14n-20010315#WithComments"
	c14nIncl11         = "http://www.w3.org/2006/12/xml-c14n11"
	c14nIncl11Comments = "http://www.w3.org/2006/12/xml-c14n11#WithComments"
)

type c14nConfig struct {
	exclusive         bool
	withComments      bool
	inclusivePrefixes map[string]bool
}

// canonicalizeSubtree returns the canonical XML serialization of node,
// optionally skipping the enveloped signature node.
func canonicalizeSubtree(node *samlXMLNode, cfg c14nConfig, exclude *samlXMLNode) []byte {
	var buf bytes.Buffer
	rendered := make(map[string]string)
	canonicalizeXMLNode(&buf, node, cfg, exclude, rendered)
	return buf.Bytes()
}

func canonicalizeXMLNode(buf *bytes.Buffer, n *samlXMLNode, cfg c14nConfig, exclude *samlXMLNode, rendered map[string]string) {
	if n == nil || n == exclude {
		return
	}
	if n.comment {
		if cfg.withComments {
			buf.WriteString("<!--")
			buf.WriteString(n.textValue)
			buf.WriteString("-->")
		}
		return
	}
	if n.text {
		writeCanonicalText(buf, n.textValue)
		return
	}
	if !n.element {
		return
	}

	needed := map[string]bool{}
	if cfg.exclusive {
		if n.prefix == "" {
			needed[""] = true
		} else if n.prefix != "xml" {
			needed[n.prefix] = true
		}
		for _, a := range n.attrs {
			if a.prefix != "" && a.prefix != "xml" {
				needed[a.prefix] = true
			}
		}
		for p := range cfg.inclusivePrefixes {
			switch p {
			case "", "#default":
				needed[""] = true
			case "xml":
			default:
				needed[p] = true
			}
		}
	} else {
		for p := range n.ns {
			if p != "xml" {
				needed[p] = true
			}
		}
	}

	type nsDecl struct{ prefix, uri string }
	var decls []nsDecl
	nextRendered := make(map[string]string, len(rendered)+len(needed))
	for k, v := range rendered {
		nextRendered[k] = v
	}
	for p := range needed {
		uri, ok := n.ns[p]
		if p == "" {
			if !ok {
				uri = ""
			}
			prev, had := nextRendered[""]
			if had && prev == uri {
				continue
			}
			if !had && uri == "" {
				continue
			}
			decls = append(decls, nsDecl{prefix: "", uri: uri})
			nextRendered[""] = uri
			continue
		}
		if !ok || uri == "" {
			continue
		}
		if prev, had := nextRendered[p]; had && prev == uri {
			continue
		}
		decls = append(decls, nsDecl{prefix: p, uri: uri})
		nextRendered[p] = uri
	}
	sort.Slice(decls, func(i, j int) bool {
		if decls[i].prefix == "" {
			return decls[j].prefix != ""
		}
		if decls[j].prefix == "" {
			return false
		}
		return decls[i].prefix < decls[j].prefix
	})

	qname := n.local
	if n.prefix != "" {
		qname = n.prefix + ":" + n.local
	}
	buf.WriteByte('<')
	buf.WriteString(qname)
	for _, d := range decls {
		if d.prefix == "" {
			buf.WriteString(" xmlns=\"")
		} else {
			buf.WriteString(" xmlns:")
			buf.WriteString(d.prefix)
			buf.WriteString("=\"")
		}
		writeCanonicalAttr(buf, d.uri)
		buf.WriteByte('"')
	}

	attrs := make([]samlXMLAttr, len(n.attrs))
	copy(attrs, n.attrs)
	sort.Slice(attrs, func(i, j int) bool {
		if attrs[i].uri != attrs[j].uri {
			return attrs[i].uri < attrs[j].uri
		}
		if attrs[i].local != attrs[j].local {
			return attrs[i].local < attrs[j].local
		}
		return attrs[i].prefix < attrs[j].prefix
	})
	for _, a := range attrs {
		buf.WriteByte(' ')
		if a.prefix != "" {
			buf.WriteString(a.prefix)
			buf.WriteByte(':')
		}
		buf.WriteString(a.local)
		buf.WriteString("=\"")
		writeCanonicalAttr(buf, a.value)
		buf.WriteByte('"')
	}
	buf.WriteByte('>')
	for _, c := range n.children {
		canonicalizeXMLNode(buf, c, cfg, exclude, nextRendered)
	}
	buf.WriteString("</")
	buf.WriteString(qname)
	buf.WriteByte('>')
}

func writeCanonicalText(buf *bytes.Buffer, s string) {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '&':
			buf.WriteString("&amp;")
		case '<':
			buf.WriteString("&lt;")
		case '>':
			buf.WriteString("&gt;")
		case '\r':
			buf.WriteString("&#xD;")
		default:
			buf.WriteByte(s[i])
		}
	}
}

func writeCanonicalAttr(buf *bytes.Buffer, s string) {
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '&':
			buf.WriteString("&amp;")
		case '<':
			buf.WriteString("&lt;")
		case '"':
			buf.WriteString("&quot;")
		case '\t':
			buf.WriteString("&#x9;")
		case '\n':
			buf.WriteString("&#xA;")
		case '\r':
			buf.WriteString("&#xD;")
		default:
			buf.WriteByte(s[i])
		}
	}
}
