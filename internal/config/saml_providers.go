package config

import (
	"errors"
	"fmt"
	"strings"
)

// parseSAMLProviderEntries parses the comma-separated
// providerArn=<value>,providerArn2=<value> configuration string.
//
// Values may be raw IdP metadata XML (including commas inside attributes,
// comments or text), base64-encoded metadata, or <issuer>|<certificate>. Raw
// XML values are terminated by the closing tag of their root element rather
// than by the next comma. Malformed or empty entries, values, or duplicate
// provider ARNs are rejected instead of being silently dropped.
func parseSAMLProviderEntries(raw string) (map[string]string, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, nil
	}
	out := map[string]string{}
	pos := 0
	for pos < len(raw) {
		pos = skipASCIISpace(raw, pos)
		if pos >= len(raw) {
			break
		}
		if raw[pos] == ',' {
			return nil, errors.New("empty SAML provider entry")
		}
		entryStart := pos
		eq := pos
		for eq < len(raw) && raw[eq] != '=' && raw[eq] != ',' {
			eq++
		}
		if eq >= len(raw) || raw[eq] != '=' {
			return nil, fmt.Errorf("malformed SAML provider entry %q: missing '='", strings.TrimSpace(raw[entryStart:min(len(raw), eq)]))
		}
		key := strings.TrimSpace(raw[pos:eq])
		if key == "" {
			return nil, errors.New("SAML provider ARN must not be empty")
		}
		if _, exists := out[key]; exists {
			return nil, fmt.Errorf("duplicate SAML provider %q", key)
		}
		pos = skipASCIISpace(raw, eq+1)
		if pos >= len(raw) || raw[pos] == ',' {
			return nil, fmt.Errorf("SAML provider %q has an empty value", key)
		}
		var value string
		if raw[pos] == '<' {
			end, err := scanXMLFragmentValue(raw, pos)
			if err != nil {
				return nil, fmt.Errorf("SAML provider %q: %w", key, err)
			}
			value = strings.TrimSpace(raw[pos:end])
			pos = end
		} else {
			valueStart := pos
			for pos < len(raw) && raw[pos] != ',' {
				pos++
			}
			value = strings.TrimSpace(raw[valueStart:pos])
		}
		if value == "" {
			return nil, fmt.Errorf("SAML provider %q has an empty value", key)
		}
		out[key] = value
		pos = skipASCIISpace(raw, pos)
		if pos < len(raw) {
			if raw[pos] != ',' {
				return nil, fmt.Errorf("SAML provider %q: unexpected character %q after value", key, raw[pos])
			}
			pos++
			if skipASCIISpace(raw, pos) >= len(raw) {
				return nil, errors.New("empty SAML provider entry after trailing comma")
			}
		}
	}
	return out, nil
}

func skipASCIISpace(s string, pos int) int {
	for pos < len(s) {
		switch s[pos] {
		case ' ', '\t', '\n', '\r':
			pos++
		default:
			return pos
		}
	}
	return pos
}

// scanXMLFragmentValue returns the byte offset just after the root closing tag
// of the XML document starting at start. It handles leading XML declarations,
// comments/PIs, quoted '>' characters and CDATA sections. Commas inside the
// XML remain part of the value.
func scanXMLFragmentValue(s string, start int) (int, error) {
	pos := start
	depth := 0
	started := false
	for pos < len(s) {
		if s[pos] != '<' {
			pos++
			continue
		}
		switch {
		case strings.HasPrefix(s[pos:], "<!--"):
			end := strings.Index(s[pos+4:], "-->")
			if end < 0 {
				return 0, errors.New("unterminated XML comment")
			}
			pos += 4 + end + 3
		case strings.HasPrefix(s[pos:], "<![CDATA["):
			end := strings.Index(s[pos+9:], "]]>")
			if end < 0 {
				return 0, errors.New("unterminated XML CDATA section")
			}
			pos += 9 + end + 3
		case strings.HasPrefix(s[pos:], "<?"):
			end := strings.Index(s[pos+2:], "?>")
			if end < 0 {
				return 0, errors.New("unterminated XML processing instruction")
			}
			pos += 2 + end + 2
		case strings.HasPrefix(s[pos:], "<!"):
			end, err := findXMLTagEnd(s, pos+2)
			if err != nil {
				return 0, err
			}
			pos = end + 1
		case strings.HasPrefix(s[pos:], "</"):
			end, err := findXMLTagEnd(s, pos+2)
			if err != nil {
				return 0, err
			}
			if !started || depth == 0 {
				return 0, errors.New("unexpected XML end tag")
			}
			depth--
			pos = end + 1
			if depth == 0 {
				return pos, nil
			}
		default:
			end, err := findXMLTagEnd(s, pos+1)
			if err != nil {
				return 0, err
			}
			selfClosing := false
			k := end - 1
			for k > pos && (s[k] == ' ' || s[k] == '\t' || s[k] == '\n' || s[k] == '\r') {
				k--
			}
			if k > pos && s[k] == '/' {
				selfClosing = true
			}
			started = true
			if !selfClosing {
				depth++
			}
			pos = end + 1
			if selfClosing && depth == 0 {
				return pos, nil
			}
		}
	}
	return 0, errors.New("unterminated XML document")
}

func findXMLTagEnd(s string, start int) (int, error) {
	var quote byte
	for pos := start; pos < len(s); pos++ {
		c := s[pos]
		if quote != 0 {
			if c == quote {
				quote = 0
			}
			continue
		}
		if c == '"' || c == '\'' {
			quote = c
			continue
		}
		if c == '>' {
			return pos, nil
		}
	}
	return 0, errors.New("unterminated XML tag")
}
