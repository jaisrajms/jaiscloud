package athena

import "strings"

// ddlKind identifies the subset of Athena DDL statements the emulator applies
// to the shared Glue catalog. Everything else is accepted as a successful
// no-op (CREATE TABLE included).
type ddlKind int

const (
	ddlNone ddlKind = iota
	ddlCreateDatabase
	ddlDropDatabase
	ddlCreateTable
)

type ddlStatement struct {
	Kind        ddlKind
	Name        string
	IfNotExists bool
	IfExists    bool
	Cascade     bool
	Comment     string
	Location    string
	Properties  map[string]string
}

type ddlToken struct {
	text string
	// kind is 'w' (bare word or backticked identifier), 's' (quoted literal)
	// or 'p' (punctuation).
	kind byte
}

func isKeyword(t ddlToken, kw string) bool {
	return t.kind == 'w' && strings.EqualFold(t.text, kw)
}

func isPunct(t ddlToken, p string) bool {
	return t.kind == 'p' && t.text == p
}

// lexDDL splits a SQL statement into words, quoted strings and punctuation.
// Backticked and double-quoted identifiers are returned as words without their
// quotes; single-quoted literals keep their content and are marked as strings.
func lexDDL(q string) []ddlToken {
	var out []ddlToken
	for i := 0; i < len(q); {
		c := q[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case c == '-' && i+1 < len(q) && q[i+1] == '-':
			for i < len(q) && q[i] != '\n' {
				i++
			}
		case c == ';' || c == '(' || c == ')' || c == ',' || c == '=':
			out = append(out, ddlToken{text: string(c), kind: 'p'})
			i++
		case c == '\'' || c == '"':
			quote := c
			i++
			var sb strings.Builder
			for i < len(q) {
				if q[i] == quote {
					if i+1 < len(q) && q[i+1] == quote {
						sb.WriteByte(quote)
						i += 2
						continue
					}
					i++
					break
				}
				sb.WriteByte(q[i])
				i++
			}
			out = append(out, ddlToken{text: sb.String(), kind: 's'})
		case c == '`':
			i++
			start := i
			for i < len(q) && q[i] != '`' {
				i++
			}
			out = append(out, ddlToken{text: q[start:i], kind: 'w'})
			if i < len(q) {
				i++
			}
		default:
			start := i
			for i < len(q) {
				r := q[i]
				if r == ' ' || r == '\t' || r == '\n' || r == '\r' ||
					r == '(' || r == ')' || r == ',' || r == '=' || r == ';' ||
					r == '\'' || r == '"' || r == '`' {
					break
				}
				i++
			}
			if i == start {
				i++
			}
			out = append(out, ddlToken{text: q[start:i], kind: 'w'})
		}
	}
	return out
}

// parseDDL recognises CREATE/DROP DATABASE (and CREATE TABLE as a no-op).
// It is deliberately tolerant: unknown trailing clauses are skipped so a
// Terraform-generated CREATE DATABASE with TBLPROPERTIES still applies.
func parseDDL(query string) (ddlStatement, bool) {
	ts := lexDDL(query)
	if len(ts) < 2 || ts[0].kind != 'w' {
		return ddlStatement{}, false
	}
	switch {
	case isKeyword(ts[0], "CREATE"):
		return parseCreateDDL(ts)
	case isKeyword(ts[0], "DROP"):
		return parseDropDDL(ts)
	}
	return ddlStatement{}, false
}

func parseCreateDDL(ts []ddlToken) (ddlStatement, bool) {
	i := 1
	if i+1 < len(ts) && isKeyword(ts[i], "OR") && isKeyword(ts[i+1], "REPLACE") {
		i += 2
	}
	if i >= len(ts) {
		return ddlStatement{}, false
	}
	if isKeyword(ts[i], "DATABASE") || isKeyword(ts[i], "SCHEMA") {
		return parseCreateDatabase(ts, i+1)
	}
	// CREATE [EXTERNAL|TEMPORARY|TRANSIENT] TABLE ... is accepted as a no-op.
	for i < len(ts) && (isKeyword(ts[i], "EXTERNAL") || isKeyword(ts[i], "TEMPORARY") || isKeyword(ts[i], "TRANSIENT")) {
		i++
	}
	if i < len(ts) && isKeyword(ts[i], "TABLE") {
		return ddlStatement{Kind: ddlCreateTable}, true
	}
	return ddlStatement{}, false
}

func parseCreateDatabase(ts []ddlToken, i int) (ddlStatement, bool) {
	st := ddlStatement{Kind: ddlCreateDatabase, Properties: map[string]string{}}
	if i+2 < len(ts) && isKeyword(ts[i], "IF") && isKeyword(ts[i+1], "NOT") && isKeyword(ts[i+2], "EXISTS") {
		st.IfNotExists = true
		i += 3
	}
	if i >= len(ts) {
		return ddlStatement{}, false
	}
	st.Name = ts[i].text
	i++
	for i < len(ts) {
		switch {
		case isKeyword(ts[i], "COMMENT") && i+1 < len(ts):
			st.Comment = ts[i+1].text
			i += 2
		case isKeyword(ts[i], "LOCATION") && i+1 < len(ts):
			st.Location = ts[i+1].text
			i += 2
		case isKeyword(ts[i], "WITH") && i+1 < len(ts) && isKeyword(ts[i+1], "DBPROPERTIES"):
			props, next := parseDBProperties(ts, i+2)
			for k, v := range props {
				st.Properties[k] = v
			}
			i = next
		default:
			i++
		}
	}
	return st, true
}

func parseDBProperties(ts []ddlToken, i int) (map[string]string, int) {
	props := map[string]string{}
	if i >= len(ts) || !isPunct(ts[i], "(") {
		return props, i
	}
	i++
	for i < len(ts) && !isPunct(ts[i], ")") {
		key := ts[i].text
		i++
		if i < len(ts) && isPunct(ts[i], "=") {
			i++
		}
		if i >= len(ts) {
			break
		}
		props[key] = ts[i].text
		i++
		if i < len(ts) && isPunct(ts[i], ",") {
			i++
		}
	}
	if i < len(ts) && isPunct(ts[i], ")") {
		i++
	}
	return props, i
}

func parseDropDDL(ts []ddlToken) (ddlStatement, bool) {
	i := 1
	if i >= len(ts) || (!isKeyword(ts[i], "DATABASE") && !isKeyword(ts[i], "SCHEMA")) {
		return ddlStatement{}, false
	}
	i++
	st := ddlStatement{Kind: ddlDropDatabase}
	if i+1 < len(ts) && isKeyword(ts[i], "IF") && isKeyword(ts[i+1], "EXISTS") {
		st.IfExists = true
		i += 2
	}
	if i >= len(ts) {
		return ddlStatement{}, false
	}
	st.Name = ts[i].text
	i++
	for ; i < len(ts); i++ {
		if isKeyword(ts[i], "CASCADE") {
			st.Cascade = true
		}
	}
	return st, true
}
