// Package iamcondition implements the restricted IAM Conditions expression
// profile used by opt-in GCP policy evaluation.
//
// Supported profile (policy version 3):
//
//	variables: resource.service, resource.type, resource.name,
//	           resource.<attribute> (service-supplied), request.time
//	operators: && || ! ( ) == != < <= > >=
//	string:    s.startsWith(prefix), s.endsWith(suffix),
//	           startsWith(s, prefix), endsWith(s, suffix)
//	time:      timestamp("RFC3339"), request.time comparisons
//	literals:  "..." / '...' strings with escapes, true, false
//
// Unsupported syntax or functions fail validation with an error and fail
// closed at evaluation. There is no full CEL dependency.
package iamcondition

import (
	"fmt"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

const (
	MaxExpressionBytes = 4096
	maxASTNodes        = 128
	maxNestingDepth    = 24
	maxCacheEntries    = 1024
)

// ValidationError is a condition parse/validation failure.
type ValidationError struct{ Message string }

func (e *ValidationError) Error() string { return e.Message }

func verr(format string, args ...any) error {
	return &ValidationError{Message: fmt.Sprintf(format, args...)}
}

// Resource describes the resource attributes available to a condition.
type Resource struct {
	Service    string
	Type       string
	Name       string
	Attributes map[string]string
}

// Env is the deterministic evaluation environment.
type Env struct {
	Now      time.Time
	Resource Resource
}

// valueKind distinguishes profile scalar values.
type valueKind uint8

const (
	kindString valueKind = iota + 1
	kindBool
	kindTime
)

type value struct {
	kind valueKind
	str  string
	b    bool
	ts   time.Time
}

type expr interface {
	eval(*Env) (value, error)
}

type literalExpr struct{ v value }

func (e *literalExpr) eval(*Env) (value, error) { return e.v, nil }

type varExpr struct{ root, field string }

func (e *varExpr) eval(env *Env) (value, error) {
	switch e.root {
	case "request":
		if e.field == "time" {
			return value{kind: kindTime, ts: env.Now}, nil
		}
		return value{}, verr("unsupported variable request.%s", e.field)
	case "resource":
		switch e.field {
		case "service":
			return value{kind: kindString, str: env.Resource.Service}, nil
		case "type":
			return value{kind: kindString, str: env.Resource.Type}, nil
		case "name":
			return value{kind: kindString, str: env.Resource.Name}, nil
		default:
			if v, ok := env.Resource.Attributes[e.field]; ok {
				return value{kind: kindString, str: v}, nil
			}
			return value{}, verr("resource attribute %q is not available", e.field)
		}
	default:
		return value{}, verr("unsupported variable %s.%s", e.root, e.field)
	}
}

type notExpr struct{ inner expr }

func (e *notExpr) eval(env *Env) (value, error) {
	v, err := e.inner.eval(env)
	if err != nil {
		return value{}, err
	}
	if v.kind != kindBool {
		return value{}, verr("! requires a boolean operand")
	}
	return value{kind: kindBool, b: !v.b}, nil
}

type logicalExpr struct {
	op          string
	left, right expr
}

func (e *logicalExpr) eval(env *Env) (value, error) {
	l, err := e.left.eval(env)
	if err != nil {
		return value{}, err
	}
	if l.kind != kindBool {
		return value{}, verr("%s requires boolean operands", e.op)
	}
	if e.op == "&&" && !l.b {
		return value{kind: kindBool, b: false}, nil
	}
	if e.op == "||" && l.b {
		return value{kind: kindBool, b: true}, nil
	}
	r, err := e.right.eval(env)
	if err != nil {
		return value{}, err
	}
	if r.kind != kindBool {
		return value{}, verr("%s requires boolean operands", e.op)
	}
	if e.op == "&&" {
		return value{kind: kindBool, b: l.b && r.b}, nil
	}
	return value{kind: kindBool, b: l.b || r.b}, nil
}

type compareExpr struct {
	op          string
	left, right expr
}

func (e *compareExpr) eval(env *Env) (value, error) {
	l, err := e.left.eval(env)
	if err != nil {
		return value{}, err
	}
	r, err := e.right.eval(env)
	if err != nil {
		return value{}, err
	}
	if l.kind != r.kind {
		return value{}, verr("comparison %s requires matching operand types", e.op)
	}
	var cmp int
	switch l.kind {
	case kindString:
		cmp = strings.Compare(l.str, r.str)
	case kindTime:
		switch {
		case l.ts.Before(r.ts):
			cmp = -1
		case l.ts.After(r.ts):
			cmp = 1
		}
	case kindBool:
		if e.op != "==" && e.op != "!=" {
			return value{}, verr("ordering comparison %s is not supported for booleans", e.op)
		}
		cmp = 0
		if l.b != r.b {
			if l.b {
				cmp = 1
			} else {
				cmp = -1
			}
		}
	default:
		return value{}, verr("unsupported operand type")
	}
	var out bool
	switch e.op {
	case "==":
		out = cmp == 0
	case "!=":
		out = cmp != 0
	case "<":
		out = cmp < 0
	case "<=":
		out = cmp <= 0
	case ">":
		out = cmp > 0
	case ">=":
		out = cmp >= 0
	default:
		return value{}, verr("unsupported comparison operator %q", e.op)
	}
	return value{kind: kindBool, b: out}, nil
}

type stringMethodExpr struct {
	method string
	target expr
	arg    expr
}

func (e *stringMethodExpr) eval(env *Env) (value, error) {
	t, err := e.target.eval(env)
	if err != nil {
		return value{}, err
	}
	a, err := e.arg.eval(env)
	if err != nil {
		return value{}, err
	}
	if t.kind != kindString || a.kind != kindString {
		return value{}, verr("%s requires string operands", e.method)
	}
	switch e.method {
	case "startsWith":
		return value{kind: kindBool, b: strings.HasPrefix(t.str, a.str)}, nil
	case "endsWith":
		return value{kind: kindBool, b: strings.HasSuffix(t.str, a.str)}, nil
	default:
		return value{}, verr("unsupported string function %q", e.method)
	}
}

type timestampExpr struct{ arg expr }

func (e *timestampExpr) eval(env *Env) (value, error) {
	v, err := e.arg.eval(env)
	if err != nil {
		return value{}, err
	}
	if v.kind != kindString {
		return value{}, verr("timestamp() requires a string literal")
	}
	ts, err := parseTimestamp(v.str)
	if err != nil {
		return value{}, err
	}
	return value{kind: kindTime, ts: ts}, nil
}

func parseTimestamp(s string) (time.Time, error) {
	ts, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, verr("invalid RFC3339 timestamp %q", s)
	}
	return ts.UTC(), nil
}

// lexer
type tokenKind uint8

const (
	tokEOF tokenKind = iota
	tokIdent
	tokString
	tokLParen
	tokRParen
	tokComma
	tokDot
	tokAnd
	tokOr
	tokNot
	tokEQ
	tokNE
	tokLT
	tokLE
	tokGT
	tokGE
)

type token struct {
	kind tokenKind
	text string
	pos  int
}

func lex(input string) ([]token, error) {
	var out []token
	for i := 0; i < len(input); {
		c := input[i]
		if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
			continue
		}
		switch c {
		case '(':
			out = append(out, token{kind: tokLParen, text: "(", pos: i})
			i++
		case ')':
			out = append(out, token{kind: tokRParen, text: ")", pos: i})
			i++
		case ',':
			out = append(out, token{kind: tokComma, text: ",", pos: i})
			i++
		case '.':
			out = append(out, token{kind: tokDot, text: ".", pos: i})
			i++
		case '&':
			if i+1 < len(input) && input[i+1] == '&' {
				out = append(out, token{kind: tokAnd, text: "&&", pos: i})
				i += 2
			} else {
				return nil, verr("unsupported operator '&' at position %d; use &&", i)
			}
		case '|':
			if i+1 < len(input) && input[i+1] == '|' {
				out = append(out, token{kind: tokOr, text: "||", pos: i})
				i += 2
			} else {
				return nil, verr("unsupported operator '|' at position %d; use ||", i)
			}
		case '!':
			if i+1 < len(input) && input[i+1] == '=' {
				out = append(out, token{kind: tokNE, text: "!=", pos: i})
				i += 2
			} else {
				out = append(out, token{kind: tokNot, text: "!", pos: i})
				i++
			}
		case '=':
			if i+1 < len(input) && input[i+1] == '=' {
				out = append(out, token{kind: tokEQ, text: "==", pos: i})
				i += 2
			} else {
				return nil, verr("unsupported operator '=' at position %d; use ==", i)
			}
		case '<':
			if i+1 < len(input) && input[i+1] == '=' {
				out = append(out, token{kind: tokLE, text: "<=", pos: i})
				i += 2
			} else {
				out = append(out, token{kind: tokLT, text: "<", pos: i})
				i++
			}
		case '>':
			if i+1 < len(input) && input[i+1] == '=' {
				out = append(out, token{kind: tokGE, text: ">=", pos: i})
				i += 2
			} else {
				out = append(out, token{kind: tokGT, text: ">", pos: i})
				i++
			}
		case '"', '\'':
			quote := c
			start := i
			i++
			var b strings.Builder
			closed := false
			for i < len(input) {
				ch := input[i]
				if ch == '\\' {
					if i+1 >= len(input) {
						return nil, verr("unterminated escape in string at position %d", i)
					}
					i++
					switch input[i] {
					case '"', '\'', '\\', '/':
						b.WriteByte(input[i])
						i++
					case 'n':
						b.WriteByte('\n')
						i++
					case 't':
						b.WriteByte('\t')
						i++
					case 'r':
						b.WriteByte('\r')
						i++
					case 'u':
						if i+4 >= len(input) {
							return nil, verr("short unicode escape at position %d", i)
						}
						var r rune
						for k := 1; k <= 4; k++ {
							d := input[i+k]
							var nib byte
							switch {
							case d >= '0' && d <= '9':
								nib = d - '0'
							case d >= 'a' && d <= 'f':
								nib = d - 'a' + 10
							case d >= 'A' && d <= 'F':
								nib = d - 'A' + 10
							default:
								return nil, verr("invalid unicode escape at position %d", i)
							}
							r = r*16 + rune(nib)
						}
						if !utf8.ValidRune(r) {
							return nil, verr("invalid unicode escape at position %d", i)
						}
						b.WriteRune(r)
						i += 5
					default:
						return nil, verr("unsupported string escape \\%c at position %d", input[i], i)
					}
					continue
				}
				if ch == quote {
					i++
					closed = true
					break
				}
				if ch == '\n' || ch == '\r' {
					return nil, verr("unterminated string literal at position %d", start)
				}
				b.WriteByte(ch)
				i++
			}
			if !closed {
				return nil, verr("unterminated string literal at position %d", start)
			}
			out = append(out, token{kind: tokString, text: b.String(), pos: start})
		default:
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_' {
				start := i
				i++
				for i < len(input) {
					d := input[i]
					if (d >= 'a' && d <= 'z') || (d >= 'A' && d <= 'Z') || (d >= '0' && d <= '9') || d == '_' {
						i++
						continue
					}
					break
				}
				out = append(out, token{kind: tokIdent, text: input[start:i], pos: start})
			} else {
				return nil, verr("unsupported character %q at position %d", string(c), i)
			}
		}
	}
	out = append(out, token{kind: tokEOF, pos: len(input)})
	return out, nil
}

type parser struct {
	tokens []token
	pos    int
	nodes  int
}

func (p *parser) node() error {
	p.nodes++
	if p.nodes > maxASTNodes {
		return verr("condition exceeds maximum complexity of %d nodes", maxASTNodes)
	}
	return nil
}

func (p *parser) peek() token { return p.tokens[p.pos] }
func (p *parser) next() token {
	t := p.tokens[p.pos]
	if p.pos < len(p.tokens)-1 {
		p.pos++
	}
	return t
}

func (p *parser) parseExpr(depth int) (expr, error) {
	if depth > maxNestingDepth {
		return nil, verr("condition exceeds maximum nesting depth of %d", maxNestingDepth)
	}
	return p.parseOr(depth)
}

func (p *parser) parseOr(depth int) (expr, error) {
	left, err := p.parseAnd(depth)
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokOr {
		p.next()
		right, err := p.parseAnd(depth)
		if err != nil {
			return nil, err
		}
		if err := p.node(); err != nil {
			return nil, err
		}
		left = &logicalExpr{op: "||", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseAnd(depth int) (expr, error) {
	left, err := p.parseUnary(depth)
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokAnd {
		p.next()
		right, err := p.parseUnary(depth)
		if err != nil {
			return nil, err
		}
		if err := p.node(); err != nil {
			return nil, err
		}
		left = &logicalExpr{op: "&&", left: left, right: right}
	}
	return left, nil
}

func (p *parser) parseUnary(depth int) (expr, error) {
	if p.peek().kind == tokNot {
		p.next()
		inner, err := p.parseUnary(depth + 1)
		if err != nil {
			return nil, err
		}
		if err := p.node(); err != nil {
			return nil, err
		}
		return &notExpr{inner: inner}, nil
	}
	return p.parseComparison(depth)
}

func (p *parser) parseComparison(depth int) (expr, error) {
	left, err := p.parsePostfix(depth)
	if err != nil {
		return nil, err
	}
	switch p.peek().kind {
	case tokEQ, tokNE, tokLT, tokLE, tokGT, tokGE:
		op := p.next().text
		right, err := p.parsePostfix(depth)
		if err != nil {
			return nil, err
		}
		if err := p.node(); err != nil {
			return nil, err
		}
		return &compareExpr{op: op, left: left, right: right}, nil
	}
	return left, nil
}

func (p *parser) parsePostfix(depth int) (expr, error) {
	e, err := p.parsePrimary(depth)
	if err != nil {
		return nil, err
	}
	for p.peek().kind == tokDot {
		// A dot followed by an identifier and '(' is a string method call.
		if p.pos+2 < len(p.tokens) && p.tokens[p.pos+1].kind == tokIdent && p.tokens[p.pos+2].kind == tokLParen {
			p.next() // dot
			name := p.next().text
			p.next() // (
			arg, err := p.parseExpr(depth + 1)
			if err != nil {
				return nil, err
			}
			if p.peek().kind != tokRParen {
				return nil, verr("expected ')' after %s argument", name)
			}
			p.next()
			if name != "startsWith" && name != "endsWith" {
				return nil, verr("unsupported function %q", name)
			}
			if err := p.node(); err != nil {
				return nil, err
			}
			e = &stringMethodExpr{method: name, target: e, arg: arg}
			continue
		}
		return nil, verr("unsupported member access at position %d", p.peek().pos)
	}
	return e, nil
}

func (p *parser) parsePrimary(depth int) (expr, error) {
	t := p.peek()
	switch t.kind {
	case tokLParen:
		p.next()
		e, err := p.parseExpr(depth + 1)
		if err != nil {
			return nil, err
		}
		if p.peek().kind != tokRParen {
			return nil, verr("expected ')' at position %d", p.peek().pos)
		}
		p.next()
		return e, nil
	case tokString:
		p.next()
		if err := p.node(); err != nil {
			return nil, err
		}
		return &literalExpr{v: value{kind: kindString, str: t.text}}, nil
	case tokIdent:
		if t.text == "true" || t.text == "false" {
			p.next()
			if err := p.node(); err != nil {
				return nil, err
			}
			return &literalExpr{v: value{kind: kindBool, b: t.text == "true"}}, nil
		}
		// Function call: timestamp("..."), startsWith(s, p), endsWith(s, s).
		if p.pos+1 < len(p.tokens) && p.tokens[p.pos+1].kind == tokLParen {
			name := p.next().text
			p.next() // (
			if name == "timestamp" {
				arg, err := p.parseExpr(depth + 1)
				if err != nil {
					return nil, err
				}
				if p.peek().kind != tokRParen {
					return nil, verr("expected ')' after timestamp argument")
				}
				p.next()
				lit, ok := arg.(*literalExpr)
				if !ok || lit.v.kind != kindString {
					return nil, verr("timestamp() requires a string literal argument")
				}
				if _, err := parseTimestamp(lit.v.str); err != nil {
					return nil, err
				}
				if err := p.node(); err != nil {
					return nil, err
				}
				return &timestampExpr{arg: arg}, nil
			}
			if name == "startsWith" || name == "endsWith" {
				first, err := p.parseExpr(depth + 1)
				if err != nil {
					return nil, err
				}
				if p.peek().kind != tokComma {
					return nil, verr("%s() requires two arguments", name)
				}
				p.next()
				second, err := p.parseExpr(depth + 1)
				if err != nil {
					return nil, err
				}
				if p.peek().kind != tokRParen {
					return nil, verr("expected ')' after %s arguments", name)
				}
				p.next()
				if err := p.node(); err != nil {
					return nil, err
				}
				return &stringMethodExpr{method: name, target: first, arg: second}, nil
			}
			return nil, verr("unsupported function %q", name)
		}
		// Variable path: root.field
		root := p.next().text
		if p.peek().kind != tokDot {
			return nil, verr("unsupported identifier %q; expected a variable path", root)
		}
		p.next() // dot
		if p.peek().kind != tokIdent {
			return nil, verr("expected field name after %s.", root)
		}
		field := p.next().text
		if p.pos+2 < len(p.tokens) && p.tokens[p.pos].kind == tokDot && p.tokens[p.pos+1].kind == tokIdent && p.tokens[p.pos+2].kind == tokLParen {
			// Handled by parsePostfix as a method on the variable.
		} else if p.peek().kind == tokDot {
			return nil, verr("unsupported variable nesting %s.%s.*", root, field)
		}
		if err := validateVariable(root, field); err != nil {
			return nil, err
		}
		if err := p.node(); err != nil {
			return nil, err
		}
		// The variable expression must pass through parsePostfix for methods;
		// return directly and let parsePostfix loop see the next dot.
		return &varExpr{root: root, field: field}, nil
	default:
		return nil, verr("unexpected token at position %d", t.pos)
	}
}

func validateVariable(root, field string) error {
	switch root {
	case "request":
		if field != "time" {
			return verr("unsupported variable request.%s", field)
		}
	case "resource":
		switch field {
		case "service", "type", "name":
		default:
			if field == "" || strings.ContainsAny(field, ".:") {
				return verr("invalid resource attribute %q", field)
			}
		}
	default:
		return verr("unsupported variable %s.%s", root, field)
	}
	return nil
}

// Compile validates an expression and returns a compiled evaluator.
func Compile(expression string) (func(Env) (bool, error), error) {
	return compileUncached(expression)
}

func compileUncached(expression string) (func(Env) (bool, error), error) {
	if strings.TrimSpace(expression) == "" {
		return nil, verr("condition expression is empty")
	}
	if len(expression) > MaxExpressionBytes {
		return nil, verr("condition expression exceeds %d bytes", MaxExpressionBytes)
	}
	toks, err := lex(expression)
	if err != nil {
		return nil, err
	}
	p := &parser{tokens: toks}
	ast, err := p.parseExpr(0)
	if err != nil {
		return nil, err
	}
	if p.peek().kind != tokEOF {
		return nil, verr("unexpected trailing token %q at position %d", p.peek().text, p.peek().pos)
	}
	return func(env Env) (bool, error) {
		v, err := ast.eval(&env)
		if err != nil {
			return false, err
		}
		if v.kind != kindBool {
			return false, verr("condition expression must evaluate to a boolean")
		}
		return v.b, nil
	}, nil
}

// Validate compiles expression and returns nil when it is inside the profile.
func Validate(expression string) error {
	_, err := Compile(expression)
	return err
}

// compiledCache is a bounded compiled expression cache.
type compiledCache struct {
	mu      sync.RWMutex
	entries map[string]func(Env) (bool, error)
}

var cache = &compiledCache{entries: make(map[string]func(Env) (bool, error))}

func compileCached(expression string) (func(Env) (bool, error), error) {
	cache.mu.RLock()
	fn, ok := cache.entries[expression]
	cache.mu.RUnlock()
	if ok {
		return fn, nil
	}
	fn, err := Compile(expression)
	if err != nil {
		return nil, err
	}
	cache.mu.Lock()
	if len(cache.entries) >= maxCacheEntries {
		cache.entries = make(map[string]func(Env) (bool, error))
	}
	cache.entries[expression] = fn
	cache.mu.Unlock()
	return fn, nil
}

// Evaluate compiles (with a bounded cache) and evaluates expression under env.
// Any evaluation error fails closed with false.
func Evaluate(expression string, env Env) (bool, error) {
	fn, err := compileCached(expression)
	if err != nil {
		return false, err
	}
	return fn(env)
}
