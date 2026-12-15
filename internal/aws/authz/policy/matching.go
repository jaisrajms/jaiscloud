package policy

import (
	"strings"
)

// globMatch matches a string against an AWS wildcard pattern supporting '*'
// (any sequence) and '?' (one character). It runs in linear time and never
// recurses, so hostile patterns cannot overflow the stack.
func globMatch(pattern, value string) bool {
	pi, vi := 0, 0
	star := -1
	match := 0
	for vi < len(value) {
		switch {
		case pi < len(pattern) && (pattern[pi] == '?' || pattern[pi] == value[vi]):
			pi++
			vi++
		case pi < len(pattern) && pattern[pi] == '*':
			star = pi
			match = vi
			pi++
		case star != -1:
			pi = star + 1
			match++
			vi = match
		default:
			return false
		}
	}
	for pi < len(pattern) && pattern[pi] == '*' {
		pi++
	}
	return pi == len(pattern)
}

func globMatchFold(pattern, value string) bool {
	return globMatch(strings.ToLower(pattern), strings.ToLower(value))
}

func actionMatches(patterns []string, action string) bool {
	target := strings.ToLower(action)
	for _, pattern := range patterns {
		if globMatch(strings.ToLower(pattern), target) {
			return true
		}
	}
	return false
}

// expandPolicyVariables replaces ${aws:...} variables (and optional defaults)
// in a policy string using the request condition context.
func expandPolicyVariables(input string, ctx ConditionContext, enabled bool) string {
	if !enabled || !strings.Contains(input, "${") {
		return input
	}
	var out strings.Builder
	out.Grow(len(input))
	for i := 0; i < len(input); {
		if strings.HasPrefix(input[i:], "$${") {
			out.WriteString("${")
			i += 3
			continue
		}
		if !strings.HasPrefix(input[i:], "${") {
			out.WriteByte(input[i])
			i++
			continue
		}
		end := strings.IndexByte(input[i+2:], '}')
		if end < 0 {
			out.WriteString(input[i:])
			break
		}
		expr := input[i+2 : i+2+end]
		i = i + 2 + end + 1
		out.WriteString(expandVariableExpr(expr, ctx))
	}
	return out.String()
}

func expandVariableExpr(expr string, ctx ConditionContext) string {
	switch strings.TrimSpace(expr) {
	case "*":
		return "*"
	case "?":
		return "?"
	case "$":
		return "$"
	}
	key, defaultValue := splitVariableDefault(expr)
	key = strings.TrimSpace(key)
	if key == "" {
		return ""
	}
	if cv, ok := lookupContext(ctx, key); ok && len(cv.Values) > 0 {
		return cv.Values[0]
	}
	return defaultValue
}

func splitVariableDefault(expr string) (string, string) {
	inQuote := byte(0)
	for i := 0; i < len(expr); i++ {
		c := expr[i]
		if inQuote != 0 {
			if c == inQuote {
				inQuote = 0
			}
			continue
		}
		if c == '\'' || c == '"' {
			inQuote = c
			continue
		}
		if c == ',' {
			key := expr[:i]
			def := strings.TrimSpace(expr[i+1:])
			if len(def) >= 2 {
				if (def[0] == '\'' && def[len(def)-1] == '\'') ||
					(def[0] == '"' && def[len(def)-1] == '"') {
					def = def[1 : len(def)-1]
				}
			}
			return key, def
		}
	}
	return expr, ""
}
