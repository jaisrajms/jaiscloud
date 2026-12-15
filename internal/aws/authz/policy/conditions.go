package policy

import (
	"fmt"
	"math/big"
	"net"
	"strconv"
	"strings"
)

// ConditionError reports a condition that could not be evaluated, most
// commonly an unsupported operator. Evaluators fail closed on condition errors.
type ConditionError struct {
	Operator string
	Key      string
	Reason   string
}

func (e *ConditionError) Error() string {
	return fmt.Sprintf("condition %q on key %q: %s", e.Operator, e.Key, e.Reason)
}

type parsedOperator struct {
	qualifier string
	base      string
	ifExists  bool
	negative  bool
}

var canonicalOperators = map[string]struct {
	name     string
	negative bool
}{
	"stringequals":              {"StringEquals", false},
	"stringnotequals":           {"StringNotEquals", true},
	"stringequalsignorecase":    {"StringEqualsIgnoreCase", false},
	"stringnotequalsignorecase": {"StringNotEqualsIgnoreCase", true},
	"stringlike":                {"StringLike", false},
	"stringnotlike":             {"StringNotLike", true},
	"numericequals":             {"NumericEquals", false},
	"numericnotequals":          {"NumericNotEquals", true},
	"numericlessthan":           {"NumericLessThan", false},
	"numericlessthanequals":     {"NumericLessThanEquals", false},
	"numericgreaterthan":        {"NumericGreaterThan", false},
	"numericgreaterthanequals":  {"NumericGreaterThanEquals", false},
	"arnequals":                 {"ARNEquals", false},
	"arnnotequals":              {"ARNNotEquals", true},
	"arnlike":                   {"ARNLike", false},
	"arnnotlike":                {"ARNNotLike", true},
	"bool":                      {"Bool", false},
	"null":                      {"Null", false},
	"ipaddress":                 {"IpAddress", false},
	"notipaddress":              {"NotIpAddress", true},
}

func parseConditionOperator(op string) (parsedOperator, error) {
	raw := strings.TrimSpace(op)
	if raw == "" {
		return parsedOperator{}, &ConditionError{Operator: op, Reason: "empty operator"}
	}
	var result parsedOperator
	if i := strings.IndexByte(raw, ':'); i >= 0 {
		qualifier := strings.ToLower(strings.TrimSpace(raw[:i]))
		switch qualifier {
		case "forallvalues":
			result.qualifier = "ForAllValues"
		case "foranyvalue":
			result.qualifier = "ForAnyValue"
		default:
			return parsedOperator{}, &ConditionError{Operator: op, Reason: "unsupported set qualifier"}
		}
		raw = strings.TrimSpace(raw[i+1:])
		if raw == "" {
			return parsedOperator{}, &ConditionError{Operator: op, Reason: "missing operator after set qualifier"}
		}
	}
	const ifExistsSuffix = "IfExists"
	if len(raw) >= len(ifExistsSuffix) && strings.EqualFold(raw[len(raw)-len(ifExistsSuffix):], ifExistsSuffix) {
		result.ifExists = true
		raw = strings.TrimSpace(raw[:len(raw)-len(ifExistsSuffix)])
		if raw == "" {
			return parsedOperator{}, &ConditionError{Operator: op, Reason: "missing operator before IfExists"}
		}
	}
	entry, ok := canonicalOperators[strings.ToLower(raw)]
	if !ok {
		return parsedOperator{}, &ConditionError{Operator: op, Reason: "unsupported condition operator"}
	}
	result.base = entry.name
	result.negative = entry.negative
	if result.base == "Null" {
		if result.ifExists {
			return parsedOperator{}, &ConditionError{Operator: op, Reason: "Null does not support IfExists"}
		}
		if result.qualifier != "" {
			return parsedOperator{}, &ConditionError{Operator: op, Reason: "Null does not support set qualifiers"}
		}
	}
	return result, nil
}

func evalConditionEntry(entry ConditionEntry, ctx ConditionContext, expander func(string) string, missing map[string]string) (bool, error) {
	op, err := parseConditionOperator(entry.Operator)
	if err != nil {
		if ce, ok := err.(*ConditionError); ok && ce.Key == "" {
			ce.Key = entry.Key
		}
		return false, err
	}
	policyValues := make([]string, len(entry.Values))
	for i, value := range entry.Values {
		policyValues[i] = expander(value)
	}
	cv, present := lookupContext(ctx, entry.Key)
	if !present && missing != nil {
		missing[strings.ToLower(entry.Key)] = entry.Key
	}
	ctxValues := cv.Values

	if op.base == "Null" {
		isNull := !present || len(ctxValues) == 0
		for _, policyValue := range policyValues {
			expected, ok := parseBoolString(policyValue)
			if !ok {
				continue
			}
			if expected == isNull {
				return true, nil
			}
		}
		return false, nil
	}

	if !present || len(ctxValues) == 0 {
		if op.qualifier == "ForAllValues" || op.ifExists {
			return true, nil
		}
		// Negated single-value operators evaluate true when the context key is
		// absent (used by Deny guardrails). Set qualifiers are handled above.
		if op.qualifier == "" && op.negative {
			return true, nil
		}
		return false, nil
	}

	wrapError := func(err error) error {
		if err == nil {
			return nil
		}
		return &ConditionError{Operator: entry.Operator, Key: entry.Key, Reason: err.Error()}
	}

	switch op.qualifier {
	case "ForAllValues":
		for _, ctxValue := range ctxValues {
			ok, err := matchesConditionValue(op, ctxValue, policyValues)
			if err != nil {
				return false, wrapError(err)
			}
			if !ok {
				return false, nil
			}
		}
		return true, nil
	case "ForAnyValue":
		for _, ctxValue := range ctxValues {
			ok, err := matchesConditionValue(op, ctxValue, policyValues)
			if err != nil {
				return false, wrapError(err)
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	default:
		if op.negative {
			for _, ctxValue := range ctxValues {
				ok, err := matchesConditionValue(op, ctxValue, policyValues)
				if err != nil {
					return false, wrapError(err)
				}
				if !ok {
					return false, nil
				}
			}
			return true, nil
		}
		for _, ctxValue := range ctxValues {
			ok, err := matchesConditionValue(op, ctxValue, policyValues)
			if err != nil {
				return false, wrapError(err)
			}
			if ok {
				return true, nil
			}
		}
		return false, nil
	}
}

func matchesConditionValue(op parsedOperator, ctxValue string, policyValues []string) (bool, error) {
	switch op.base {
	case "StringEquals":
		return anyString(policyValues, func(pv string) bool { return ctxValue == pv }), nil
	case "StringNotEquals":
		return !anyString(policyValues, func(pv string) bool { return ctxValue == pv }), nil
	case "StringEqualsIgnoreCase":
		return anyString(policyValues, func(pv string) bool { return strings.EqualFold(ctxValue, pv) }), nil
	case "StringNotEqualsIgnoreCase":
		return !anyString(policyValues, func(pv string) bool { return strings.EqualFold(ctxValue, pv) }), nil
	case "StringLike":
		return anyString(policyValues, func(pv string) bool { return globMatch(pv, ctxValue) }), nil
	case "StringNotLike":
		return !anyString(policyValues, func(pv string) bool { return globMatch(pv, ctxValue) }), nil
	case "NumericEquals", "NumericNotEquals", "NumericLessThan", "NumericLessThanEquals",
		"NumericGreaterThan", "NumericGreaterThanEquals":
		return matchesNumeric(op.base, ctxValue, policyValues)
	case "ARNEquals", "ARNNotEquals", "ARNLike", "ARNNotLike":
		return matchesARN(op.base, ctxValue, policyValues)
	case "Bool":
		ctxBool, ok := parseBoolString(ctxValue)
		if !ok {
			return false, nil
		}
		for _, pv := range policyValues {
			policyBool, ok := parseBoolString(pv)
			if ok && ctxBool == policyBool {
				return true, nil
			}
		}
		return false, nil
	case "IpAddress", "NotIpAddress":
		ip := net.ParseIP(strings.TrimSpace(ctxValue))
		if ip == nil {
			return false, nil
		}
		inRange := false
		for _, pv := range policyValues {
			if ipMatchesPolicyValue(ip, strings.TrimSpace(pv)) {
				inRange = true
				break
			}
		}
		if op.base == "NotIpAddress" {
			return !inRange, nil
		}
		return inRange, nil
	}
	return false, nil
}

func anyString(values []string, pred func(string) bool) bool {
	for _, value := range values {
		if pred(value) {
			return true
		}
	}
	return false
}

func parseBoolString(s string) (bool, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

func parseNumber(s string) (*big.Rat, bool) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return nil, false
	}
	if r, ok := new(big.Rat).SetString(trimmed); ok {
		return r, true
	}
	if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
		if r := new(big.Rat).SetFloat64(f); r != nil {
			return r, true
		}
	}
	return nil, false
}

func matchesNumeric(operator, ctxValue string, policyValues []string) (bool, error) {
	ctxNum, ok := parseNumber(ctxValue)
	if !ok {
		return false, nil
	}
	policyNums := make([]*big.Rat, 0, len(policyValues))
	for _, pv := range policyValues {
		pvNum, ok := parseNumber(pv)
		if !ok {
			return false, fmt.Errorf("invalid numeric condition value %q", pv)
		}
		policyNums = append(policyNums, pvNum)
	}
	switch operator {
	case "NumericEquals":
		for _, pvNum := range policyNums {
			if ctxNum.Cmp(pvNum) == 0 {
				return true, nil
			}
		}
		return false, nil
	case "NumericNotEquals":
		for _, pvNum := range policyNums {
			if ctxNum.Cmp(pvNum) == 0 {
				return false, nil
			}
		}
		return true, nil
	case "NumericLessThan":
		for _, pvNum := range policyNums {
			if ctxNum.Cmp(pvNum) < 0 {
				return true, nil
			}
		}
		return false, nil
	case "NumericLessThanEquals":
		for _, pvNum := range policyNums {
			if ctxNum.Cmp(pvNum) <= 0 {
				return true, nil
			}
		}
		return false, nil
	case "NumericGreaterThan":
		for _, pvNum := range policyNums {
			if ctxNum.Cmp(pvNum) > 0 {
				return true, nil
			}
		}
		return false, nil
	case "NumericGreaterThanEquals":
		for _, pvNum := range policyNums {
			if ctxNum.Cmp(pvNum) >= 0 {
				return true, nil
			}
		}
		return false, nil
	}
	return false, nil
}

func splitARN(value string) ([]string, bool) {
	if !strings.HasPrefix(value, "arn:") {
		return nil, false
	}
	parts := strings.SplitN(value, ":", 6)
	if len(parts) != 6 || parts[0] != "arn" {
		return nil, false
	}
	return parts, true
}

func matchesARN(operator, ctxValue string, policyValues []string) (bool, error) {
	ctxParts, ok := splitARN(ctxValue)
	if !ok {
		return false, nil
	}
	policyParts := make([][]string, 0, len(policyValues))
	for _, pv := range policyValues {
		pvParts, ok := splitARN(pv)
		if !ok {
			return false, fmt.Errorf("invalid ARN condition value %q", pv)
		}
		policyParts = append(policyParts, pvParts)
	}
	switch operator {
	case "ARNEquals", "ARNLike":
		for _, pvParts := range policyParts {
			if arnPartsLike(ctxParts, pvParts) {
				return true, nil
			}
		}
		return false, nil
	case "ARNNotEquals", "ARNNotLike":
		for _, pvParts := range policyParts {
			if arnPartsLike(ctxParts, pvParts) {
				return false, nil
			}
		}
		return true, nil
	}
	return false, nil
}

func arnPartsLike(a, b []string) bool {
	for i := range a {
		if !globMatch(b[i], a[i]) {
			return false
		}
	}
	return true
}

func ipMatchesPolicyValue(ip net.IP, value string) bool {
	if value == "" {
		return false
	}
	if strings.Contains(value, "/") {
		_, network, err := net.ParseCIDR(value)
		if err != nil {
			return false
		}
		return network.Contains(ip)
	}
	policyIP := net.ParseIP(value)
	if policyIP == nil {
		return false
	}
	return policyIP.Equal(ip)
}
