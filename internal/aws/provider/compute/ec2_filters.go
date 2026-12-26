package compute

import (
	"fmt"
	"net/http"
	"regexp"
	"strings"
	"unicode/utf8"

	"jaiscloud/internal/model"
)

// ec2Filter is one Filter.N entry. Filters are kept as a list rather than a
// map because AWS ANDs separate filters, including two filters with the same
// name; only values within one filter are ORed.
type ec2Filter struct {
	Name   string
	Values []string
}

// parseEC2FilterList parses Filter.N.Name and Filter.N.Value.M while
// preserving duplicate names and empty string values.
func parseEC2FilterList(params map[string]any) []ec2Filter {
	var filters []ec2Filter
	for i := 1; ; i++ {
		nameKey := fmt.Sprintf("Filter.%d.Name", i)
		if _, ok := params[nameKey]; !ok {
			break
		}
		name := strParam(params, nameKey)
		if name == "" {
			break
		}
		f := ec2Filter{Name: name}
		for j := 1; ; j++ {
			valueKey := fmt.Sprintf("Filter.%d.Value.%d", i, j)
			if _, ok := params[valueKey]; !ok {
				break
			}
			f.Values = append(f.Values, strParam(params, valueKey))
		}
		filters = append(filters, f)
	}
	return filters
}

// compileEC2FilterPattern turns an EC2 filter value into an anchored,
// case-sensitive match. '*' matches zero or more characters, '?' matches
// exactly one character, and a backslash escapes '*', '?' or another
// backslash. Every other character, including regexp metacharacters, is
// literal. The pattern is compiled once per request, not once per resource.
func compileEC2FilterPattern(pattern string) *regexp.Regexp {
	var b strings.Builder
	// (?s) makes '.' match newlines too; \A and \z anchor the whole string.
	b.WriteString(`(?s)\A`)
	for i := 0; i < len(pattern); {
		r, size := utf8.DecodeRuneInString(pattern[i:])
		i += size
		switch r {
		case '*':
			b.WriteString(`.*`)
		case '?':
			b.WriteString(`.`)
		case '\\':
			if i < len(pattern) {
				next, nextSize := utf8.DecodeRuneInString(pattern[i:])
				if next == '*' || next == '?' || next == '\\' {
					b.WriteString(regexp.QuoteMeta(string(next)))
					i += nextSize
					continue
				}
			}
			b.WriteString(`\\`)
		default:
			b.WriteString(regexp.QuoteMeta(string(r)))
		}
	}
	b.WriteString(`\z`)
	return regexp.MustCompile(b.String())
}

type ec2FilterMatcher struct {
	name     string
	patterns []*regexp.Regexp
}

func compileEC2Filters(filters []ec2Filter) []ec2FilterMatcher {
	compiled := make([]ec2FilterMatcher, 0, len(filters))
	for _, f := range filters {
		m := ec2FilterMatcher{name: f.Name, patterns: make([]*regexp.Regexp, 0, len(f.Values))}
		for _, value := range f.Values {
			m.patterns = append(m.patterns, compileEC2FilterPattern(value))
		}
		compiled = append(compiled, m)
	}
	return compiled
}

// matches reports whether any value of this filter matches s (OR).
func (m ec2FilterMatcher) matches(s string) bool {
	for _, pattern := range m.patterns {
		if pattern.MatchString(s) {
			return true
		}
	}
	return false
}

// validateEC2FilterList rejects filter names the operation does not support
// while preserving duplicate entries for matching.
func validateEC2FilterList(filters []ec2Filter, supported ...string) error {
	allowed := make(map[string]bool, len(supported))
	for _, name := range supported {
		allowed[name] = true
	}
	for _, f := range filters {
		if strings.HasPrefix(f.Name, "tag:") || allowed[f.Name] {
			continue
		}
		return model.NewProviderError("InvalidParameterValue",
			fmt.Sprintf("The filter '%s' is invalid", f.Name), http.StatusBadRequest)
	}
	return nil
}

// matchEC2TagFilter evaluates tag:<key> and tag-key filters. It returns
// handled=false for non-tag filter names so callers can evaluate those.
func matchEC2TagFilter(tags map[string]string, f ec2FilterMatcher) (handled, matched bool) {
	switch {
	case strings.HasPrefix(f.name, "tag:"):
		value, ok := tags[f.name[4:]]
		return true, ok && f.matches(value)
	case f.name == "tag-key":
		for key := range tags {
			if f.matches(key) {
				return true, true
			}
		}
		return true, false
	default:
		return false, false
	}
}
