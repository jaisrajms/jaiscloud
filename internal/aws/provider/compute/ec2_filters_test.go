package compute

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestEC2FilterPatterns(t *testing.T) {
	tests := []struct {
		name    string
		pattern string
		value   string
		want    bool
	}{
		{"empty matches empty", "", "", true},
		{"empty does not match text", "", "a", false},
		{"star matches empty", "a*", "a", true},
		{"suffix star", "a*", "abc", true},
		{"anchored prefix", "a*", "ba", false},
		{"leading star", "*a", "ba", true},
		{"leading star anchored end", "*a", "ab", false},
		{"multiple stars", "a*b*c", "axxbyyc", true},
		{"multiple stars may be empty", "a*b*c", "abc", true},
		{"multiple stars no match", "a*b*c", "ab", false},
		{"question mark exactly one", "app-?", "app-1", true},
		{"question mark not zero", "app-?", "app-", false},
		{"question mark not two", "app-?", "app-22", false},
		{"escaped star literal", `\*`, "*", true},
		{"escaped star not wildcard", `\*`, "abc", false},
		{"escaped question literal", `a\?b`, "a?b", true},
		{"escaped question not wildcard", `a\?b`, "axb", false},
		{"escaped backslash literal", `a\\b`, `a\b`, true},
		{"backslash before ordinary char is literal", `a\b`, `a\b`, true},
		{"trailing backslash is literal", `a\`, `a\`, true},
		{"case sensitive match", "App-*", "App-1", true},
		{"case sensitive mismatch", "App-*", "app-1", false},
		{"dot is literal", "v1.0", "v1.0", true},
		{"dot not wildcard", "v1.0", "v1x0", false},
		{"plus is literal", "a+b", "a+b", true},
		{"plus not regexp quantifier", "a+b", "aab", false},
		{"parenthesis is literal", "a(b)", "a(b)", true},
		{"star matches newline", "a*b", "a\nb", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, compileEC2FilterPattern(tc.pattern).MatchString(tc.value))
		})
	}
}

func TestParseEC2FilterListPreservesFiltersAndValues(t *testing.T) {
	params := map[string]any{
		"Filter.1.Name":    "tag:Name",
		"Filter.1.Value.1": "app-*",
		"Filter.1.Value.2": "web-*",
		"Filter.2.Name":    "tag:Name",
		"Filter.2.Value.1": "*-1",
		"Filter.3.Name":    "description",
		"Filter.3.Value.1": "",
		"Filter.3.Value.2": "nonempty",
		"Filter.3.Value.4": "index-gap",
		"Filter.4.Value.1": "name-without-index-4",
	}

	filters := parseEC2FilterList(params)
	require.Len(t, filters, 3)
	assert.Equal(t, ec2Filter{Name: "tag:Name", Values: []string{"app-*", "web-*"}}, filters[0])
	assert.Equal(t, ec2Filter{Name: "tag:Name", Values: []string{"*-1"}}, filters[1])
	assert.Equal(t, ec2Filter{Name: "description", Values: []string{"", "nonempty"}}, filters[2])
}

func TestMatchSecurityGroupWildcards(t *testing.T) {
	group := securityGroup{
		GroupId:     "sg-1234",
		GroupName:   "app-22",
		VpcId:       "vpc-1",
		Description: "web (prod) 1.0",
		Tags: map[string]string{
			"Name": "app-22",
			"env":  "prod",
		},
	}
	cases := []struct {
		name    string
		filters []ec2Filter
		want    bool
	}{
		{
			name:    "group name pattern",
			filters: []ec2Filter{{Name: "group-name", Values: []string{"app-*"}}},
			want:    true,
		},
		{
			name:    "group id pattern",
			filters: []ec2Filter{{Name: "group-id", Values: []string{"sg-*"}}},
			want:    true,
		},
		{
			name:    "tag value pattern",
			filters: []ec2Filter{{Name: "tag:Name", Values: []string{"app-*"}}},
			want:    true,
		},
		{
			name:    "tag key pattern",
			filters: []ec2Filter{{Name: "tag-key", Values: []string{"*ame"}}},
			want:    true,
		},
		{
			name:    "tag key name is not a pattern",
			filters: []ec2Filter{{Name: "tag:Na*", Values: []string{"app-22"}}},
			want:    false,
		},
		{
			name:    "description regexp metacharacters are literal",
			filters: []ec2Filter{{Name: "description", Values: []string{"web (prod) 1.0"}}},
			want:    true,
		},
		{
			name:    "description regexp metacharacters do not act as regexp",
			filters: []ec2Filter{{Name: "description", Values: []string{"web (prod) 1x0"}}},
			want:    false,
		},
		{
			name:    "values within a filter are ORed",
			filters: []ec2Filter{{Name: "tag:Name", Values: []string{"web-*", "app-*"}}},
			want:    true,
		},
		{
			name: "separate filters are ANDed",
			filters: []ec2Filter{
				{Name: "tag:Name", Values: []string{"app-*"}},
				{Name: "tag:env", Values: []string{"prod"}},
			},
			want: true,
		},
		{
			name: "duplicate filter names are ANDed",
			filters: []ec2Filter{
				{Name: "tag:Name", Values: []string{"app-*"}},
				{Name: "tag:Name", Values: []string{"*-22"}},
			},
			want: true,
		},
		{
			name: "duplicate filter names can fail independently",
			filters: []ec2Filter{
				{Name: "tag:Name", Values: []string{"app-*"}},
				{Name: "tag:Name", Values: []string{"*-23"}},
			},
			want: false,
		},
		{
			name:    "case sensitive",
			filters: []ec2Filter{{Name: "tag:Name", Values: []string{"APP-*"}}},
			want:    false,
		},
		{
			name:    "missing tag",
			filters: []ec2Filter{{Name: "tag:Owner", Values: []string{"*"}}},
			want:    false,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, matchSecurityGroup(group, compileEC2Filters(tc.filters)))
		})
	}
}

func TestValidateEC2FilterList(t *testing.T) {
	assert.NoError(t, validateEC2FilterList([]ec2Filter{{Name: "tag:Name"}, {Name: "vpc-id"}}, "vpc-id"))
	err := validateEC2FilterList([]ec2Filter{{Name: "not-a-filter"}}, "vpc-id")
	assert.Error(t, err)
}
