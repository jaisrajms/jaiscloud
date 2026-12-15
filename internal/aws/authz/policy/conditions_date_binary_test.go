package policy

import "testing"

func TestConditionDateOperators(t *testing.T) {
	const key = "aws:CurrentTime"
	cases := []struct {
		name        string
		operator    string
		policyValue any
		context     map[string]any
		wantAllowed bool
		wantError   bool
	}{
		// Date formats: ISO 8601/RFC 3339 with UTC and numeric offsets,
		// fractional seconds, and Unix epoch seconds.
		{"equals iso utc", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"equals iso offset context", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T02:00:00+02:00"}, true, false},
		{"equals iso offset policy", "DateEquals", "2020-01-01T02:00:00+02:00", map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"equals negative offset", "DateEquals", "2020-01-01T00:00:00-05:00", map[string]any{key: "2020-01-01T05:00:00Z"}, true, false},
		{"equals offset without colon", "DateEquals", "2020-01-01T00:00:00+0200", map[string]any{key: "2019-12-31T22:00:00Z"}, true, false},
		{"equals fractional seconds", "DateEquals", "2020-01-01T00:00:00.500Z", map[string]any{key: "2020-01-01T00:00:00.5Z"}, true, false},
		{"equals fractional seconds mismatch", "DateEquals", "2020-01-01T00:00:00.500Z", map[string]any{key: "2020-01-01T00:00:00Z"}, false, false},
		{"equals epoch policy", "DateEquals", "1577836800", map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"equals epoch context", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: "1577836800"}, true, false},
		{"equals negative epoch", "DateEquals", "-1", map[string]any{key: "1969-12-31T23:59:59Z"}, true, false},
		{"equals numeric epoch operands", "DateEquals", 1577836800, map[string]any{key: 1577836800}, true, false},
		{"equals numeric epoch policy vs iso context", "DateEquals", 1577836800, map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"equals mismatch", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:01Z"}, false, false},
		{"equals multiple policy values", "DateEquals", []string{"2019-01-01T00:00:00Z", "2020-01-01T00:00:00Z"}, map[string]any{key: "2020-01-01T02:00:00+02:00"}, true, false},

		// DateNotEquals and missing-key/negated semantics.
		{"not equals different", "DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:01Z"}, true, false},
		{"not equals equal", "DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T02:00:00+02:00"}, false, false},
		{"not equals multiple policy values one matches", "DateNotEquals", []string{"2019-01-01T00:00:00Z", "2020-01-01T00:00:00Z"}, map[string]any{key: "1577836800"}, false, false},
		{"not equals multiple policy values all differ", "DateNotEquals", []string{"2019-01-01T00:00:00Z", "2020-01-01T00:00:00Z"}, map[string]any{key: "2021-01-01T00:00:00Z"}, true, false},
		{"not equals missing key", "DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{}, true, false},
		{"positive equals missing key", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{}, false, false},
		{"positive less than missing key", "DateLessThan", "2020-01-01T00:00:00Z", map[string]any{}, false, false},
		{"for any value not equals missing key", "ForAnyValue:DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{}, false, false},

		// Boundary and ordering comparisons.
		{"less than before", "DateLessThan", "2020-01-01T00:00:00Z", map[string]any{key: "2019-12-31T23:59:59Z"}, true, false},
		{"less than equal", "DateLessThan", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, false, false},
		{"less than offset before", "DateLessThan", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:30:00+01:00"}, true, false},
		{"less than epoch after", "DateLessThan", "1577836800", map[string]any{key: "1577836801"}, false, false},
		{"less than equals boundary", "DateLessThanEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T02:00:00+02:00"}, true, false},
		{"less than equals after", "DateLessThanEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:01Z"}, false, false},
		{"less than equals multiple policy values", "DateLessThanEquals", []string{"2019-01-01T00:00:00Z", "2020-01-01T00:00:00Z"}, map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"greater than after", "DateGreaterThan", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:01Z"}, true, false},
		{"greater than equal", "DateGreaterThan", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, false, false},
		{"greater than epoch before", "DateGreaterThan", "1577836800", map[string]any{key: "1577836799"}, false, false},
		{"greater than equals boundary", "DateGreaterThanEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"greater than equals after", "DateGreaterThanEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2021-01-01T00:00:00Z"}, true, false},
		{"greater than equals before", "DateGreaterThanEquals", "2020-01-01T00:00:00Z", map[string]any{key: "2019-12-31T23:59:59Z"}, false, false},

		// Case-insensitive operator names.
		{"lowercase equals", "dateequals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},
		{"mixed case less than", "DATElessthan", "2020-01-01T00:00:00Z", map[string]any{key: "2019-12-31T23:59:59Z"}, true, false},
		{"mixed case not equals", "DATENOTEQUALS", "2020-01-01T00:00:00Z", map[string]any{key: "2021-01-01T00:00:00Z"}, true, false},
		{"mixed case greater than equals", "dategreaterthanequals", "2020-01-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, true, false},

		// IfExists composition.
		{"equals if exists missing", "DateEqualsIfExists", "2020-01-01T00:00:00Z", map[string]any{}, true, false},
		{"less than if exists missing", "DateLessThanIfExists", "2020-01-01T00:00:00Z", map[string]any{}, true, false},
		{"not equals if exists missing", "DateNotEqualsIfExists", "2020-01-01T00:00:00Z", map[string]any{}, true, false},
		{"less than if exists present mismatch", "DateLessThanIfExists", "2020-01-01T00:00:00Z", map[string]any{key: "2021-01-01T00:00:00Z"}, false, false},
		{"lowercase if exists missing", "dateequalsifexists", "2020-01-01T00:00:00Z", map[string]any{}, true, false},

		// Set qualifier composition.
		{"for all values dates all match", "ForAllValues:DateLessThan", "2020-01-02T00:00:00Z", map[string]any{key: []string{"2020-01-01T00:00:00Z", "2020-01-01T12:00:00Z"}}, true, false},
		{"for all values dates one unmatched", "ForAllValues:DateLessThan", "2020-01-02T00:00:00Z", map[string]any{key: []string{"2020-01-01T00:00:00Z", "2020-01-03T00:00:00Z"}}, false, false},
		{"for all values dates missing", "ForAllValues:DateLessThan", "2020-01-02T00:00:00Z", map[string]any{}, true, false},
		{"for all values not equals all differ", "ForAllValues:DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{key: []string{"2019-01-01T00:00:00Z", "2021-01-01T00:00:00Z"}}, true, false},
		{"for all values not equals one equal", "ForAllValues:DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{key: []string{"2019-01-01T00:00:00Z", "2020-01-01T02:00:00+02:00"}}, false, false},
		{"for any value dates one matches", "ForAnyValue:DateGreaterThan", "2020-01-01T00:00:00Z", map[string]any{key: []string{"2019-12-31T00:00:00Z", "2020-01-01T00:00:01Z"}}, true, false},
		{"for any value dates none match", "ForAnyValue:DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: []string{"2019-01-01T00:00:00Z", "2021-01-01T00:00:00Z"}}, false, false},
		{"for any value dates missing", "ForAnyValue:DateEquals", "2020-01-01T00:00:00Z", map[string]any{}, false, false},
		{"for any value dates if exists missing", "ForAnyValue:DateLessThanIfExists", "2020-01-01T00:00:00Z", map[string]any{}, true, false},

		// Malformed operands fail closed.
		{"malformed policy date equals", "DateEquals", "not-a-date", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"malformed policy date month", "DateLessThan", "2020-13-01T00:00:00Z", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"malformed policy date not equals", "DateNotEquals", "garbage", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"malformed policy date missing key", "DateNotEquals", "garbage", map[string]any{}, false, true},
		{"malformed policy date if exists missing key", "DateLessThanIfExists", "garbage", map[string]any{}, false, true},
		{"malformed policy fractional epoch", "DateGreaterThan", "1577836800.5", map[string]any{key: "1577836800"}, false, true},
		{"malformed policy date missing timezone", "DateEquals", "2020-01-01T00:00:00", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"malformed policy epoch overflow", "DateEquals", "99999999999999999999999", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"unsupported rfc1123 gmt policy format", "DateEquals", "Wed, 01 Jan 2020 00:00:00 GMT", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"unsupported rfc1123 numeric offset policy format", "DateEquals", "Wed, 01 Jan 2020 02:00:00 +0200", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"unsupported rfc822 policy format", "DateEquals", "01 Jan 20 00:00 GMT", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"unsupported rfc850 policy format", "DateEquals", "Wednesday, 01-Jan-20 00:00:00 GMT", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"unsupported ansic policy format", "DateEquals", "Wed Jan  1 00:00:00 2020", map[string]any{key: "2020-01-01T00:00:00Z"}, false, true},
		{"malformed context date equals", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: "not-a-date"}, false, false},
		{"unsupported rfc1123 context format", "DateEquals", "2020-01-01T00:00:00Z", map[string]any{key: "Wed, 01 Jan 2020 00:00:00 GMT"}, false, false},
		{"malformed context date not equals", "DateNotEquals", "2020-01-01T00:00:00Z", map[string]any{key: "not-a-date"}, false, false},
		{"malformed context for all values", "ForAllValues:DateLessThan", "2020-01-01T00:00:00Z", map[string]any{key: []string{"2019-01-01T00:00:00Z", "not-a-date"}}, false, false},
		{"malformed context for any value ignored", "ForAnyValue:DateLessThan", "2020-01-01T00:00:00Z", map[string]any{key: []string{"not-a-date", "2019-01-01T00:00:00Z"}}, true, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision := evaluateCondition(t, tc.operator, key, tc.policyValue, tc.context)
			if decision.Allowed != tc.wantAllowed {
				t.Fatalf("Allowed=%v want %v (decision=%+v)", decision.Allowed, tc.wantAllowed, decision)
			}
			if tc.wantError {
				if decision.EvaluationError == "" {
					t.Fatalf("expected evaluation error, got %+v", decision)
				}
			} else if decision.EvaluationError != "" {
				t.Fatalf("unexpected evaluation error: %+v", decision)
			}
		})
	}
}

func TestConditionBinaryEquals(t *testing.T) {
	const key = "aws:SourceVpc"
	cases := []struct {
		name        string
		operator    string
		policyValue any
		context     map[string]any
		wantAllowed bool
		wantError   bool
	}{
		{"valid base64 match", "BinaryEquals", "aGVsbG8=", map[string]any{key: "aGVsbG8="}, true, false},
		{"valid binary bytes match", "BinaryEquals", "AQIDBA==", map[string]any{key: "AQIDBA=="}, true, false},
		{"unpadded context rejected", "BinaryEquals", "aGVsbG8=", map[string]any{key: "aGVsbG8"}, false, false},
		{"unpadded policy rejected", "BinaryEquals", "aGVsbG8", map[string]any{key: "aGVsbG8="}, false, true},
		{"whitespace context rejected", "BinaryEquals", "aGVsbG8=", map[string]any{key: " aGVsbG8= "}, false, false},
		{"whitespace policy rejected", "BinaryEquals", "aGVsbG8= ", map[string]any{key: "aGVsbG8="}, false, true},
		{"newline context rejected", "BinaryEquals", "aGVsbG8=", map[string]any{key: "aGVsbG8=\n"}, false, false},
		{"newline policy rejected", "BinaryEquals", "aGVs\nbG8=", map[string]any{key: "aGVsbG8="}, false, true},
		{"base64 mismatch", "BinaryEquals", "aGVsbG8=", map[string]any{key: "d29ybGQ="}, false, false},
		{"multiple policy values one matches", "BinaryEquals", []string{"d29ybGQ=", "aGVsbG8="}, map[string]any{key: "aGVsbG8="}, true, false},
		{"missing key", "BinaryEquals", "aGVsbG8=", map[string]any{}, false, false},
		{"if exists missing key", "BinaryEqualsIfExists", "aGVsbG8=", map[string]any{}, true, false},
		{"if exists present mismatch", "BinaryEqualsIfExists", "aGVsbG8=", map[string]any{key: "d29ybGQ="}, false, false},
		{"lowercase operator", "binaryequals", "aGVsbG8=", map[string]any{key: "aGVsbG8="}, true, false},
		{"for all values all match", "ForAllValues:BinaryEquals", []string{"aGVsbG8=", "d29ybGQ="}, map[string]any{key: []string{"aGVsbG8=", "d29ybGQ="}}, true, false},
		{"for all values one unmatched", "ForAllValues:BinaryEquals", []string{"aGVsbG8=", "d29ybGQ="}, map[string]any{key: []string{"aGVsbG8=", "AQIDBA=="}}, false, false},
		{"for all values missing", "ForAllValues:BinaryEquals", "aGVsbG8=", map[string]any{}, true, false},
		{"for any value one matches", "ForAnyValue:BinaryEquals", "d29ybGQ=", map[string]any{key: []string{"aGVsbG8=", "d29ybGQ="}}, true, false},
		{"for any value none match", "ForAnyValue:BinaryEquals", "d29ybGQ=", map[string]any{key: []string{"aGVsbG8=", "AQIDBA=="}}, false, false},
		{"for any value missing", "ForAnyValue:BinaryEquals", "aGVsbG8=", map[string]any{}, false, false},
		{"for any value if exists missing", "ForAnyValue:BinaryEqualsIfExists", "aGVsbG8=", map[string]any{}, true, false},
		{"mixed case set qualifier", "foranyvalue:BINARYEQUALS", "d29ybGQ=", map[string]any{key: []string{"aGVsbG8=", "d29ybGQ="}}, true, false},
		{"malformed context base64", "BinaryEquals", "aGVsbG8=", map[string]any{key: "not base64!!!"}, false, false},
		{"raw bytes context rejected", "BinaryEquals", "AQID", map[string]any{key: "\x01\x02\x03"}, false, false},
		{"malformed policy base64", "BinaryEquals", "not base64!!!", map[string]any{key: "aGVsbG8="}, false, true},
		{"malformed policy base64 missing key", "BinaryEquals", "***", map[string]any{}, false, true},
		{"malformed policy base64 if exists missing key", "BinaryEqualsIfExists", "***", map[string]any{}, false, true},
		{"malformed one of multiple policy values", "BinaryEquals", []string{"aGVsbG8=", "***"}, map[string]any{key: "aGVsbG8="}, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			decision := evaluateCondition(t, tc.operator, key, tc.policyValue, tc.context)
			if decision.Allowed != tc.wantAllowed {
				t.Fatalf("Allowed=%v want %v (decision=%+v)", decision.Allowed, tc.wantAllowed, decision)
			}
			if tc.wantError {
				if decision.EvaluationError == "" {
					t.Fatalf("expected evaluation error, got %+v", decision)
				}
			} else if decision.EvaluationError != "" {
				t.Fatalf("unexpected evaluation error: %+v", decision)
			}
		})
	}
}
