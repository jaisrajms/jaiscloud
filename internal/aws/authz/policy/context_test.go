package policy

import (
	"testing"
	"time"
)

func TestNewContextValueScalarSlicesAndArrays(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	cases := []struct {
		name  string
		value any
		want  []string
	}{
		{"string slice", []string{"a", "b"}, []string{"a", "b"}},
		{"string array", [2]string{"a", "b"}, []string{"a", "b"}},
		{"int slice", []int{1, 2}, []string{"1", "2"}},
		{"int array", [2]int{1, 2}, []string{"1", "2"}},
		{"float64 slice", []float64{1.5, 2}, []string{"1.5", "2"}},
		{"bool slice", []bool{true, false}, []string{"true", "false"}},
		{"time slice", []time.Time{now}, []string{"2026-01-02T03:04:05Z"}},
		{"time array", [1]time.Time{now}, []string{"2026-01-02T03:04:05Z"}},
		{"typed int64 slice", []int64{-1, 2}, []string{"-1", "2"}},
		{"nested any", []any{"a", []int{1, 2}}, []string{"a", "1", "2"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cv, err := NewContextValue(tc.value)
			if err != nil {
				t.Fatalf("NewContextValue: %v", err)
			}
			if len(cv.Values) != len(tc.want) {
				t.Fatalf("values = %v want %v", cv.Values, tc.want)
			}
			for i := range tc.want {
				if cv.Values[i] != tc.want[i] {
					t.Fatalf("values = %v want %v", cv.Values, tc.want)
				}
			}
		})
	}
}

func TestNewContextValueUnsupported(t *testing.T) {
	for _, value := range []any{struct{}{}, map[string]string{"a": "b"}, []map[string]string{{"a": "b"}}, []byte{1, 2}} {
		if _, err := NewContextValue(value); err == nil {
			t.Fatalf("expected error for %T", value)
		}
	}
}
