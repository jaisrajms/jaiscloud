package prune

import "testing"

func TestEmpty(t *testing.T) {
	const doc = `{"keep":{"n":9007199254740993},"items":{"a":{"x":1}},"scopes":[{"data":{"q":{"u":[1]},"seq":2}}]}`
	for _, tc := range []struct {
		name  string
		paths []string
		want  string
	}{
		{"object", []string{"items"}, `{"items":{},"keep":{"n":9007199254740993},"scopes":[{"data":{"q":{"u":[1]},"seq":2}}]}`},
		{"each member", []string{"items/*"}, `{"items":{"a":{}},"keep":{"n":9007199254740993},"scopes":[{"data":{"q":{"u":[1]},"seq":2}}]}`},
		{"through array", []string{"scopes/*/data/q/*"}, `{"items":{"a":{"x":1}},"keep":{"n":9007199254740993},"scopes":[{"data":{"q":{"u":[]},"seq":2}}]}`},
		{"missing path", []string{"absent/*/x"}, `{"items":{"a":{"x":1}},"keep":{"n":9007199254740993},"scopes":[{"data":{"q":{"u":[1]},"seq":2}}]}`},
		{"whole document", []string{""}, `{}`},
	} {
		got, err := Empty([]byte(doc), tc.paths...)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(got) != tc.want {
			t.Errorf("%s: got %s want %s", tc.name, got, tc.want)
		}
	}
}
