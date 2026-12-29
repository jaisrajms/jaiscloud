// Package prune empties the data-bearing parts of a JSON document, which is how
// a resources-only export keeps definitions and leaves out contents.
package prune

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// Empty returns doc with the value at each path emptied: objects become {} and
// arrays become []. A path is slash-separated object keys, where "*" visits
// every member of an object or array. The empty path empties doc itself.
//
// Only the levels named by a path are decoded; everything else is carried as raw
// bytes, so numbers stay exact and memory stays close to the document's size.
func Empty(doc []byte, paths ...string) ([]byte, error) {
	if len(paths) == 0 {
		return doc, nil
	}
	if !json.Valid(doc) {
		return nil, fmt.Errorf("prune: invalid JSON document")
	}
	root := json.RawMessage(doc)
	for _, p := range paths {
		var segments []string
		if p != "" {
			segments = strings.Split(p, "/")
		}
		var err error
		if root, err = emptyAt(root, segments); err != nil {
			return nil, fmt.Errorf("prune %q: %w", p, err)
		}
	}
	return root, nil
}

func kind(v json.RawMessage) byte {
	if t := bytes.TrimLeft(v, " \t\r\n"); len(t) > 0 {
		return t[0]
	}
	return 0
}

func emptyAt(node json.RawMessage, path []string) (json.RawMessage, error) {
	if len(path) == 0 {
		switch kind(node) {
		case '{':
			return json.RawMessage("{}"), nil
		case '[':
			return json.RawMessage("[]"), nil
		}
		return node, nil
	}
	key, rest := path[0], path[1:]
	switch kind(node) {
	case '{':
		var m map[string]json.RawMessage
		if err := json.Unmarshal(node, &m); err != nil {
			return nil, err
		}
		for k, child := range m {
			if key != "*" && k != key {
				continue
			}
			out, err := emptyAt(child, rest)
			if err != nil {
				return nil, err
			}
			m[k] = out
		}
		return json.Marshal(m)
	case '[':
		if key != "*" {
			return node, nil
		}
		var a []json.RawMessage
		if err := json.Unmarshal(node, &a); err != nil {
			return nil, err
		}
		for i, child := range a {
			out, err := emptyAt(child, rest)
			if err != nil {
				return nil, err
			}
			a[i] = out
		}
		return json.Marshal(a)
	}
	return node, nil
}
