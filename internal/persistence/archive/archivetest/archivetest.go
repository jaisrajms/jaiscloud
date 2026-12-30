// Package archivetest reads, builds and rewrites snapshot archives in tests.
package archivetest

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"

	"jaiscloud/internal/persistence/archive"
	"jaiscloud/internal/persistence/version"
)

// Entry is one archive entry.
type Entry struct {
	Name string
	Data []byte
}

// Read verifies an archive and returns its manifest and entries in order.
func Read(body []byte) (archive.Manifest, []Entry, error) {
	ar, err := archive.NewReader(bytes.NewReader(body), 0)
	if err != nil {
		return archive.Manifest{}, nil, err
	}
	defer ar.Close()
	var out []Entry
	for {
		name, _, err := ar.Next()
		if errors.Is(err, io.EOF) {
			return ar.Manifest, out, nil
		}
		if err != nil {
			return ar.Manifest, nil, err
		}
		data, err := io.ReadAll(ar)
		if err != nil {
			return ar.Manifest, nil, err
		}
		out = append(out, Entry{Name: name, Data: data})
	}
}

// Write builds an archive from a manifest and entries.
func Write(m archive.Manifest, entries []Entry) ([]byte, error) {
	var buf bytes.Buffer
	aw, err := archive.NewWriter(&buf, m)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if err := aw.WriteBytes(e.Name, e.Data); err != nil {
			return nil, err
		}
	}
	if err := aw.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// storeOf names the store an entry belongs to, or "" for blobs and data planes.
func storeOf(name string) string {
	if rest, ok := strings.CutPrefix(name, "stores/"); ok {
		return strings.TrimSuffix(rest, ".json")
	}
	if rest, ok := strings.CutPrefix(name, "tables/"); ok {
		store, _, _ := strings.Cut(rest, "/")
		return store
	}
	return ""
}

// Envelope summarises an archive: identity from the manifest and one key per
// store. Memory-backed stores carry their document; table-backed ones are nil.
func Envelope(body []byte) (version.Envelope, error) {
	m, entries, err := Read(body)
	if err != nil {
		return version.Envelope{}, err
	}
	env := version.Envelope{
		SchemaVersion:  m.Format,
		InstanceID:     m.InstanceID,
		Cloud:          m.Cloud,
		Region:         m.Region,
		AccountID:      m.AccountID,
		CreatedAt:      m.CreatedAt,
		KEKFingerprint: m.KEKFingerprint,
		Stores:         map[string]json.RawMessage{},
	}
	for _, e := range entries {
		store := storeOf(e.Name)
		if store == "" {
			continue
		}
		if strings.HasPrefix(e.Name, "stores/") {
			env.Stores[store] = e.Data
		} else if _, ok := env.Stores[store]; !ok {
			env.Stores[store] = nil
		}
	}
	return env, nil
}

// Build makes an archive of memory-backed store documents.
func Build(env version.Envelope) ([]byte, error) {
	var entries []Entry
	for name, data := range env.Stores {
		entries = append(entries, Entry{Name: "stores/" + name + ".json", Data: data})
	}
	slices.SortFunc(entries, func(a, b Entry) int { return strings.Compare(a.Name, b.Name) })
	return Write(manifestOf(env), entries)
}

func manifestOf(env version.Envelope) archive.Manifest {
	return archive.Manifest{
		Format:         env.SchemaVersion,
		Cloud:          env.Cloud,
		InstanceID:     env.InstanceID,
		Region:         env.Region,
		AccountID:      env.AccountID,
		CreatedAt:      env.CreatedAt,
		KEKFingerprint: env.KEKFingerprint,
	}
}

// Rewrite applies mutate to the archive's envelope. Removing a store drops its
// entries; everything else is preserved.
func Rewrite(body []byte, mutate func(*version.Envelope)) ([]byte, error) {
	env, err := Envelope(body)
	if err != nil {
		return nil, err
	}
	_, entries, err := Read(body)
	if err != nil {
		return nil, err
	}
	mutate(&env)
	kept := entries[:0]
	for _, e := range entries {
		if store := storeOf(e.Name); store != "" {
			if _, ok := env.Stores[store]; !ok {
				continue
			}
		}
		kept = append(kept, e)
	}
	return Write(manifestOf(env), kept)
}

// HasPrefix reports whether any entry name starts with prefix.
func HasPrefix(body []byte, prefix string) (bool, error) {
	_, entries, err := Read(body)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(entries, func(e Entry) bool { return strings.HasPrefix(e.Name, prefix) }), nil
}

// Rows returns the rows of one table-backed store table, values as text.
func Rows(body []byte, store, table string) ([]map[string]*string, error) {
	_, entries, err := Read(body)
	if err != nil {
		return nil, err
	}
	var out []map[string]*string
	prefix := "tables/" + store + "/" + table + "/"
	for _, e := range entries {
		if !strings.HasPrefix(e.Name, prefix) || !strings.HasSuffix(e.Name, ".ndjson") {
			continue
		}
		sc := bufio.NewScanner(bytes.NewReader(e.Data))
		sc.Buffer(nil, len(e.Data)+1)
		for sc.Scan() {
			var row map[string]*string
			if err := json.Unmarshal(sc.Bytes(), &row); err != nil {
				return nil, err
			}
			out = append(out, row)
		}
		if err := sc.Err(); err != nil {
			return nil, err
		}
	}
	return out, nil
}
