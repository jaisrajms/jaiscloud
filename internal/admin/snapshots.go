package admin

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"

	"github.com/go-chi/chi/v5"
)

// SnapshotList handles GET /_jaiscloud/snapshots
func (h *Handler) SnapshotList(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	dataDir := h.dataDir
	h.mu.Unlock()

	if dataDir == "" {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode([]SnapshotMetadata{})
		return
	}

	metas, err := listSnapshots(dataDir)
	if err != nil {
		http.Error(w, "list snapshots: "+err.Error(), http.StatusInternalServerError)
		return
	}
	if metas == nil {
		metas = []SnapshotMetadata{}
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(metas)
}

// SnapshotDelete handles DELETE /_jaiscloud/snapshot/{name}
// Query param ?yes=true is required as a safety guard.
func (h *Handler) SnapshotDelete(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	if !isValidSnapshotName(name) {
		http.Error(w, "invalid snapshot name", http.StatusBadRequest)
		return
	}
	if r.URL.Query().Get("yes") != "true" {
		http.Error(w, "pass ?yes=true to confirm deletion", http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	dataDir := h.dataDir
	h.mu.Unlock()

	if dataDir == "" {
		http.Error(w, "snapshot management requires --data-dir", http.StatusPreconditionFailed)
		return
	}

	dir := snapshotDir(dataDir, name)
	if err := os.RemoveAll(dir); err != nil {
		http.Error(w, "delete snapshot: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]string{"status": "deleted", "name": name})
}

// SnapshotInspect handles GET /_jaiscloud/snapshot/{name}
func (h *Handler) SnapshotInspect(w http.ResponseWriter, r *http.Request) {
	name := chi.URLParam(r, "name")
	if !isValidSnapshotName(name) {
		http.Error(w, "invalid snapshot name", http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	dataDir := h.dataDir
	h.mu.Unlock()

	if dataDir == "" {
		http.Error(w, "snapshot management requires --data-dir", http.StatusPreconditionFailed)
		return
	}

	meta, err := readSnapshotMeta(dataDir, name)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			http.Error(w, "snapshot not found: "+name, http.StatusNotFound)
			return
		}
		http.Error(w, "read metadata: "+err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(meta)
}

// isValidSnapshotName returns true when name contains only safe filesystem characters.
func isValidSnapshotName(name string) bool {
	if name == "" || len(name) > 128 {
		return false
	}
	for _, c := range name {
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_') {
			return false
		}
	}
	return true
}
