package admin

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/require"

	"jaiscloud/internal/blobfs"
	"jaiscloud/internal/persistence/archive"
)

func importFixture(t *testing.T) (*Handler, *mapSnapshotter, []byte) {
	t.Helper()
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	snap := &mapSnapshotter{data: map[string]any{"existing": "1"}}
	h.RegisterSnapshotter("resources", snap)
	h.RegisterResetter(snap)
	body := testArchive(t, archive.Manifest{Cloud: "aws"},
		map[string]json.RawMessage{"resources": json.RawMessage(`{"incoming":"payload-marker"}`)})
	return h, snap, body
}

func postImport(h *Handler, query string, body io.Reader) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	h.Import(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/import"+query, body))
	return rec
}

// recompress edits the tar inside an archive, leaving the trailer as it was.
func recompress(t *testing.T, body []byte, edit func([]byte) []byte) []byte {
	t.Helper()
	dec, err := zstd.NewReader(bytes.NewReader(body))
	require.NoError(t, err)
	defer dec.Close()
	raw, err := io.ReadAll(dec)
	require.NoError(t, err)
	var buf bytes.Buffer
	enc, err := zstd.NewWriter(&buf)
	require.NoError(t, err)
	_, err = enc.Write(edit(raw))
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	return buf.Bytes()
}

type brokenReader struct{}

func (brokenReader) Read([]byte) (int, error) { return 0, errors.New("connection reset") }

func TestImport_BadInputLeavesStateAlone(t *testing.T) {
	_, _, good := importFixture(t)
	cases := map[string]struct {
		body   func() io.Reader
		status int
		limit  int64
	}{
		"truncated": {body: func() io.Reader { return bytes.NewReader(good[:len(good)-7]) }, status: http.StatusBadRequest},
		"half":      {body: func() io.Reader { return bytes.NewReader(good[:len(good)/2]) }, status: http.StatusBadRequest},
		"no trailer": {body: func() io.Reader {
			return bytes.NewReader(recompress(t, good, func(raw []byte) []byte {
				return raw[:bytes.Index(raw, []byte(archive.TrailerName))]
			}))
		}, status: http.StatusBadRequest},
		"checksum": {body: func() io.Reader {
			return bytes.NewReader(recompress(t, good, func(raw []byte) []byte {
				return bytes.Replace(raw, []byte("payload-marker"), []byte("payload-MARKER"), 1)
			}))
		}, status: http.StatusBadRequest},
		"not an archive": {body: func() io.Reader { return bytes.NewReader([]byte("{}")) }, status: http.StatusBadRequest},
		"transfer cut off": {body: func() io.Reader {
			return io.MultiReader(bytes.NewReader(good[:len(good)/2]), brokenReader{})
		}, status: http.StatusBadRequest},
		"wrong format version": {body: func() io.Reader {
			return bytes.NewReader(testArchive(t, archive.Manifest{Cloud: "aws", Format: 4}, nil))
		}, status: http.StatusConflict},
		"size limit": {body: func() io.Reader { return bytes.NewReader(good) }, status: http.StatusRequestEntityTooLarge, limit: 1024},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			h, snap, _ := importFixture(t)
			h.SetSnapshotLimits(0, tc.limit)
			rec := postImport(h, "?reset_first=true", tc.body())
			require.Equalf(t, tc.status, rec.Code, "body: %s", rec.Body.String())
			require.Zero(t, snap.resets)
			require.Nil(t, snap.restored)
			require.Equal(t, map[string]any{"existing": "1"}, snap.data)
		})
	}
}

func TestImport_DryRunChangesNothing(t *testing.T) {
	h, snap, body := importFixture(t)
	rec := postImport(h, "?dry_run=true&reset_first=true", bytes.NewReader(body))
	require.Equalf(t, http.StatusOK, rec.Code, "body: %s", rec.Body.String())
	require.Zero(t, snap.resets)
	require.Nil(t, snap.restored)
}

type failingSnapshotter struct{ mapSnapshotter }

func (f *failingSnapshotter) Snapshot(context.Context, io.Writer) error {
	return errors.New("store went away")
}

// largeThenFail has a first store big enough to reach the wire before the
// second one fails.
func largeThenFail(t *testing.T) *Handler {
	t.Helper()
	noise := make([]byte, 3<<20)
	_, err := rand.Read(noise)
	require.NoError(t, err)
	h := NewHandler()
	h.SetMeta(HandlerMeta{Cloud: "aws"})
	h.RegisterSnapshotter("a-large", &mapSnapshotter{data: map[string]any{"v": base64.StdEncoding.EncodeToString(noise)}})
	h.RegisterSnapshotter("z-failing", &failingSnapshotter{})
	return h
}

func TestExport_FailureAfterFirstByteAbortsTheResponse(t *testing.T) {
	h := largeThenFail(t)
	rec := httptest.NewRecorder()
	require.PanicsWithValue(t, http.ErrAbortHandler, func() {
		h.Export(rec, httptest.NewRequest(http.MethodGet, "/_jaiscloud/export", nil))
	})
	require.NotZero(t, rec.Body.Len())
	// The manifest may be readable; the archive as a whole must not be.
	require.Error(t, drainArchive(rec.Body.Bytes()))
}

func drainArchive(body []byte) error {
	ar, err := archive.NewReader(bytes.NewReader(body), 0)
	if err != nil {
		return err
	}
	defer ar.Close()
	for {
		if _, _, err := ar.Next(); errors.Is(err, io.EOF) {
			return nil
		} else if err != nil {
			return err
		}
	}
}

func TestSnapshotCreate_FailureKeepsThePreviousSnapshot(t *testing.T) {
	dir := t.TempDir()
	h, _, _ := importFixture(t)
	h.SetDataDir(dir)
	create := func() int {
		rec := httptest.NewRecorder()
		h.SnapshotCreate(rec, httptest.NewRequest(http.MethodPost, "/_jaiscloud/snapshot",
			bytes.NewReader([]byte(`{"name":"keep"}`))))
		return rec.Code
	}
	require.Equal(t, http.StatusCreated, create())
	before, err := os.ReadFile(snapshotTarball(dir, "keep"))
	require.NoError(t, err)

	h.RegisterSnapshotter("z-failing", &failingSnapshotter{})
	require.Equal(t, http.StatusInternalServerError, create())
	after, err := os.ReadFile(snapshotTarball(dir, "keep"))
	require.NoError(t, err)
	require.Equal(t, before, after)
	leftovers, err := filepath.Glob(filepath.Join(filepath.Dir(snapshotTarball(dir, "keep")), ".snapshot-*"))
	require.NoError(t, err)
	require.Empty(t, leftovers)
}

type unreadableSnapshotter struct{ mapSnapshotter }

func (u *unreadableSnapshotter) Restore(ctx context.Context, r io.Reader) error {
	var doc map[string]any
	if err := json.NewDecoder(r).Decode(&doc); err != nil {
		return err
	}
	u.data = doc
	return nil
}

// A store that cannot read its document fails after the resetters have run.
func TestImport_FailedRestorePutsThePreviousStateBack(t *testing.T) {
	for _, query := range []string{"?reset_first=true", ""} {
		t.Run(query, func(t *testing.T) {
			h := NewHandler()
			h.SetMeta(HandlerMeta{Cloud: "aws"})
			first := &mapSnapshotter{empty: true, data: map[string]any{"old": "first"}}
			second := &unreadableSnapshotter{mapSnapshotter{empty: true, data: map[string]any{"old": "second"}}}
			h.RegisterSnapshotter("a", first)
			h.RegisterSnapshotter("b", second)
			h.RegisterResetter(first)
			h.RegisterResetter(second)
			blobs := blobfs.NewMemoryBlobStore()
			require.NoError(t, blobs.Put(context.Background(), "bucket", "key", []byte("old blob")))
			h.RegisterBlobStore(blobs)
			h.RegisterResetter(blobs)

			body := testArchive(t, archive.Manifest{Cloud: "aws"}, map[string]json.RawMessage{
				"a": json.RawMessage(`{"new":"first"}`),
				"b": json.RawMessage(`[1,2,3]`),
			})
			rec := postImport(h, query, bytes.NewReader(body))
			require.Equalf(t, http.StatusInternalServerError, rec.Code, "body: %s", rec.Body.String())
			require.Equal(t, map[string]any{"old": "first"}, first.data)
			require.Equal(t, map[string]any{"old": "second"}, second.data)
			blob, err := blobs.Get(context.Background(), "bucket", "key")
			require.NoError(t, err)
			require.Equal(t, "old blob", string(blob))
		})
	}
}
