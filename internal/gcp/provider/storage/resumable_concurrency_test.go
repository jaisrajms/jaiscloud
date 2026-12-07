package storage

import (
	"context"
	"io"
	"os"
	"testing"
	"time"

	"jaiscloud/internal/gcp/wire"
)

// inFlightChunk starts a resumable chunk whose body is an io.Pipe, writes
// head into it (past the spill threshold when large) and returns once the
// provider has marked the session as appending. The returned writer lets the
// test finish or abort the chunk; done yields the chunk request's error.
func inFlightChunk(t *testing.T, p *Provider, id, cr string, head []byte) (*io.PipeWriter, <-chan error) {
	t.Helper()
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	go func() {
		_, err := sendChunk(p, id, cr, io.Reader(pr))
		done <- err
	}()
	if _, err := pw.Write(head); err != nil {
		t.Fatalf("write chunk head: %v", err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		p.mu.Lock()
		appending := p.uploads[id] != nil && p.uploads[id].appending
		p.mu.Unlock()
		if appending {
			return pw, done
		}
		if time.Now().After(deadline) {
			t.Fatal("chunk never started appending")
		}
		time.Sleep(time.Millisecond)
	}
}

// TestResumableRequestsDuringInFlightChunk: while one chunk is still being
// received, a status query, a second chunk and a final chunk all get 503 and
// never touch the spool; once the chunk lands the upload completes normally.
// Run under -race: the spool spills to a file mid-chunk.
func TestResumableRequestsDuringInFlightChunk(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	id := startSession(t, p, "busy", modeServer)
	const total = resumableSpillThreshold + 1024
	body := make([]byte, total)
	for i := range body {
		body[i] = byte(i)
	}
	half := resumableSpillThreshold / 2

	pw, done := inFlightChunk(t, p, id, "bytes 0-"+itoa(total-1)+"/"+itoa(total), body[:half])
	for _, cr := range []string{"bytes */*", "bytes */" + itoa(total), "bytes 0-0/*"} {
		_, err := sendChunk(p, id, cr, []byte("x"))
		wantStatus(t, err, 503)
	}
	// Finish the chunk; it crosses the spill threshold while appending.
	if _, err := pw.Write(body[half:]); err != nil {
		t.Fatal(err)
	}
	pw.Close()
	if err := <-done; err != nil {
		t.Fatalf("in-flight chunk: %v", err)
	}
	if _, got, err := readMedia(p, "busy", modeServer, ""); err != nil || len(got) != total || got[total-1] != body[total-1] {
		t.Fatalf("read after concurrent requests: %d bytes, %v", len(got), err)
	}
}

// TestResumableDroppedWhileAppending: a session removed by Reset or a bucket
// delete while a chunk is appending answers that chunk with 404 and removes
// its spill file; the sweep leaves an appending session alone.
func TestResumableDroppedWhileAppending(t *testing.T) {
	for _, tc := range []struct {
		name string
		drop func(p *Provider)
	}{
		{"reset", func(p *Provider) { p.Reset(context.Background()) }},
		{"bucket delete", func(p *Provider) { p.InvalidateBucketUploads(context.Background(), "bkt") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Spill files go to TMPDIR; a private one shows what is left.
			tmp := t.TempDir()
			t.Setenv("TMPDIR", tmp)
			p, _ := newPlaintextFixture(t)
			id := startSession(t, p, "drop", modeServer)
			pw, done := inFlightChunk(t, p, id, "bytes 0-"+itoa(2*resumableSpillThreshold-1)+"/*", make([]byte, resumableSpillThreshold+1))

			// The sweep must not release a session mid-chunk, even if stale.
			p.mu.Lock()
			p.uploads[id].lastAccess = time.Time{}
			p.sweepSessions()
			_, still := p.uploads[id]
			p.mu.Unlock()
			if !still {
				t.Fatal("sweep released a session with a chunk in flight")
			}

			tc.drop(p)
			pw.Write(make([]byte, resumableSpillThreshold-1))
			pw.Close()
			wantStatus(t, <-done, 404)
			if left, _ := os.ReadDir(tmp); len(left) != 0 {
				t.Fatalf("spill files left behind: %v", left)
			}
			_, err := sendChunk(p, id, "bytes */*", nil)
			wantStatus(t, err, 404)
		})
	}
}

// TestResumableChunkReadErrorKeepsBytes: a chunk body that fails mid-read is
// a 400, and the bytes received before the failure count toward the session.
func TestResumableChunkReadErrorKeepsBytes(t *testing.T) {
	p, _ := newPlaintextFixture(t)
	id := startSession(t, p, "partial", modeServer)
	pw, done := inFlightChunk(t, p, id, "bytes 0-9/10", []byte("01234"))
	pw.CloseWithError(io.ErrUnexpectedEOF)
	wantStatus(t, <-done, 400)

	resp, err := sendChunk(p, id, "bytes */10", nil)
	if err != nil || resp.HTTPStatus != 308 {
		t.Fatalf("status query: %v", err)
	}
	if rng, _ := resp.Data[wire.RangeKey].(string); rng != "bytes=0-4" {
		t.Fatalf("persisted %q, want bytes=0-4", rng)
	}
	if resp, err := sendChunk(p, id, "bytes 5-9/10", []byte("56789")); err != nil || resp.HTTPStatus != 200 {
		t.Fatalf("resume: %v", err)
	}
	if _, got, err := readMedia(p, "partial", modeServer, ""); err != nil || string(got) != "0123456789" {
		t.Fatalf("read: %q, %v", got, err)
	}
}

func itoa(n int) string {
	const digits = "0123456789"
	if n == 0 {
		return "0"
	}
	var b []byte
	for ; n > 0; n /= 10 {
		b = append([]byte{digits[n%10]}, b...)
	}
	return string(b)
}
