package protocolclient

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestStreamDuplicateIgnoredAndGapClosesS3(t *testing.T) {
	var mu sync.Mutex
	served := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		first := !served
		served = true
		mu.Unlock()
		if r.URL.Path == "/v1/status" {
			fmt.Fprint(w, `{"protocol_version":"1.0.0","world_id":"world-a","participant_id":"p1","incarnation":"I1","epoch":"E1","committed_time":"2026-12-21T00:00:00.000000000Z","snapshot_sequence":5}`)
			return
		}
		if !first {
			w.WriteHeader(200)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fl, _ := w.(http.Flusher)
		write := func(seq uint64, typ string) {
			fmt.Fprintf(w, "id: %d\ndata: {", seq)
			fmt.Fprintf(w, `"protocol_version":"1.0.0","world_id":"world-a","epoch":"E1","participant_id":"p1","incarnation":"I1","sequence":%d,"type":"%s","payload":{}}`+"\n\n", seq, typ)
			if fl != nil {
				fl.Flush()
			}
		}
		write(4, "slot_begin") // duplicate <= since
		write(5, "slot_begin") // duplicate == since
		write(6, "slot_activate")
		write(8, "slot_drain") // gap: expected 7
	}))
	defer srv.Close()

	c := New(Options{BaseURL: srv.URL, Token: "t", WorldID: "world-a", ParticipantID: "p1", HTTPClient: srv.Client()})
	c.SetSessionState("I1", "E1", 5)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	var applied []uint64
	err := c.Stream(ctx, StreamOptions{Since: 5}, func(ev Event) error {
		applied = append(applied, ev.Sequence)
		return nil
	})
	var gap *ErrGap
	if !errors.As(err, &gap) {
		t.Fatalf("expected ErrGap, got %T %v", err, err)
	}
	if gap.Expected != 7 || gap.Got != 8 {
		t.Fatalf("gap = %+v", gap)
	}
	if len(applied) != 1 || applied[0] != 6 {
		t.Fatalf("applied = %v, want [6] (duplicates ignored, gap not applied)", applied)
	}
}

func TestIsFatalAndResyncClassificationE1(t *testing.T) {
	fatal := []string{
		"VirtualTimeUnauthorized", "VirtualTimeWorldMismatch", "VirtualTimeParticipantMismatch",
		"VirtualTimeEpochMismatch", "VirtualTimeIncarnationSuperseded", "VirtualTimeProtocolUnsupported",
		"LimitsIncompatible", "ParticipantRecoveryRequired",
	}
	for _, code := range fatal {
		if !IsFatalAPIError(&APIError{HTTP: 409, Code: code}) {
			t.Fatalf("%s should be fatal", code)
		}
		if isReconnectable(&APIError{HTTP: 409, Code: code}) {
			t.Fatalf("%s must not be retried as a logical reconnect", code)
		}
	}
	if !IsResyncError(&APIError{HTTP: 409, Code: "ResyncRequired"}) {
		t.Fatal("ResyncRequired should trigger fresh logical attach")
	}
	if !IsResyncError(&ErrGap{Expected: 2, Got: 4}) {
		t.Fatal("gap should trigger fresh logical attach")
	}
	if isReconnectable(context.Canceled) {
		t.Fatal("context cancellation should not trigger reconnect")
	}
	// Operation-level errors are not fatal and not resync.
	for _, code := range []string{"TimerLocked", "TimerConflict", "AckConflict", "TooManyTimers", "TimerInPast", "TimerBeforeSlot", "SlotFenced"} {
		if IsFatalAPIError(&APIError{HTTP: 409, Code: code}) {
			t.Fatalf("%s must be operation-level", code)
		}
		if IsResyncError(&APIError{HTTP: 409, Code: code}) {
			t.Fatalf("%s must not be resync", code)
		}
	}
	// Transient transport errors are retryable.
	if !isReconnectable(errors.New("connection refused")) {
		t.Fatal("transport error should be retryable until cap")
	}
}
