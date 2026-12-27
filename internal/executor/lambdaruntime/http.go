package lambdaruntime

import (
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strconv"
	"strings"

	"jaiscloud/internal/clock"
)

const maxRuntimeBody = 16 << 20

// Handler serves the authenticated Runtime API for sidecar proxies. Credentials
// are per environment; the sidecar, not the function code, supplies them.
func (s *Service) Handler() http.Handler {
	return http.HandlerFunc(s.serveHTTP)
}

func (s *Service) serveHTTP(w http.ResponseWriter, r *http.Request) {
	token := r.Header.Get(TokenHeader)
	if token == "" {
		writeRuntimeError(w, http.StatusForbidden, "missing runtime credential")
		return
	}
	env, err := s.lookup(token)
	if err != nil {
		writeRuntimeError(w, http.StatusForbidden, "invalid runtime credential")
		return
	}
	if !strings.HasPrefix(r.URL.Path, RuntimePrefix) {
		writeRuntimeError(w, http.StatusNotFound, "unknown runtime path")
		return
	}
	path := strings.TrimPrefix(r.URL.Path, RuntimePrefix)
	switch {
	case path == "invocation/next" && r.Method == http.MethodGet:
		env.serveNext(w, r)
	case path == "init/error" && r.Method == http.MethodPost:
		body, ok := readRuntimeBody(w, r)
		if !ok {
			return
		}
		env.initError(body)
		w.WriteHeader(http.StatusAccepted)
	case strings.HasPrefix(path, "invocation/") && r.Method == http.MethodPost:
		parts := strings.Split(path, "/")
		if len(parts) != 3 {
			writeRuntimeError(w, http.StatusNotFound, "unknown runtime path")
			return
		}
		id := parts[1]
		switch parts[2] {
		case "response", "error":
			body, ok := readRuntimeBody(w, r)
			if !ok {
				return
			}
			if err := env.respond(id, body, parts[2] == "error"); err != nil {
				writeRuntimeError(w, http.StatusNotFound, err.Error())
				return
			}
			w.WriteHeader(http.StatusAccepted)
		default:
			writeRuntimeError(w, http.StatusNotFound, "unknown runtime path")
		}
	default:
		writeRuntimeError(w, http.StatusNotFound, "unknown runtime path")
	}
}

func (e *environment) serveNext(w http.ResponseWriter, r *http.Request) {
	inv, status, err := e.next(r.Context())
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		if status == 0 {
			status = http.StatusInternalServerError
		}
		writeRuntimeError(w, status, err.Error())
		return
	}
	deadline := clock.RealNow().Add(e.timeout).UnixMilli()
	arn := e.meta.FunctionARN
	if arn == "" {
		arn = "arn:aws:lambda:" + defaultStr(e.meta.Region, "us-east-1") + ":" + defaultStr(e.meta.AccountID, "000000000000") + ":function:" + e.meta.FunctionName
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Lambda-Runtime-Aws-Request-Id", inv.id)
	w.Header().Set("Lambda-Runtime-Deadline-Ms", strconv.FormatInt(deadline, 10))
	w.Header().Set("Lambda-Runtime-Invoked-Function-Arn", arn)
	w.Header().Set("Lambda-Runtime-Trace-Id", inv.traceID)
	if inv.clientContext != "" {
		w.Header().Set("Lambda-Runtime-Client-Context", inv.clientContext)
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(inv.payload)
}

func readRuntimeBody(w http.ResponseWriter, r *http.Request) ([]byte, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxRuntimeBody)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			writeRuntimeError(w, http.StatusRequestEntityTooLarge, "runtime request body too large")
		} else {
			writeRuntimeError(w, http.StatusBadRequest, "could not read runtime request body")
		}
		return nil, false
	}
	return body, true
}

func writeRuntimeError(w http.ResponseWriter, status int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"errorMessage": message,
		"errorType":    "Runtime.InvalidRequest",
	})
}

func defaultStr(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}
