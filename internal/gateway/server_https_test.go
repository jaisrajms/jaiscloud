package gateway

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/stretchr/testify/require"
)

func freeTCPPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := ln.Addr().(*net.TCPAddr).Port
	require.NoError(t, ln.Close())
	return port
}

func TestStartHTTPSListener_Disabled(t *testing.T) {
	store := &fakeCertStore{}
	s := newTestServer(store)
	s.cfg.HTTPSPort = 0
	s.cfg.HTTPSPortConfigured = true

	listenCalled := false
	s.listenTCP = func(string, string) (net.Listener, error) {
		listenCalled = true
		return nil, errors.New("listen should not be called")
	}

	tlsSrv, err := s.startHTTPSListener(context.Background())
	require.NoError(t, err)
	require.Nil(t, tlsSrv)
	require.False(t, listenCalled, "disabled HTTPS must not bind a listener")
	require.Nil(t, store.cert, "disabled HTTPS must not generate a certificate")
}

func TestStartHTTPSListener_CustomPortServesTLS(t *testing.T) {
	port := freeTCPPort(t)
	s := newTestServer(&fakeCertStore{})
	s.cfg.HTTPSPort = port
	s.cfg.HTTPSPortConfigured = true
	s.router = chi.NewRouter()
	s.router.Get("/", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	tlsSrv, err := s.startHTTPSListener(context.Background())
	require.NoError(t, err)
	require.NotNil(t, tlsSrv)
	t.Cleanup(func() {
		_ = tlsSrv.Shutdown(context.Background())
	})

	client := &http.Client{
		Timeout: 5 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // test uses a generated self-signed cert
		},
	}
	resp, err := client.Get(fmt.Sprintf("https://127.0.0.1:%d/", port))
	require.NoError(t, err)
	defer resp.Body.Close()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, "ok", string(body))
}

func TestStartHTTPSListener_DefaultBindFailureFallsBack(t *testing.T) {
	s := newTestServer(&fakeCertStore{})
	s.cfg.HTTPSPort = 443
	s.cfg.HTTPSPortConfigured = false

	var gotAddr string
	s.listenTCP = func(_, addr string) (net.Listener, error) {
		gotAddr = addr
		return nil, errors.New("address already in use")
	}

	tlsSrv, err := s.startHTTPSListener(context.Background())
	require.NoError(t, err)
	require.Nil(t, tlsSrv)
	require.Equal(t, ":443", gotAddr)
}

func TestStartHTTPSListener_ConfiguredBindFailureFails(t *testing.T) {
	s := newTestServer(&fakeCertStore{})
	s.cfg.HTTPSPort = 8443
	s.cfg.HTTPSPortConfigured = true

	var gotAddr string
	s.listenTCP = func(_, addr string) (net.Listener, error) {
		gotAddr = addr
		return nil, errors.New("address already in use")
	}

	tlsSrv, err := s.startHTTPSListener(context.Background())
	require.Error(t, err)
	require.Nil(t, tlsSrv)
	require.Equal(t, ":8443", gotAddr)
	require.Contains(t, err.Error(), "cannot bind configured port :8443")
}
