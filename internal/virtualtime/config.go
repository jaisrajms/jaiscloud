package virtualtime

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// DefaultInitialConnectTimeout is the bounded startup handshake timeout.
const DefaultInitialConnectTimeout = 10 * time.Second

// Config is the validated virtual-time workload client configuration. It is
// cloud-neutral and is constructed by each binary's config/flags layer.
//
// Secrets (Token, TLS private key material) are never included in String or
// GoString output and are never placed in URLs, errors, diagnostics or status.
type Config struct {
	// SourceURL is the absolute http/https base URL of the virtual-time
	// authority. It must have a host, no userinfo, no fragment and no query.
	SourceURL string

	// WorldID and ParticipantID bind this client to exactly one world and
	// participant. Both must be explicitly provided; no world id is generated.
	WorldID       string
	ParticipantID string

	// ProtocolVersion defaults to ProtocolVersion ("1.0.0"). Other versions are
	// rejected with VirtualTimeProtocolUnsupported.
	ProtocolVersion string

	// Token or TokenFile supplies bearer authentication. They are mutually
	// exclusive. TokenFile must be a readable regular file.
	Token     string
	TokenFile string

	// mTLS material. CAFile is a PEM CA bundle used to verify the server.
	// ClientCertFile and ClientKeyFile must be supplied as a pair.
	CAFile         string
	ClientCertFile string
	ClientKeyFile  string

	// AllowInsecureLoopback explicitly permits plain HTTP to a loopback host.
	// It never permits plain HTTP to a non-loopback host and never disables TLS
	// certificate verification.
	AllowInsecureLoopback bool

	// InitialConnectTimeout bounds the startup handshake.
	InitialConnectTimeout time.Duration

	// Reconnect configures bounded exponential backoff.
	Reconnect ReconnectPolicy

	// ClientLimits are this client's hard capability caps sent at attach.
	ClientLimits ClientLimits
}

// Normalized returns a copy with documented defaults applied. It does not
// validate; call Validate after Normalize.
func (c Config) Normalized() Config {
	if c.ProtocolVersion == "" {
		c.ProtocolVersion = ProtocolVersion
	}
	if c.InitialConnectTimeout == 0 {
		c.InitialConnectTimeout = DefaultInitialConnectTimeout
	}
	d := DefaultClientLimits()
	if c.ClientLimits.MaxCatchUpEvents == 0 {
		c.ClientLimits.MaxCatchUpEvents = d.MaxCatchUpEvents
	}
	if c.ClientLimits.MaxSameInstantCascades == 0 {
		c.ClientLimits.MaxSameInstantCascades = d.MaxSameInstantCascades
	}
	if c.ClientLimits.MaxPendingTimers == 0 {
		c.ClientLimits.MaxPendingTimers = d.MaxPendingTimers
	}
	if c.ClientLimits.MaxTraceEvents == 0 {
		c.ClientLimits.MaxTraceEvents = d.MaxTraceEvents
	}
	c.Reconnect = c.Reconnect.WithDefaults()
	return c
}

// Validate checks the configuration and security constraints. Error messages
// never include the token or raw query strings.
func (c Config) Validate() error {
	cfg := c.Normalized()

	if cfg.ProtocolVersion != ProtocolVersion {
		return NewError(CodeProtocolUnsupported, "unsupported virtual-time protocol version")
	}
	if strings.TrimSpace(cfg.WorldID) == "" {
		return NewError(CodeConfigInvalid, "world_id must be explicitly configured")
	}
	if strings.TrimSpace(cfg.ParticipantID) == "" {
		return NewError(CodeConfigInvalid, "participant_id must be explicitly configured")
	}
	if cfg.InitialConnectTimeout <= 0 {
		return NewError(CodeConfigInvalid, "initial_connect_timeout must be positive")
	}
	if err := cfg.Reconnect.Validate(); err != nil {
		return err
	}
	if err := cfg.ClientLimits.Validate(); err != nil {
		return err
	}

	u, err := cfg.parseAndValidateURL()
	if err != nil {
		return err
	}
	_ = u

	if err := cfg.validateAuthMaterial(); err != nil {
		return err
	}
	return nil
}

func (c Config) parseAndValidateURL() (*url.URL, error) {
	raw := strings.TrimSpace(c.SourceURL)
	if raw == "" {
		return nil, NewError(CodeConfigInvalid, "time source URL is required")
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, NewError(CodeConfigInvalid, "time source URL is malformed")
	}
	if !u.IsAbs() || u.Opaque != "" {
		return nil, NewError(CodeConfigInvalid, "time source URL must be absolute")
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, NewError(CodeConfigInvalid, "time source URL scheme must be http or https")
	}
	if u.Host == "" || u.Hostname() == "" {
		return nil, NewError(CodeConfigInvalid, "time source URL must include a host")
	}
	if u.User != nil {
		return nil, NewError(CodeConfigInvalid, "time source URL must not include userinfo")
	}
	if u.Fragment != "" || u.RawFragment != "" || strings.Contains(raw, "#") {
		return nil, NewError(CodeConfigInvalid, "time source URL must not include a fragment")
	}
	if u.RawQuery != "" || u.ForceQuery {
		return nil, NewError(CodeConfigInvalid, "time source URL must not include query parameters")
	}
	host := u.Hostname()
	loopback := isLoopbackHost(host)
	if scheme == "http" {
		if !loopback {
			return nil, NewError(CodeConfigInvalid, "plain HTTP is only permitted for loopback hosts")
		}
		if !c.AllowInsecureLoopback {
			return nil, NewError(CodeConfigInvalid, "plain HTTP loopback requires explicit allow-insecure-loopback opt-in")
		}
	}
	// HTTPS always uses certificate verification; there is no configuration to
	// disable TLS verification for any host.
	return u, nil
}

func isLoopbackHost(host string) bool {
	h := strings.TrimSuffix(strings.ToLower(host), ".")
	if h == "localhost" || strings.HasSuffix(h, ".localhost") {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func (c Config) validateAuthMaterial() error {
	hasToken := strings.TrimSpace(c.Token) != ""
	hasTokenFile := strings.TrimSpace(c.TokenFile) != ""
	if hasToken && hasTokenFile {
		return NewError(CodeConfigConflict, "token and token file are mutually exclusive")
	}
	if hasToken {
		if strings.ContainsAny(c.Token, "\r\n") {
			return NewError(CodeConfigInvalid, "auth token must not contain newlines")
		}
	}
	if hasTokenFile {
		data, err := readRegularSecretFile(c.TokenFile)
		if err != nil {
			return NewError(CodeConfigInvalid, "auth token file must be a readable regular file")
		}
		if strings.TrimSpace(strings.TrimRight(string(data), "\r\n")) == "" {
			return NewError(CodeConfigInvalid, "auth token file is empty")
		}
	}

	hasCert := strings.TrimSpace(c.ClientCertFile) != ""
	hasKey := strings.TrimSpace(c.ClientKeyFile) != ""
	if hasCert != hasKey {
		return NewError(CodeConfigInvalid, "client certificate and key files must be supplied as a pair")
	}
	if hasCert {
		certPEM, err := readRegularSecretFile(c.ClientCertFile)
		if err != nil {
			return NewError(CodeConfigInvalid, "client certificate file must be a readable regular file")
		}
		keyPEM, err := readRegularSecretFile(c.ClientKeyFile)
		if err != nil {
			return NewError(CodeConfigInvalid, "client key file must be a readable regular file")
		}
		if _, err := tls.X509KeyPair(certPEM, keyPEM); err != nil {
			return NewError(CodeConfigInvalid, "client certificate/key pair is invalid")
		}
	}
	if strings.TrimSpace(c.CAFile) != "" {
		caPEM, err := readRegularSecretFile(c.CAFile)
		if err != nil {
			return NewError(CodeConfigInvalid, "CA file must be a readable regular file")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return NewError(CodeConfigInvalid, "CA file does not contain a valid PEM certificate")
		}
	}

	hasMTLS := hasCert && hasKey
	if !hasToken && !hasTokenFile && !hasMTLS {
		return NewError(CodeConfigInvalid, "auth requires a bearer token/token file or mTLS client certificate/key")
	}
	return nil
}

func readRegularSecretFile(path string) ([]byte, error) {
	st, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() {
		return nil, fmt.Errorf("not a regular file")
	}
	return os.ReadFile(path)
}

// LoadToken resolves the bearer token from Token or TokenFile. Error messages
// never contain the token value.
func (c Config) LoadToken() (string, error) {
	token := strings.TrimSpace(c.Token)
	tokenFile := strings.TrimSpace(c.TokenFile)
	if token != "" && tokenFile != "" {
		return "", NewError(CodeConfigConflict, "token and token file are mutually exclusive")
	}
	if token != "" {
		if strings.ContainsAny(token, "\r\n") {
			return "", NewError(CodeConfigInvalid, "auth token must not contain newlines")
		}
		return token, nil
	}
	if tokenFile != "" {
		data, err := readRegularSecretFile(tokenFile)
		if err != nil {
			return "", NewError(CodeConfigInvalid, "auth token file must be a readable regular file")
		}
		t := strings.TrimRight(string(data), "\r\n")
		if strings.TrimSpace(t) == "" {
			return "", NewError(CodeConfigInvalid, "auth token file is empty")
		}
		return t, nil
	}
	return "", nil
}

// SanitizedOrigin returns scheme://host[:port] for diagnostics/status. It
// contains no userinfo, path, query or secret.
func (c Config) SanitizedOrigin() string {
	u, err := c.parseAndValidateURL()
	if err != nil {
		return ""
	}
	return strings.ToLower(u.Scheme) + "://" + u.Host
}

// SanitizedURL returns the validated URL without credentials, query or
// fragment (which are rejected by validation anyway).
func (c Config) SanitizedURL() string {
	u, err := c.parseAndValidateURL()
	if err != nil {
		return ""
	}
	cp := *u
	cp.User = nil
	cp.RawQuery = ""
	cp.Fragment = ""
	return cp.String()
}

// String implements fmt.Stringer with a redacted representation. The bearer
// token is never printed.
func (c Config) String() string {
	tokenState := "unset"
	if strings.TrimSpace(c.Token) != "" || strings.TrimSpace(c.TokenFile) != "" {
		tokenState = "[REDACTED]"
	}
	auth := "token=" + tokenState
	if strings.TrimSpace(c.ClientCertFile) != "" {
		auth += " mtls=[SET]"
	}
	return fmt.Sprintf("virtualtime.Config{source=%q world=%q participant=%q protocol=%q auth=%s insecure_loopback=%t}",
		c.SanitizedURL(), c.WorldID, c.ParticipantID, c.ProtocolVersion, auth, c.AllowInsecureLoopback)
}

// GoString implements fmt.GoStringer with the same redaction guarantees.
func (c Config) GoString() string { return c.String() }

// BuildTLSConfig constructs the verified TLS configuration described by the
// config. InsecureSkipVerify is always false; verification cannot be disabled.
func (c Config) BuildTLSConfig() (*tls.Config, error) {
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: false,
	}
	if strings.TrimSpace(c.CAFile) != "" {
		caPEM, err := readRegularSecretFile(c.CAFile)
		if err != nil {
			return nil, NewError(CodeConfigInvalid, "CA file must be a readable regular file")
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(caPEM) {
			return nil, NewError(CodeConfigInvalid, "CA file does not contain a valid PEM certificate")
		}
		tlsCfg.RootCAs = pool
	}
	if strings.TrimSpace(c.ClientCertFile) != "" || strings.TrimSpace(c.ClientKeyFile) != "" {
		certPEM, err := readRegularSecretFile(c.ClientCertFile)
		if err != nil {
			return nil, NewError(CodeConfigInvalid, "client certificate file must be a readable regular file")
		}
		keyPEM, err := readRegularSecretFile(c.ClientKeyFile)
		if err != nil {
			return nil, NewError(CodeConfigInvalid, "client key file must be a readable regular file")
		}
		cert, err := tls.X509KeyPair(certPEM, keyPEM)
		if err != nil {
			return nil, NewError(CodeConfigInvalid, "client certificate/key pair is invalid")
		}
		tlsCfg.Certificates = []tls.Certificate{cert}
	}
	return tlsCfg, nil
}

// NewHTTPTransport builds the HTTP transport for talking to the authority.
// Redirects are handled at the http.Client layer (disabled).
func (c Config) NewHTTPTransport() (*http.Transport, error) {
	tlsCfg, err := c.BuildTLSConfig()
	if err != nil {
		return nil, err
	}
	return &http.Transport{
		Proxy:               http.ProxyFromEnvironment,
		TLSClientConfig:     tlsCfg,
		ForceAttemptHTTP2:   true,
		MaxIdleConns:        16,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
	}, nil
}

// NewHTTPClient builds the HTTP client used for the authority: verified TLS,
// mTLS material when configured, and redirects disabled (3xx is a fatal
// configuration/security failure).
func (c Config) NewHTTPClient() (*http.Client, error) {
	transport, err := c.NewHTTPTransport()
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Transport: transport,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}, nil
}

// baseURL parses the validated source URL.
func (c Config) baseURL() (*url.URL, error) {
	cfg := c.Normalized()
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return cfg.parseAndValidateURL()
}
