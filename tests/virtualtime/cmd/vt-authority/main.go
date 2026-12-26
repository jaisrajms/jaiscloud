// Command vt-authority runs the test-only mock virtual-time authority.
//
// It is an independent contract test double for docs/virtual-time-protocol.md
// (v1.0.0), not a production companion implementation. See tests/virtualtime/README.md.
package main

import (
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"jaiscloud/tests/virtualtime/authority"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:18090", "listen address (use 127.0.0.1:0 for an ephemeral port)")
	world := flag.String("world", "world-a", "authority world_id")
	epoch := flag.String("epoch", "E1", "authority epoch")
	startStr := flag.String("start-time", "2026-12-21T00:00:00Z", "initial committed virtual time (RFC 3339)")
	token := flag.String("token", "test-token", "bearer token for the default single participant binding")
	participant := flag.String("participant", "p1", "participant_id for the default single binding")
	bindingsFlag := flag.String("bindings", "", "comma-separated participant:token pairs (overrides -token/-participant)")
	addrFile := flag.String("addr-file", "", "optional file path to write the actual listening URL")
	tlsCert := flag.String("tls-cert", "", "optional PEM certificate file; when set with -tls-key the authority serves HTTPS")
	tlsKey := flag.String("tls-key", "", "optional PEM private key file for HTTPS")
	flag.Parse()

	start, err := time.Parse(time.RFC3339Nano, *startStr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid -start-time: %v\n", err)
		os.Exit(2)
	}
	bindings := map[string]authority.Binding{}
	if *bindingsFlag != "" {
		for _, entry := range strings.Split(*bindingsFlag, ",") {
			entry = strings.TrimSpace(entry)
			if entry == "" {
				continue
			}
			parts := strings.SplitN(entry, ":", 2)
			if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
				fmt.Fprintf(os.Stderr, "invalid -bindings entry %q (want participant:token)\n", entry)
				os.Exit(2)
			}
			bindings[parts[1]] = authority.Binding{WorldID: *world, ParticipantID: parts[0]}
		}
	} else {
		bindings[*token] = authority.Binding{WorldID: *world, ParticipantID: *participant}
	}
	a := authority.New(authority.Config{
		WorldID:   *world,
		Epoch:     *epoch,
		StartTime: start,
		Bindings:  bindings,
	})
	if (*tlsCert == "") != (*tlsKey == "") {
		fmt.Fprintln(os.Stderr, "-tls-cert and -tls-key must be supplied together")
		os.Exit(2)
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "listen failed: %v\n", err)
		os.Exit(1)
	}
	scheme := "http"
	if *tlsCert != "" {
		scheme = "https"
	}
	url := scheme + "://" + ln.Addr().String()
	if *addrFile != "" {
		if err := os.WriteFile(*addrFile, []byte(url+"\n"), 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "write addr-file: %v\n", err)
			os.Exit(1)
		}
	}
	fmt.Printf("vt-authority listening on %s (test double for protocol %s; world=%s epoch=%s start=%s)\n",
		url, authority.ProtocolVersion, *world, *epoch, authority.FormatTime(start))
	_ = os.Stdout.Sync()

	srv := &http.Server{Handler: authority.NewServer(a).Handler()}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt, syscall.SIGTERM)
		<-sig
		_ = srv.Close()
	}()
	serveErr := http.ErrServerClosed
	if *tlsCert != "" {
		serveErr = srv.ServeTLS(ln, *tlsCert, *tlsKey)
	} else {
		serveErr = srv.Serve(ln)
	}
	if serveErr != nil && serveErr != http.ErrServerClosed {
		fmt.Fprintf(os.Stderr, "serve error: %v\n", serveErr)
		os.Exit(1)
	}
}
