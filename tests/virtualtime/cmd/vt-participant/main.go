// Command vt-participant is a test-only scripted protocol participant/driver
// for the mock authority fixture. It is not production JaisCloud code.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"jaiscloud/tests/virtualtime/protocolclient"
)

func main() {
	url := flag.String("url", "http://127.0.0.1:18090", "mock authority base URL")
	token := flag.String("token", "test-token", "bearer token")
	world := flag.String("world", "world-a", "world_id")
	participant := flag.String("participant", "p1", "participant_id")
	attachID := flag.String("attach-id", "driver-attach-1", "attach_id")
	autoReconnect := flag.Bool("reconnect", false, "reconnect with a new logical attach on stream close/resync")
	refreshStatus := flag.Bool("refresh-status", true, "fetch GET /v1/status at slot_begin for seeded timers")
	flag.Parse()

	client := protocolclient.New(protocolclient.Options{
		BaseURL:       *url,
		Token:         *token,
		WorldID:       *world,
		ParticipantID: *participant,
	})
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()

	resp, err := client.Attach(ctx, protocolclient.AttachOptions{AttachID: *attachID})
	if err != nil {
		fmt.Fprintf(os.Stderr, "attach failed: %v\n", err)
		os.Exit(1)
	}
	p := protocolclient.NewParticipant(client)
	p.AutoReconnect = *autoReconnect
	p.RefreshBeforeReady = *refreshStatus
	p.OnEvent = func(ev protocolclient.Event, _ *protocolclient.Participant) {
		line := map[string]interface{}{
			"sequence": ev.Sequence,
			"type":     ev.Type,
			"payload":  ev.Payload,
		}
		raw, _ := json.Marshal(line)
		fmt.Println(string(raw))
		os.Stdout.Sync()
	}
	p.OnWake = func(ev protocolclient.Event, _ *protocolclient.Participant) (string, []string, error) {
		fmt.Fprintf(os.Stderr, "WAKE timer=%s owner=%s slot=%s wake=%s\n",
			ev.String("timer_id"), ev.String("owner_id"), ev.String("slot_id"), ev.String("wake_id"))
		return "ok", nil, nil
	}
	if err := p.Run(ctx, resp); err != nil && ctx.Err() == nil {
		fmt.Fprintf(os.Stderr, "participant ended: %v\n", err)
		os.Exit(1)
	}
}
