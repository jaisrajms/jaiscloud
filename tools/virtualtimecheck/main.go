// virtualtimecheck is the static architecture check for M1 no-bypass
// enforcement. It reads docs/virtual-time-guard-manifest.json, parses the Go
// AST of every designated guarded package and virtualized file, and fails when:
//
//   - a method in a designated guarded package mutates receiver state (or calls
//     a configured state-mutating sink) outside the guarded EffectBoundary; or
//   - a designated virtualized file contains a raw time.* or
//     clock.SetGlobalClock call that is not explicitly allowed.
//
// Usage:
//
//	go run ./tools/virtualtimecheck [-manifest docs/virtual-time-guard-manifest.json] [-root .]
//	go test ./tools/virtualtimecheck
package main

import (
	"flag"
	"fmt"
	"os"
)

func main() {
	manifestPath := flag.String("manifest", "docs/virtual-time-guard-manifest.json", "path to the guard manifest JSON")
	rootDir := flag.String("root", ".", "repository root that manifest paths are relative to")
	flag.Parse()

	m, err := LoadManifest(*manifestPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "virtualtimecheck: %v\n", err)
		os.Exit(2)
	}
	diags, err := Check(*rootDir, m)
	if err != nil {
		fmt.Fprintf(os.Stderr, "virtualtimecheck: %v\n", err)
		os.Exit(2)
	}
	for _, d := range diags {
		fmt.Println(d.String())
	}
	if len(diags) > 0 {
		os.Exit(1)
	}
}
