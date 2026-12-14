// Command awsroundtripgen regenerates the SDK round-trip checklist from the
// official AWS SDK Go v2 type definitions.
//
// It reflects every operation registered in tests/integration/aws/roundtrip and
// writes checklist.json beside the harness. It needs no emulator, database or
// network. Run it with `make aws-roundtrip-checklist` (or `go generate
// ./tests/integration/aws/roundtrip`).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"jaiscloud/tests/integration/aws/roundtrip"
)

func main() {
	dir := flag.String("dir", "tests/integration/aws/roundtrip", "directory holding checklist.json and exceptions.json")
	flag.Parse()

	exceptions := filepath.Join(*dir, "exceptions.json")
	checklist, err := roundtrip.GenerateChecklist(exceptions)
	if err != nil {
		fmt.Fprintln(os.Stderr, "awsroundtripgen:", err)
		os.Exit(1)
	}
	out, err := json.MarshalIndent(checklist, "", "  ")
	if err != nil {
		fmt.Fprintln(os.Stderr, "awsroundtripgen:", err)
		os.Exit(1)
	}
	out = append(out, '\n')
	path := filepath.Join(*dir, "checklist.json")
	if err := os.WriteFile(path, out, 0o644); err != nil {
		fmt.Fprintln(os.Stderr, "awsroundtripgen:", err)
		os.Exit(1)
	}
	fmt.Printf("awsroundtripgen: wrote %s (%d operations)\n", path, len(checklist.Operations))
}
