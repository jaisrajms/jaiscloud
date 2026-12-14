// Command awsconformance builds the AWS service/operation inventory and runs the
// mechanical conformance checks from plan_docs/aws-full-surface-conformance-audit.md.
//
// It is intentionally static: no emulator, database or AWS SDK is needed, so it
// runs in CI preflight and before `make test-aws`.
//
// Usage:
//
//	go run ./tools/awsconformance                 # regenerate the committed artifacts
//	go run ./tools/awsconformance -fail-on high   # CI gate
//	go run ./tools/awsconformance -json /tmp/aws-findings.json
package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

func main() {
	root := flag.String("root", ".", "repository root")
	inventory := flag.String("inventory", "docs/aws/conformance/inventory.csv", "inventory CSV output")
	gapReport := flag.String("gap-report", "docs/aws/conformance/gap-report.md", "gap report output")
	jsonPath := flag.String("json", "", "optional machine-readable findings output")
	failOn := flag.String("fail-on", "", "exit non-zero when a finding reaches this severity (critical|high|medium|low)")
	quiet := flag.Bool("quiet", false, "only print the summary")
	flag.Parse()

	absRoot, err := filepath.Abs(*root)
	if err != nil {
		fatal(err)
	}
	repo, err := loadRepo(absRoot)
	if err != nil {
		fatal(err)
	}
	repo.applyCoverage()
	repo.runChecks()

	if err := repo.writeInventory(resolve(absRoot, *inventory)); err != nil {
		fatal(err)
	}
	if err := repo.writeGapReport(resolve(absRoot, *gapReport)); err != nil {
		fatal(err)
	}
	if err := repo.writeJSON(resolve(absRoot, *jsonPath)); err != nil {
		fatal(err)
	}

	s := repo.summary()
	if !*quiet {
		fmt.Printf("awsconformance: %d services, %d operations, %d findings\n", s.Services, s.Operations, s.Findings)
		fmt.Printf("  inventory   %s\n", resolve(absRoot, *inventory))
		fmt.Printf("  gap report  %s\n", resolve(absRoot, *gapReport))
		if *jsonPath != "" {
			fmt.Printf("  findings    %s\n", resolve(absRoot, *jsonPath))
		}
		fmt.Printf("  unit-test coverage       %d/%d (%s)\n", s.UnitCoverage, s.Operations, s.percent(s.UnitCoverage))
		fmt.Printf("  integration-test coverage %d/%d (%s)\n", s.IntegrationCoverage, s.Operations, s.percent(s.IntegrationCoverage))
		if s.UnclassifiedRoutes+s.DuplicateRoutes+s.OrphanHandlers > 0 {
			fmt.Printf("  inventory anomalies: %d unclassified, %d duplicate, %d orphan\n",
				s.UnclassifiedRoutes, s.DuplicateRoutes, s.OrphanHandlers)
		}
		for _, ac := range []string{ACCreateSemantics, ACFieldRoundTrip, ACIdentity, ACTags, ACState, ACPersistence, ACUpdate, ACCloudFormation, ACErrors, ACDefaults} {
			if s.FindingsByAC[ac] > 0 {
				fmt.Printf("  %-4s %3d\n", ac, s.FindingsByAC[ac])
			}
		}
	}

	if *failOn != "" {
		threshold, ok := severityValue(*failOn)
		if !ok {
			fatal(fmt.Errorf("invalid -fail-on %q (want critical|high|medium|low)", *failOn))
		}
		n := 0
		for _, f := range repo.Findings {
			if severityRank(f.Severity) >= threshold {
				n++
			}
		}
		if n > 0 {
			fmt.Fprintf(os.Stderr, "awsconformance: %d finding(s) at or above %s\n", n, *failOn)
			os.Exit(1)
		}
	}
}

func resolve(root, path string) string {
	if path == "" || filepath.IsAbs(path) {
		return path
	}
	return filepath.Join(root, filepath.FromSlash(strings.TrimPrefix(path, "/")))
}

func severityValue(s string) (int, bool) {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case SevCritical:
		return severityRank(SevCritical), true
	case SevHigh:
		return severityRank(SevHigh), true
	case SevMedium:
		return severityRank(SevMedium), true
	case SevLow:
		return severityRank(SevLow), true
	}
	return 0, false
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "awsconformance:", err)
	os.Exit(2)
}
