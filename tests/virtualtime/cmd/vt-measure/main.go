// Command vt-measure computes wake dispatch->ack latency percentiles from a
// mock authority trace JSON document (test fixture measurement helper).
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"sort"
	"time"

	"jaiscloud/tests/virtualtime/authority"
)

type traceDoc struct {
	Entries []authority.TraceEntry `json:"entries"`
}

type measurement struct {
	TraceEntries  int     `json:"trace_entries"`
	Wakes         int     `json:"wakes"`
	DispatchCount int     `json:"dispatch_count"`
	AckCount      int     `json:"ack_count"`
	MinMS         float64 `json:"wake_latency_min_ms"`
	P50MS         float64 `json:"wake_latency_p50_ms"`
	P95MS         float64 `json:"wake_latency_p95_ms"`
	MaxMS         float64 `json:"wake_latency_max_ms"`
	TotalMS       float64 `json:"wake_latency_total_ms"`
}

func percentile(sorted []float64, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(float64(len(sorted)-1) * p)
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return sorted[idx]
}

func main() {
	in := flag.String("in", "-", "trace JSON input file or - for stdin")
	flag.Parse()
	var raw []byte
	var err error
	if *in == "-" {
		raw, err = io.ReadAll(os.Stdin)
	} else {
		raw, err = os.ReadFile(*in)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "read trace: %v\n", err)
		os.Exit(2)
	}
	var doc traceDoc
	if err := json.Unmarshal(raw, &doc); err != nil {
		fmt.Fprintf(os.Stderr, "parse trace: %v\n", err)
		os.Exit(2)
	}
	dispatch := map[string]time.Time{}
	var latencies []float64
	ackCount := 0
	for _, e := range doc.Entries {
		ts, err := time.Parse(time.RFC3339Nano, e.RealTime)
		if err != nil {
			continue
		}
		if e.Type == "wake.dispatch" && e.WakeID != "" {
			dispatch[e.WakeID] = ts
		}
		if (e.Type == "wake.ack" || e.Type == "wake.duplicate_ack") && e.WakeID != "" {
			ackCount++
			if start, ok := dispatch[e.WakeID]; ok {
				if e.Type == "wake.ack" {
					lat := float64(ts.Sub(start).Nanoseconds()) / 1e6
					if lat < 0 {
						lat = 0
					}
					latencies = append(latencies, lat)
				}
			}
		}
	}
	sort.Float64s(latencies)
	m := measurement{
		TraceEntries:  len(doc.Entries),
		Wakes:         len(latencies),
		DispatchCount: len(dispatch),
		AckCount:      ackCount,
	}
	if len(latencies) > 0 {
		m.MinMS = latencies[0]
		m.MaxMS = latencies[len(latencies)-1]
		m.P50MS = percentile(latencies, 0.50)
		m.P95MS = percentile(latencies, 0.95)
		for _, v := range latencies {
			m.TotalMS += v
		}
	}
	out, _ := json.MarshalIndent(m, "", "  ")
	fmt.Println(string(out))
}
