// The checker of the network-fault tests (server/tests/faults): it reads the
// history the driver wrote and says whether a correct service could have
// produced it.
//
//	checker -history history.jsonl [-viz dir] [-timeout 60s] [-json]
//
// Exit status: 0 no anomaly, 1 anomalies (listed on stdout), 2 the history
// could not be read.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"runtime"
	"sort"
	"time"
)

func main() {
	path := flag.String("history", "", "the history file (JSON lines)")
	viz := flag.String("viz", "", "a directory for the drawings of keys that are not linearizable")
	timeout := flag.Duration("timeout", 2*time.Minute, "most time to give one key")
	workers := flag.Int("workers", min(4, runtime.NumCPU()), "keys checked at once")
	asJSON := flag.Bool("json", false, "print the report as JSON, not text")
	limit := flag.Int("show", 25, "anomalies to print")
	flag.Parse()
	if *path == "" {
		fmt.Fprintln(os.Stderr, "checker: -history is required")
		os.Exit(2)
	}
	f, err := os.Open(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(2)
	}
	h, err := Parse(f)
	f.Close()
	if err != nil {
		fmt.Fprintln(os.Stderr, "checker:", err)
		os.Exit(2)
	}
	started := time.Now()
	report := Check(h, Options{Timeout: *timeout, VizDir: *viz, Workers: *workers})
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(report)
	} else {
		print(report, *limit, time.Since(started))
	}
	if len(report.Anomalies) > 0 {
		os.Exit(1)
	}
}

func print(r *Report, limit int, took time.Duration) {
	s := r.Stats
	fmt.Printf("history: %.1f s, %d keys; writes: %d (%d answered, %d of them retried, %d never answered) in %d requests %v; reads answered %v, failed %v\n",
		s.HistorySeconds, s.Keys, s.Writes, s.WritesAnswered, s.WritesRetried, s.WritesNever, s.Attempts, sorted(s.AttemptsBy), sorted(s.ReadsAnswered), sorted(s.ReadsFailed))
	fmt.Printf("faults %v, node events %v; digests of %d nodes, %d keys\n", sorted(s.Faults), sorted(s.NodeEvents), s.DigestNodes, s.DigestKeys)
	fmt.Printf("porcupine: %d keys, %d operations (largest %d), %d ms; checked in %v\n", s.Partitions, s.PartitionOps, s.LargestPart, s.LinearizeMillis, took.Round(time.Millisecond))
	for _, i := range s.Isolations {
		fmt.Printf("isolation of node %d for %.1f s (%s): %d writes begun there, answered %v, %d of them 200; the others answered %d writes meanwhile\n",
			i.Node, i.Seconds, i.Detail, i.Attempts, sorted(i.ByHTTP), i.Answered, i.AnsweredElsewhere)
	}
	if len(r.Anomalies) == 0 {
		fmt.Println("anomalies: 0")
		return
	}
	fmt.Printf("anomalies: %d %v\n", len(r.Anomalies), sorted(r.ByKind))
	for i, a := range r.Anomalies {
		if i == limit {
			fmt.Printf("  ... and %d more (-json has them all)\n", len(r.Anomalies)-limit)
			break
		}
		fmt.Printf("  [%s] %s\n", a.Kind, a.Detail)
	}
}

func sorted(m map[string]int) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	s := "{"
	for i, k := range keys {
		if i > 0 {
			s += " "
		}
		s += fmt.Sprintf("%s:%d", k, m[k])
	}
	return s + "}"
}
