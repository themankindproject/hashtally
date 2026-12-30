package main

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// Anomaly is something in the history that a correct service does not do.
type Anomaly struct {
	Kind   string `json:"kind"`
	Key    int    `json:"key"`
	Detail string `json:"detail"`
}

// Stats says what the history covered.
type Stats struct {
	Writes          int             `json:"writes"`          // logical writes
	WritesAnswered  int             `json:"writes_answered"` // ... that were answered
	WritesRetried   int             `json:"writes_retried"`  // ... that took more than one attempt to be
	WritesNever     int             `json:"writes_never"`    // ... that never were: they may or may not have landed
	Attempts        int             `json:"attempts"`        // write requests
	AttemptsBy      map[string]int  `json:"attempts_by"`     // ... by outcome
	Reads           int             `json:"reads"`
	ReadsAnswered   map[string]int  `json:"reads_answered"` // by mode
	ReadsFailed     map[string]int  `json:"reads_failed"`   // by mode
	Keys            int             `json:"keys"`
	Partitions      int             `json:"partitions"`    // keys checked by Porcupine
	PartitionOps    int             `json:"partition_ops"` // operations given to it
	LargestPart     int             `json:"largest_partition"`
	LinearizeMillis int64           `json:"linearize_ms"`
	Faults          map[string]int  `json:"faults"`
	NodeEvents      map[string]int  `json:"node_events"`
	Isolations      []IsolationStat `json:"isolations"`
	DigestNodes     int             `json:"digest_nodes"`
	DigestKeys      int             `json:"digest_keys"`
	HistorySeconds  float64         `json:"history_seconds"`
}

// Report is what a check found.
type Report struct {
	Anomalies []Anomaly      `json:"anomalies"`
	ByKind    map[string]int `json:"by_kind"`
	Stats     Stats          `json:"stats"`
}

func (r *Report) add(kind string, key int, format string, args ...interface{}) {
	r.Anomalies = append(r.Anomalies, Anomaly{Kind: kind, Key: key, Detail: fmt.Sprintf(format, args...)})
}

// Options are how hard to look.
type Options struct {
	// Timeout is how long Porcupine may take for one key.
	Timeout time.Duration
	// VizDir, if set, is where the visualization of a key that is not
	// linearizable is written.
	VizDir string
	// Workers is how many keys are checked at once.
	Workers int
}

// Check holds a history to everything this program knows.
func Check(h *History, opt Options) *Report {
	r := &Report{ByKind: map[string]int{}}
	st := &r.Stats
	st.AttemptsBy = map[string]int{}
	st.ReadsAnswered = map[string]int{}
	st.ReadsFailed = map[string]int{}
	st.Faults = map[string]int{}
	st.Isolations = []IsolationStat{}
	st.NodeEvents = map[string]int{}
	st.HistorySeconds = float64(h.End) / 1e9

	lg, problems := logicals(h)
	for _, p := range problems {
		r.add("harness", -1, "%s", p)
	}
	for _, p := range h.Problems {
		kind := p.Kind
		if kind == "" {
			kind = "driver"
		}
		r.add(kind, -1, "at %.3f s: %s", float64(p.T)/1e9, p.Msg)
	}
	keys := map[int]bool{}
	for _, l := range lg {
		st.Writes++
		keys[l.Key] = true
		switch {
		case l.Answered != nil:
			st.WritesAnswered++
		default:
			st.WritesNever++
		}
		if l.Retried {
			st.WritesRetried++
		}
	}
	st.Keys = len(keys)
	for _, w := range h.Writes {
		st.Attempts++
		st.AttemptsBy[w.Outcome]++
		if w.Outcome == "error" {
			r.add("unexpected-response", -1, "write %d on node %d: HTTP %d %s", w.ID, w.Node, w.HTTP, w.Note)
		}
	}
	for _, rd := range h.Reads {
		st.Reads++
		if answered(rd) {
			st.ReadsAnswered[rd.Mode]++
		} else {
			st.ReadsFailed[rd.Mode]++
			if rd.HTTP != 0 && rd.HTTP != 404 && rd.HTTP != 503 && rd.HTTP != 504 {
				r.add("unexpected-response", -1, "read %d (%s) on node %d: HTTP %d", rd.ID, rd.Mode, rd.Node, rd.HTTP)
			}
		}
	}
	for _, f := range h.Faults {
		st.Faults[f.Kind]++
	}
	for _, n := range h.Nodes {
		st.NodeEvents[n.What]++
	}

	checkLinearizable(h, lg, opt, r)
	checkLSNs(h, lg, r)
	checkObservations(h, lg, r)
	checkNodesMonotone(h, r)
	checkIsolation(h, r)
	checkDigests(h, r)

	sort.SliceStable(r.Anomalies, func(i, j int) bool { return r.Anomalies[i].Kind < r.Anomalies[j].Kind })
	for _, a := range r.Anomalies {
		r.ByKind[a.Kind]++
	}
	return r
}

// answered says whether a read got an answer that says what the key was.
func answered(rd *Read) bool {
	return rd.HTTP == 200 || (rd.HTTP == 404 && len(rd.Obs) > 0)
}

// checkLinearizable gives each key's operations to Porcupine: the writes (an
// operation for each logical write) and the reads that must see every write
// that was answered before they began.
func checkLinearizable(h *History, lg map[int64]*Logical, opt Options, r *Report) {
	end := h.End + 1
	perKey := map[int][]porcupine.Operation{}
	for _, l := range lg {
		in := WriteIn{Kind: l.Kind, Ver: l.Ver, Retried: l.Retried}
		op := porcupine.Operation{ClientId: l.Th, Input: in, Call: l.First}
		if l.Answered != nil {
			op.Output = WriteOut{Known: true, Status: l.Answered.Op.Status}
			op.Return = l.Answered.W.Ret
		} else {
			op.Output = WriteOut{}
			op.Return = end
		}
		perKey[l.Key] = append(perKey[l.Key], op)
	}
	for _, rd := range h.Reads {
		if !answered(rd) || (rd.Mode != "strong" && rd.Mode != "final") {
			continue
		}
		for _, o := range rd.Obs {
			ver := int64(-1)
			if o.Ver != nil {
				ver = int64(*o.Ver)
			}
			perKey[o.Key] = append(perKey[o.Key], porcupine.Operation{
				ClientId: rd.Th, Input: ReadIn{}, Call: rd.Inv,
				Output: ReadOut{Live: o.Live, Ver: ver}, Return: rd.Ret,
			})
		}
	}
	keys := make([]int, 0, len(perKey))
	for k := range perKey {
		keys = append(keys, k)
	}
	sort.Ints(keys)

	workers := opt.Workers
	if workers < 1 {
		workers = 1
	}
	var mu sync.Mutex
	var wg sync.WaitGroup
	todo := make(chan int)
	started := time.Now()
	model := KeyModel()
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for k := range todo {
				ops := perKey[k]
				sort.SliceStable(ops, func(i, j int) bool { return ops[i].Call < ops[j].Call })
				res, info := porcupine.CheckOperationsVerbose(model, ops, opt.Timeout)
				mu.Lock()
				r.Stats.Partitions++
				r.Stats.PartitionOps += len(ops)
				if len(ops) > r.Stats.LargestPart {
					r.Stats.LargestPart = len(ops)
				}
				switch res {
				case porcupine.Illegal:
					r.add("not-linearizable", k, "the %d operations on key %d have no order that a register with the service's rules explains%s",
						len(ops), k, visualize(opt, model, info, k))
				case porcupine.Unknown:
					r.add("checker-gave-up", k, "no verdict on key %d in %v (%d operations)", k, opt.Timeout, len(ops))
				}
				mu.Unlock()
			}
		}()
	}
	for _, k := range keys {
		todo <- k
	}
	close(todo)
	wg.Wait()
	r.Stats.LinearizeMillis = time.Since(started).Milliseconds()
}

func visualize(opt Options, model porcupine.Model, info porcupine.LinearizationInfo, key int) string {
	if opt.VizDir == "" {
		return ""
	}
	if err := os.MkdirAll(opt.VizDir, 0o755); err != nil {
		return ""
	}
	path := filepath.Join(opt.VizDir, fmt.Sprintf("key-%d.html", key))
	f, err := os.Create(path)
	if err != nil {
		return ""
	}
	defer f.Close()
	if err := porcupine.Visualize(model, info, f); err != nil {
		return ""
	}
	return " (drawn in " + path + ")"
}
