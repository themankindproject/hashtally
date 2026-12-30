package main

// The history the driver writes (server/tests/faults): one JSON object a
// line, `e` telling which kind. Times are nanoseconds since the run began,
// read from one monotonic clock, so that the order of two of them is the order
// things happened in.

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"sort"
)

// Meta is the first line: what the run was.
type Meta struct {
	Version  int    `json:"version"`
	Seed     uint64 `json:"seed"`
	HashBase uint32 `json:"hash_base"`
	VMax     uint64 `json:"vmax"`
	Nodes    []int  `json:"nodes"`
	Variant  string `json:"variant"`
}

// WOp is one operation of a write request. A batch has several; each one is
// its own operation as far as the model goes. `LID` names the operation
// across the retries of its request.
type WOp struct {
	LID    int64  `json:"lid"`
	Key    int    `json:"key"`
	Kind   string `json:"kind"` // "upsert" or "remove"
	Ver    uint64 `json:"ver"`
	Status string `json:"status,omitempty"` // as answered: added, replaced, removed, ignored
	LSN    uint64 `json:"lsn,omitempty"`
}

// Write is one write request to one node: an attempt.
type Write struct {
	ID      int64  `json:"id"`
	Th      int    `json:"th"`
	Node    int    `json:"node"`
	Inv     int64  `json:"inv"`
	Ret     int64  `json:"ret"`
	HTTP    int    `json:"http"`
	Outcome string `json:"outcome"` // ok, indeterminate (may have landed), error (unexpected answer)
	Try     int    `json:"try"`
	Ops     []WOp  `json:"ops"`
	Note    string `json:"note,omitempty"`
}

// Obs is what a read saw of one key.
type Obs struct {
	Key  int     `json:"key"`
	Live bool    `json:"live"`
	Ver  *uint64 `json:"ver,omitempty"` // a live key's version; a removed key's only when the read can tell
	Rows *uint64 `json:"rows,omitempty"`
	// Lookup: the key was read by a lookup (GET), which reads the key table as
	// it is: it can be ahead of the log position the answer names, by the
	// operations applied and not yet published, and never behind it. A search
	// is of the catalog at exactly its position.
	Lookup bool `json:"lookup,omitempty"`
}

// Read is one search or lookup.
type Read struct {
	ID   int64  `json:"id"`
	Th   int    `json:"th"`
	Node int    `json:"node"`
	Inv  int64  `json:"inv"`
	Ret  int64  `json:"ret"`
	Mode string `json:"mode"` // strong, final (both after every write that was answered), session, get
	Min  uint64 `json:"min"`  // the x-min-lsn it carried
	HTTP int    `json:"http"`
	LSN  uint64 `json:"lsn"`
	Obs  []Obs  `json:"obs,omitempty"`
}

// Fault is something done to the group for a while.
type Fault struct {
	Kind   string `json:"kind"`
	Start  int64  `json:"start"`
	End    int64  `json:"end"`
	Nodes  []int  `json:"nodes"`
	Detail string `json:"detail,omitempty"`
}

// NodeEvent is a node started, killed, paused, ...
type NodeEvent struct {
	T    int64  `json:"t"`
	Node int    `json:"node"`
	What string `json:"what"`
}

// DigestLine is a line of /v1/admin/digests.
type DigestLine struct {
	Key      int    `json:"key"`
	Version  uint64 `json:"version"`
	Rows     uint64 `json:"rows"`
	Checksum string `json:"checksum"`
}

// Digest is the whole of what a node's digests said once the group was at rest.
type Digest struct {
	Node  int          `json:"node"`
	LSN   uint64       `json:"lsn"`
	Lines []DigestLine `json:"lines"`
}

// Problem is something the driver saw that is not an operation. Kind is the
// kind of finding it is, for what the service did wrong ("e": "finding"), and
// empty for what went wrong with the run ("e": "problem").
type Problem struct {
	T    int64  `json:"t"`
	Kind string `json:"kind"`
	Msg  string `json:"msg"`
}

// History is a run.
type History struct {
	Meta     Meta
	Writes   []*Write
	Reads    []*Read
	Faults   []*Fault
	Nodes    []*NodeEvent
	Digests  []*Digest
	Problems []*Problem
	// End is the last time anything in the history happened.
	End int64
}

type line struct {
	E string `json:"e"`
}

// Parse reads a history.
func Parse(r io.Reader) (*History, error) {
	h := &History{}
	br := bufio.NewReaderSize(r, 1<<20)
	n := 0
	seenMeta := false
	for {
		raw, err := br.ReadBytes('\n')
		if len(bytes.TrimSpace(raw)) > 0 {
			n++
			if perr := h.add(raw, &seenMeta); perr != nil {
				return nil, fmt.Errorf("line %d: %w", n, perr)
			}
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
	}
	if !seenMeta {
		return nil, fmt.Errorf("the history has no meta line")
	}
	sort.Slice(h.Nodes, func(i, j int) bool { return h.Nodes[i].T < h.Nodes[j].T })
	return h, nil
}

func (h *History) touch(t int64) {
	if t > h.End {
		h.End = t
	}
}

func (h *History) add(raw []byte, seenMeta *bool) error {
	var l line
	if err := json.Unmarshal(raw, &l); err != nil {
		return err
	}
	switch l.E {
	case "meta":
		if err := json.Unmarshal(raw, &h.Meta); err != nil {
			return err
		}
		if h.Meta.Version != 1 {
			return fmt.Errorf("history version %d, this checker reads 1", h.Meta.Version)
		}
		*seenMeta = true
	case "write":
		w := &Write{}
		if err := json.Unmarshal(raw, w); err != nil {
			return err
		}
		if w.Ret < w.Inv {
			return fmt.Errorf("write %d returned before it was invoked", w.ID)
		}
		h.touch(w.Ret)
		h.Writes = append(h.Writes, w)
	case "read":
		rd := &Read{}
		if err := json.Unmarshal(raw, rd); err != nil {
			return err
		}
		if rd.Ret < rd.Inv {
			return fmt.Errorf("read %d returned before it was invoked", rd.ID)
		}
		h.touch(rd.Ret)
		h.Reads = append(h.Reads, rd)
	case "fault":
		f := &Fault{}
		if err := json.Unmarshal(raw, f); err != nil {
			return err
		}
		h.touch(f.End)
		h.Faults = append(h.Faults, f)
	case "node":
		ev := &NodeEvent{}
		if err := json.Unmarshal(raw, ev); err != nil {
			return err
		}
		h.touch(ev.T)
		h.Nodes = append(h.Nodes, ev)
	case "digest":
		d := &Digest{}
		if err := json.Unmarshal(raw, d); err != nil {
			return err
		}
		h.Digests = append(h.Digests, d)
	case "problem", "finding":
		p := &Problem{}
		if err := json.Unmarshal(raw, p); err != nil {
			return err
		}
		h.touch(p.T)
		h.Problems = append(h.Problems, p)
	default:
		return fmt.Errorf("a line of kind %q", l.E)
	}
	return nil
}
