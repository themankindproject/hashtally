package main

import (
	"fmt"
	"math"
	"sort"
)

// endOfTime is when an operation that never returned does.
const endOfTime = int64(math.MaxInt64 / 4)

// Attempt is one request that carried a logical write.
type Attempt struct {
	W  *Write
	Op *WOp
}

// Logical is a write as the client meant it: an operation and all the
// attempts to make it land, the first to the one that was answered.
type Logical struct {
	LID      int64
	Key      int
	Kind     string
	Ver      uint64
	Th       int
	First    int64 // the invocation of the first attempt
	Attempts []Attempt
	// Answered is the attempt that was, if any.
	Answered *Attempt
	// Retried: an attempt before the answered one was not answered.
	Retried bool
}

// logicals groups the attempts of a history by their operation's id. The
// problems it finds are of the history, not of the service.
func logicals(h *History) (map[int64]*Logical, []string) {
	var problems []string
	byLID := map[int64]*Logical{}
	writes := append([]*Write(nil), h.Writes...)
	sort.SliceStable(writes, func(i, j int) bool { return writes[i].Inv < writes[j].Inv })
	for _, w := range writes {
		for i := range w.Ops {
			op := &w.Ops[i]
			l, ok := byLID[op.LID]
			if !ok {
				l = &Logical{LID: op.LID, Key: op.Key, Kind: op.Kind, Ver: op.Ver, Th: w.Th, First: w.Inv}
				byLID[op.LID] = l
			} else if l.Key != op.Key || l.Kind != op.Kind || l.Ver != op.Ver {
				problems = append(problems, fmt.Sprintf("operation %d is two different writes in the history", op.LID))
				continue
			}
			a := Attempt{W: w, Op: op}
			l.Attempts = append(l.Attempts, a)
			if w.Outcome == "ok" {
				if op.Status == "" {
					problems = append(problems, fmt.Sprintf("write %d was answered and says no status for operation %d", w.ID, op.LID))
					continue
				}
				if l.Answered != nil {
					problems = append(problems, fmt.Sprintf("operation %d was answered twice (writes %d and %d)", op.LID, l.Answered.W.ID, w.ID))
					continue
				}
				l.Answered = &l.Attempts[len(l.Attempts)-1]
			}
		}
	}
	for _, l := range byLID {
		if l.Answered != nil {
			for _, a := range l.Attempts {
				if a.W != l.Answered.W && a.W.Inv < l.Answered.W.Inv {
					l.Retried = true
				}
			}
		}
	}
	return byLID, problems
}
