package main

// The model of one key, as Porcupine checks it.
//
// A key is a register of a version and whether the key is live. The service's
// own rule for a write is the step function: a change at a version the key has,
// or older, is answered "ignored" and leaves the register as it was; a newer
// one sets the version (a removal leaves a removal record at its version, so a
// late upsert of an older version never brings the key back) and is answered
// "added" (the key had no live reference), "replaced" (it had one) or "removed".
//
// What makes it linearizable evidence rather than a log replay:
//
//   - A write that was answered is one operation whose answer, status
//     included, must be the one the register gives where the operation took
//     effect, which is somewhere between its invocation and its answer.
//   - A write that was never answered (a 503, a timeout, a connection that
//     broke: it may have landed, now or later) is an operation that has no
//     answer to hold it to and returns at the end of time. Placed last it is
//     "it never landed", placed earlier it is "it landed there", and only the
//     reads that follow can say which. The register's own deterministic step
//     is enough: no power set of states.
//   - The retries of one write are one operation, from the first attempt to the
//     answer of the last. A retry that lands after an earlier attempt did is
//     answered "ignored", whatever the register says where the operation is put,
//     so that answer is accepted wherever it is put.
//   - A read (a search that carried the position of everything the client had
//     seen, or a lookup after the group was at rest) sees the register where it
//     took effect, between its invocation and its answer.

import (
	"fmt"

	"github.com/anishathalye/porcupine"
)

// KeyState is the register.
type KeyState struct {
	Ver  uint64
	Live bool
}

// WriteIn is the input of a write operation.
type WriteIn struct {
	Kind    string
	Ver     uint64
	Retried bool
}

// WriteOut is its output: the status that was answered, if one was.
type WriteOut struct {
	Known  bool
	Status string
}

// ReadIn is the input of a read of the key (the key is the partition).
type ReadIn struct{}

// ReadOut is what the read saw: Ver is -1 when it cannot tell the version of a
// key that is not live (a search finds only live references).
type ReadOut struct {
	Live bool
	Ver  int64
}

// expected is the status the register answers a write with, and the register
// after it.
func expected(s KeyState, in WriteIn) (string, KeyState) {
	if in.Ver <= s.Ver {
		return "ignored", s
	}
	if in.Kind == "remove" {
		return "removed", KeyState{Ver: in.Ver, Live: false}
	}
	status := "added"
	if s.Live {
		status = "replaced"
	}
	return status, KeyState{Ver: in.Ver, Live: true}
}

func step(state, input, output interface{}) (bool, interface{}) {
	s := state.(KeyState)
	switch in := input.(type) {
	case WriteIn:
		out := output.(WriteOut)
		status, next := expected(s, in)
		if out.Known && out.Status != status && !(in.Retried && out.Status == "ignored") {
			return false, s
		}
		return true, next
	case ReadIn:
		out := output.(ReadOut)
		if out.Live != s.Live {
			return false, s
		}
		if out.Ver >= 0 && uint64(out.Ver) != s.Ver {
			return false, s
		}
		return true, s
	}
	panic(fmt.Sprintf("an operation of type %T", input))
}

func hashState(state interface{}) uint64 {
	s := state.(KeyState)
	h := s.Ver << 1
	if s.Live {
		h |= 1
	}
	return h
}

func describeOperation(input, output interface{}) string {
	switch in := input.(type) {
	case WriteIn:
		out := output.(WriteOut)
		retried := ""
		if in.Retried {
			retried = " (retried)"
		}
		if !out.Known {
			return fmt.Sprintf("%s v%d -> ? (never answered)", in.Kind, in.Ver)
		}
		return fmt.Sprintf("%s v%d -> %s%s", in.Kind, in.Ver, out.Status, retried)
	case ReadIn:
		out := output.(ReadOut)
		ver := ""
		if out.Ver >= 0 {
			ver = fmt.Sprintf(" v%d", out.Ver)
		}
		if out.Live {
			return "read -> live" + ver
		}
		return "read -> not live" + ver
	}
	return "?"
}

func describeState(state interface{}) string {
	s := state.(KeyState)
	if s.Live {
		return fmt.Sprintf("live v%d", s.Ver)
	}
	if s.Ver == 0 {
		return "never written"
	}
	return fmt.Sprintf("removed at v%d", s.Ver)
}

// KeyModel is the model of one key.
func KeyModel() porcupine.Model {
	return porcupine.Model{
		Init:              func() interface{} { return KeyState{} },
		Step:              step,
		Equal:             func(a, b interface{}) bool { return a.(KeyState) == b.(KeyState) },
		Hash:              hashState,
		DescribeOperation: describeOperation,
		DescribeState:     describeState,
	}
}
