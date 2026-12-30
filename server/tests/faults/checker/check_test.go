package main

import (
	"strconv"
	"strings"
	"testing"
	"time"
)

// A history is built by hand: times are in milliseconds, kept in nanoseconds
// as the driver writes them.
type builder struct {
	h  *History
	id int64
}

const ms = int64(1e6)

func newBuilder() *builder {
	return &builder{h: &History{Meta: Meta{Version: 1, HashBase: 1000, VMax: 100, Nodes: []int{1, 2, 3}}}}
}

func up(lid int64, key int, ver uint64, status string, lsn uint64) WOp {
	return WOp{LID: lid, Key: key, Kind: "upsert", Ver: ver, Status: status, LSN: lsn}
}

func rm(lid int64, key int, ver uint64, status string, lsn uint64) WOp {
	return WOp{LID: lid, Key: key, Kind: "remove", Ver: ver, Status: status, LSN: lsn}
}

// unanswered strips the answer from an operation.
func unanswered(op WOp) WOp {
	op.Status, op.LSN = "", 0
	return op
}

func v(n uint64) *uint64 { return &n }

func live(key int, ver uint64) Obs { return Obs{Key: key, Live: true, Ver: v(ver), Rows: v(ver + 1)} }
func gone(key int) Obs             { return Obs{Key: key} }
func goneAt(key int, ver uint64) Obs {
	return Obs{Key: key, Ver: v(ver)}
}

func (b *builder) write(node int, inv, ret int64, outcome string, ops ...WOp) *builder {
	b.id++
	b.h.Writes = append(b.h.Writes, &Write{ID: b.id, Th: int(b.id) % 4, Node: node, Inv: inv * ms, Ret: ret * ms, HTTP: 200, Outcome: outcome, Try: 1, Ops: ops})
	b.touch(ret)
	return b
}

func (b *builder) read(node int, mode string, min uint64, inv, ret int64, lsn uint64, obs ...Obs) *builder {
	b.id++
	b.h.Reads = append(b.h.Reads, &Read{ID: b.id, Th: int(b.id) % 4, Node: node, Inv: inv * ms, Ret: ret * ms, Mode: mode, Min: min, HTTP: 200, LSN: lsn, Obs: obs})
	b.touch(ret)
	return b
}

func (b *builder) fault(kind string, start, end int64, nodes ...int) *builder {
	b.h.Faults = append(b.h.Faults, &Fault{Kind: kind, Start: start * ms, End: end * ms, Nodes: nodes})
	return b
}

func (b *builder) node(t int64, node int, what string) *builder {
	b.h.Nodes = append(b.h.Nodes, &NodeEvent{T: t * ms, Node: node, What: what})
	return b
}

func (b *builder) touch(t int64) {
	if t*ms > b.h.End {
		b.h.End = t * ms
	}
}

// rest adds the digests of three nodes that agree and hold lines.
func (b *builder) rest(lsn uint64, lines ...DigestLine) *builder {
	for n := 1; n <= 3; n++ {
		b.h.Digests = append(b.h.Digests, &Digest{Node: n, LSN: lsn, Lines: lines})
	}
	return b
}

func dl(key int, ver uint64) DigestLine {
	return DigestLine{Key: key, Version: ver, Rows: ver + 1, Checksum: strconv.FormatUint(checksum(1000, key, ver), 10)}
}

func (b *builder) check() *Report {
	return Check(b.h, Options{Timeout: 10 * time.Second, Workers: 2})
}

func kinds(r *Report) string {
	var ks []string
	for k, n := range r.ByKind {
		ks = append(ks, k+":"+strconv.Itoa(n))
	}
	return strings.Join(ks, " ")
}

func wantClean(t *testing.T, r *Report) {
	t.Helper()
	if len(r.Anomalies) != 0 {
		t.Fatalf("expected no anomaly, got %s: %+v", kinds(r), r.Anomalies)
	}
}

func wantKind(t *testing.T, r *Report, kind string) {
	t.Helper()
	if r.ByKind[kind] == 0 {
		t.Fatalf("expected an anomaly of kind %q, got [%s]: %+v", kind, kinds(r), r.Anomalies)
	}
}

// What the driver says went wrong with the run is the driver's, and what it
// saw the service do is a finding of its own kind.
func TestWhatTheDriverSaw(t *testing.T) {
	h, err := Parse(strings.NewReader(`{"e":"meta","version":1,"seed":1,"hash_base":1000,"vmax":100,"nodes":[1,2,3]}
{"e":"problem","t":1000000,"msg":"no leader"}
{"e":"finding","t":2000000,"kind":"forgotten-vote","msg":"node 2"}
`))
	if err != nil {
		t.Fatal(err)
	}
	r := Check(h, Options{Timeout: 10 * time.Second, Workers: 2})
	if r.ByKind["driver"] != 1 || r.ByKind["forgotten-vote"] != 1 {
		t.Fatalf("expected one of each, got [%s]: %+v", kinds(r), r.Anomalies)
	}
}

func TestACleanHistory(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 1, "added", 10))
	b.write(2, 20, 30, "ok", up(2, 5, 2, "replaced", 11))
	b.read(3, "strong", 11, 40, 50, 11, live(5, 2))
	b.write(1, 60, 70, "ok", rm(3, 5, 3, "removed", 12))
	b.read(2, "strong", 12, 80, 90, 12, gone(5))
	b.read(1, "get", 0, 85, 95, 12, goneAt(5, 3))
	b.write(3, 100, 110, "ok", up(4, 5, 4, "added", 13))
	b.write(1, 120, 130, "ok", up(5, 5, 2, "ignored", 14)) // a stale replay
	b.read(3, "final", 14, 200, 210, 14, live(5, 4))
	b.rest(14, dl(5, 4))
	r := b.check()
	wantClean(t, r)
	if r.Stats.Partitions != 1 || r.Stats.WritesAnswered != 5 {
		t.Fatalf("stats: %+v", r.Stats)
	}
}

func TestALostAcknowledgedWrite(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.write(1, 20, 30, "ok", up(2, 5, 5, "replaced", 11))
	// A read that began after the write was answered, and asked for its
	// position, sees the version before it.
	b.read(2, "strong", 11, 40, 50, 12, live(5, 3))
	b.rest(12, dl(5, 5))
	r := b.check()
	wantKind(t, r, "not-linearizable")
	wantKind(t, r, "read-misses-write")
}

func TestAStaleReadPastItsMinLSN(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 1, "added", 10))
	b.read(2, "strong", 10, 20, 30, 8, gone(5))
	b.rest(10, dl(5, 1))
	r := b.check()
	wantKind(t, r, "stale-read")
}

func TestVersionsGoingBackwards(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 4, "added", 10))
	b.write(1, 20, 30, "ok", up(2, 5, 5, "replaced", 11))
	// Two reads of other nodes, neither with a position that would hold the
	// real-time order against them: the log positions order them.
	b.read(2, "get", 0, 40, 50, 11, live(5, 5))
	b.read(3, "session", 0, 60, 70, 12, live(5, 4))
	b.rest(12, dl(5, 5))
	r := b.check()
	wantKind(t, r, "version-backwards")
}

func TestTwoWritesAnsweredAtOnePosition(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 1, "added", 10))
	b.write(2, 5, 12, "ok", up(2, 6, 1, "added", 10))
	b.rest(10, dl(5, 1), dl(6, 1))
	wantKind(t, b.check(), "duplicate-lsn")
}

func TestAWriteAfterAnAnswerHasAHigherPosition(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 1, "added", 20))
	b.write(2, 20, 30, "ok", up(2, 6, 1, "added", 15))
	b.rest(20, dl(5, 1), dl(6, 1))
	wantKind(t, b.check(), "lsn-order")

	// And after a read that was answered at a position.
	c := newBuilder()
	c.read(1, "get", 0, 0, 10, 30)
	c.write(2, 20, 30, "ok", up(2, 6, 1, "added", 25))
	c.rest(25, dl(6, 1))
	wantKind(t, c.check(), "lsn-order")
}

func TestAnAnswerInsideAnIsolation(t *testing.T) {
	b := newBuilder()
	b.fault("isolate", 100, 500, 1)
	b.write(1, 200, 250, "ok", up(1, 5, 1, "added", 10))
	b.write(1, 600, 650, "ok", up(2, 5, 2, "replaced", 11)) // after the heal: fine
	b.write(1, 150, 700, "ok", up(3, 6, 1, "added", 12))    // began and ended outside it: fine
	b.rest(12, dl(5, 2), dl(6, 1))
	r := b.check()
	if r.ByKind["ack-while-isolated"] != 1 {
		t.Fatalf("got [%s]: %+v", kinds(r), r.Anomalies)
	}
}

func TestAWriteNeverAnsweredMayHaveLandedOrNot(t *testing.T) {
	// Either way is a history a correct service makes.
	for _, saw := range []uint64{5, 7} {
		b := newBuilder()
		b.write(1, 0, 10, "ok", up(1, 5, 5, "added", 10))
		b.write(2, 20, 0, "indeterminate", unanswered(up(2, 5, 7, "", 0)))
		b.h.Writes[1].Ret = 25 * ms
		b.read(3, "strong", 10, 40, 50, 12, live(5, saw))
		b.read(3, "strong", 12, 60, 70, 13, live(5, saw))
		b.rest(13, dl(5, saw))
		wantClean(t, b.check())
	}
	// But not both: one read saw it land, a later one saw it did not.
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 5, "added", 10))
	b.write(2, 20, 25, "indeterminate", unanswered(up(2, 5, 7, "", 0)))
	b.read(3, "strong", 10, 40, 50, 12, live(5, 7))
	b.read(3, "strong", 12, 60, 70, 13, live(5, 5))
	b.rest(13, dl(5, 5))
	wantKind(t, b.check(), "not-linearizable")
}

func TestARetryAnsweredIgnoredAndWrongStatuses(t *testing.T) {
	b := newBuilder()
	// The first attempt did not answer; the retry did, and says the first landed.
	b.write(1, 0, 5, "indeterminate", unanswered(up(1, 5, 3, "", 0)))
	b.write(2, 10, 20, "ok", up(1, 5, 3, "ignored", 11))
	b.read(3, "strong", 11, 30, 40, 11, live(5, 3))
	b.rest(11, dl(5, 3))
	wantClean(t, b.check())

	// A first attempt that answered "ignored" for a key that was never written
	// is a wrong status.
	c := newBuilder()
	c.write(1, 0, 10, "ok", up(1, 5, 3, "ignored", 10))
	c.rest(10)
	wantKind(t, c.check(), "not-linearizable")

	// "added" for a key that is live.
	d := newBuilder()
	d.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	d.write(1, 20, 30, "ok", up(2, 5, 4, "added", 11))
	d.rest(11, dl(5, 4))
	wantKind(t, d.check(), "not-linearizable")
}

func TestAVersionNoWriteCarried(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.read(2, "get", 0, 20, 30, 10, live(5, 9))
	b.rest(10, dl(5, 3))
	wantKind(t, b.check(), "phantom-value")
}

func TestRowsThatAreNotTheVersions(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	o := live(5, 3)
	o.Rows = v(2)
	b.read(2, "get", 0, 20, 30, 10, o)
	b.rest(10, dl(5, 3))
	wantKind(t, b.check(), "content-mismatch")
}

func TestDigestsThatDisagree(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.h.Digests = []*Digest{
		{Node: 1, LSN: 10, Lines: []DigestLine{dl(5, 3)}},
		{Node: 2, LSN: 10, Lines: nil},
	}
	wantKind(t, b.check(), "replica-divergence")

	c := newBuilder()
	bad := dl(5, 3)
	bad.Checksum = "1"
	c.h.Digests = []*Digest{{Node: 1, LSN: 10, Lines: []DigestLine{bad}}}
	wantKind(t, c.check(), "content-mismatch")

	wantKind(t, newBuilder().check(), "no-final-state")
}

func TestANodesPositionDoesNotFallUntilItRestarts(t *testing.T) {
	b := newBuilder()
	b.read(1, "get", 0, 0, 10, 50)
	b.read(1, "get", 0, 20, 30, 40)
	b.rest(50)
	wantKind(t, b.check(), "lsn-backwards")

	c := newBuilder()
	c.read(1, "get", 0, 0, 10, 50)
	c.node(15, 1, "kill").node(16, 1, "start")
	c.read(1, "get", 0, 20, 30, 40)
	c.rest(50)
	wantClean(t, c.check())

	// A read that began while the node was down and was answered by the
	// process that came up is of the new one.
	d := newBuilder()
	d.read(1, "get", 0, 0, 10, 50)
	d.node(15, 1, "kill").node(25, 1, "start")
	d.read(1, "get", 0, 20, 30, 40)
	d.rest(50)
	wantClean(t, d.check())
}

func TestReadsAtOnePositionAgree(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.write(1, 20, 30, "ok", up(2, 5, 4, "replaced", 11))
	b.read(2, "get", 0, 40, 50, 11, live(5, 4))
	b.read(3, "get", 0, 40, 50, 11, live(5, 3))
	b.rest(11, dl(5, 4))
	wantKind(t, b.check(), "replica-divergence")
}

// A lookup reads the key table as it is, which can be an operation ahead of
// the position its answer names: not a divergence, and not a version that went
// backwards; but never behind that position.
func TestALookupMayBeAheadOfItsPositionButNotBehindIt(t *testing.T) {
	ahead := func(o Obs) Obs { o.Lookup = true; return o }
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.write(1, 20, 30, "ok", up(2, 5, 4, "replaced", 11))
	b.read(2, "session", 10, 40, 50, 10, live(5, 3))
	b.read(2, "get", 0, 60, 70, 10, ahead(live(5, 4)))
	b.read(3, "get", 0, 60, 70, 11, ahead(live(5, 4)))
	b.rest(11, dl(5, 4))
	wantClean(t, b.check())

	// Behind: at position 11 the write at 11 must be seen.
	c := newBuilder()
	c.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	c.write(1, 20, 30, "ok", up(2, 5, 4, "replaced", 11))
	c.read(2, "get", 0, 60, 70, 11, ahead(live(5, 3)))
	c.rest(11, dl(5, 4))
	wantKind(t, c.check(), "read-misses-write")

	// And not a version no write had been sent.
	d := newBuilder()
	d.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	d.read(2, "get", 0, 60, 70, 10, ahead(live(5, 9)))
	d.rest(10, dl(5, 3))
	wantKind(t, d.check(), "phantom-value")
}

func TestFinalReadsAreAtTheRestingPosition(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.read(2, "final", 0, 20, 30, 10, live(5, 3))
	b.read(3, "final", 0, 20, 30, 9, gone(5))
	b.rest(10, dl(5, 3))
	wantKind(t, b.check(), "stale-read")
}

func TestAStrongReadWithTooLowAToken(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "ok", up(1, 5, 3, "added", 10))
	b.read(2, "strong", 5, 20, 30, 10, live(5, 3))
	b.rest(10, dl(5, 3))
	wantKind(t, b.check(), "harness")
}

func TestUnexpectedAnswers(t *testing.T) {
	b := newBuilder()
	b.write(1, 0, 10, "error", unanswered(up(1, 5, 3, "", 0)))
	b.h.Writes[0].HTTP = 500
	b.id++
	b.h.Reads = append(b.h.Reads, &Read{ID: b.id, Node: 2, Mode: "strong", Inv: 20 * ms, Ret: 30 * ms, HTTP: 500})
	b.rest(10)
	r := b.check()
	if r.ByKind["unexpected-response"] != 2 {
		t.Fatalf("got [%s]", kinds(r))
	}
}

// Reads that overlap a write may see it or not; many readers and a writer
// that goes on for a long time must not take long to check.
func TestALongHistoryIsChecked(t *testing.T) {
	b := newBuilder()
	var lsn uint64 = 10
	for i := 1; i <= 300; i++ {
		t0 := int64(i) * 10
		status := "replaced"
		if i == 1 {
			status = "added"
		}
		b.write(1, t0, t0+4, "ok", up(int64(i), 5, uint64(i), status, lsn))
		for r := 0; r < 6; r++ {
			// Readers whose answers are the version before or after the write.
			ver := uint64(i)
			if r%2 == 0 && i > 1 {
				ver = uint64(i - 1)
			}
			b.read(2+r%2, "get", 0, t0+int64(r), t0+int64(r)+3, lsn, live(5, ver))
		}
		lsn++
	}
	b.rest(lsn, dl(5, 300))
	r := b.check()
	// The "get" reads are not held to real time, only to the positions: those
	// that saw the version before the write at its own position are misses.
	for _, a := range r.Anomalies {
		if a.Kind != "read-misses-write" && a.Kind != "version-backwards" && a.Kind != "replica-divergence" {
			t.Fatalf("unexpected anomaly %+v", a)
		}
	}
	if r.Stats.Partitions != 1 {
		t.Fatalf("stats %+v", r.Stats)
	}
}
