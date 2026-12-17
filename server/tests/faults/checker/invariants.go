package main

// What the log positions say. Every write that was answered has a position in
// the one log the leaders append to, and every read says the position of the
// catalog it read: the catalog holds exactly the operations up to it. So,
// beside what Porcupine finds from the order of invocations and answers, these
// hold of any correct run and need no model of the register:
//
//   - two answered writes never have the same position (two leaders that each
//     answered a write at the same index: split brain);
//   - an operation that began after another was answered, or after a read
//     returned, has a higher position than either (an answer that was not
//     committed, a log that went back);
//   - a read that carried x-min-lsn is answered at a position that is not below
//     it (the stale read the header is there to prevent);
//   - a read at position L has every write answered at or below L (a lost
//     acknowledged write), and nothing that no write ever carried;
//   - reads of a key at the same position agree and, as the position grows,
//     the version of a key never falls (replicas that diverged; versions going
//     backwards);
//   - a node's own position does not fall while the process lives.

import (
	"fmt"
	"sort"
	"strconv"

	"github.com/cespare/xxhash/v2"
)

// point is something that happened at log positions: a write that was
// answered (positions from min to max) or a read (at one).
type point struct {
	inv, ret   int64
	min, max   uint64
	read       bool
	needsToken bool // a strong read: its x-min-lsn must be at least what it follows
	token      uint64
	desc       string
}

func writePoints(h *History) []point {
	var ps []point
	for _, w := range h.Writes {
		if w.Outcome != "ok" || len(w.Ops) == 0 {
			continue
		}
		p := point{inv: w.Inv, ret: w.Ret, min: ^uint64(0)}
		for _, op := range w.Ops {
			p.min = min(p.min, op.LSN)
			p.max = max(p.max, op.LSN)
		}
		p.desc = fmt.Sprintf("write %d on node %d (positions %d to %d)", w.ID, w.Node, p.min, p.max)
		ps = append(ps, p)
	}
	return ps
}

func readPoints(h *History) []point {
	var ps []point
	for _, rd := range h.Reads {
		if !answered(rd) {
			continue
		}
		ps = append(ps, point{
			inv: rd.Inv, ret: rd.Ret, min: rd.LSN, max: rd.LSN, read: true,
			needsToken: rd.Mode == "strong", token: rd.Min,
			desc: fmt.Sprintf("%s read %d on node %d (at position %d)", rd.Mode, rd.ID, rd.Node, rd.LSN),
		})
	}
	return ps
}

func checkLSNs(h *History, lg map[int64]*Logical, r *Report) {
	type pos struct {
		lsn  uint64
		desc string
	}
	// Positions are unique.
	var all []pos
	for _, w := range h.Writes {
		if w.Outcome != "ok" {
			continue
		}
		var last uint64
		for i, op := range w.Ops {
			if op.LSN == 0 {
				r.add("harness", op.Key, "write %d was answered with no position for operation %d", w.ID, op.LID)
				continue
			}
			if i > 0 && op.LSN <= last {
				r.add("lsn-order", op.Key, "write %d (a batch): operation %d has position %d, not above the one before it (%d)", w.ID, op.LID, op.LSN, last)
			}
			last = op.LSN
			all = append(all, pos{op.LSN, fmt.Sprintf("write %d on node %d: %s v%d of key %d (%s)", w.ID, w.Node, op.Kind, op.Ver, op.Key, op.Status)})
		}
	}
	sort.SliceStable(all, func(i, j int) bool { return all[i].lsn < all[j].lsn })
	for i := 1; i < len(all); i++ {
		if all[i].lsn == all[i-1].lsn {
			r.add("duplicate-lsn", -1, "log position %d was answered to two writes: %s; and %s", all[i].lsn, all[i-1].desc, all[i].desc)
		}
	}

	// What follows what.
	writes, reads := writePoints(h), readPoints(h)
	before := append(append([]point(nil), writes...), reads...)
	sort.SliceStable(before, func(i, j int) bool { return before[i].ret < before[j].ret })
	after := append(append([]point(nil), writes...), reads...)
	sort.SliceStable(after, func(i, j int) bool { return after[i].inv < after[j].inv })
	var top uint64
	var topDesc string
	p := 0
	for _, b := range after {
		for p < len(before) && before[p].ret < b.inv {
			if before[p].max > top {
				top, topDesc = before[p].max, before[p].desc
			}
			p++
		}
		if !b.read && top > 0 && b.min <= top {
			r.add("lsn-order", -1, "%s began after %s, so it must be at a higher position than %d, but its lowest is %d", b.desc, topDesc, top, b.min)
		}
		if b.needsToken && b.token < top {
			r.add("harness", -1, "%s carried x-min-lsn %d, below %d that %s had answered before it began", b.desc, b.token, top, topDesc)
		}
	}

	// A read that carried a position is answered at or above it.
	for _, rd := range h.Reads {
		if answered(rd) && rd.Min > 0 && rd.LSN < rd.Min {
			r.add("stale-read", -1, "%s read %d on node %d carried x-min-lsn %d and was answered at position %d", rd.Mode, rd.ID, rd.Node, rd.Min, rd.LSN)
		}
	}
	// The last reads were made once every node had applied everything: they
	// are all at the position the group rested at.
	if len(h.Digests) > 0 {
		rest := h.Digests[0].LSN
		for _, rd := range h.Reads {
			if answered(rd) && rd.Mode == "final" && rd.LSN != rest {
				r.add("stale-read", -1, "final read %d on node %d was answered at position %d, and the group rested at %d", rd.ID, rd.Node, rd.LSN, rest)
			}
		}
	}
}

// keyView is what the history knows of the writes to one key.
type keyView struct {
	// answered, by position, and the highest version among them up to each.
	lsns   []uint64
	maxVer []uint64
	maxAt  []int // the index of the answered write that holds maxVer
	writes []answeredWrite
	// upserts and removals that were tried, by version: when the first
	// attempt began.
	upserts map[uint64]int64
	removes map[uint64]int64
}

type answeredWrite struct {
	lsn    uint64
	ver    uint64
	kind   string
	status string
	id     int64
}

func views(h *History, lg map[int64]*Logical) map[int]*keyView {
	vs := map[int]*keyView{}
	get := func(k int) *keyView {
		v := vs[k]
		if v == nil {
			v = &keyView{upserts: map[uint64]int64{}, removes: map[uint64]int64{}}
			vs[k] = v
		}
		return v
	}
	for _, l := range lg {
		v := get(l.Key)
		m := v.upserts
		if l.Kind == "remove" {
			m = v.removes
		}
		if at, ok := m[l.Ver]; !ok || l.First < at {
			m[l.Ver] = l.First
		}
		if l.Answered != nil {
			// Every attempt that was answered has its position.
			v.writes = append(v.writes, answeredWrite{
				lsn: l.Answered.Op.LSN, ver: l.Ver, kind: l.Kind, status: l.Answered.Op.Status, id: l.Answered.W.ID,
			})
		}
	}
	// Retries answered "ignored" are answered writes too, but the logical op holds
	// only the last attempt: that is the one that was answered.
	for _, v := range vs {
		sort.Slice(v.writes, func(i, j int) bool { return v.writes[i].lsn < v.writes[j].lsn })
		var top uint64
		at := 0
		for i, w := range v.writes {
			if w.ver > top {
				top, at = w.ver, i
			}
			v.lsns = append(v.lsns, w.lsn)
			v.maxVer = append(v.maxVer, top)
			v.maxAt = append(v.maxAt, at)
		}
	}
	return vs
}

// lowerBound is the highest version among the answered writes at or below
// position lsn, and the write that has it.
func (v *keyView) lowerBound(lsn uint64) (uint64, *answeredWrite) {
	n := sort.Search(len(v.lsns), func(i int) bool { return v.lsns[i] > lsn })
	if n == 0 {
		return 0, nil
	}
	return v.maxVer[n-1], &v.writes[v.maxAt[n-1]]
}

// removedAtOrAbove: a removal of the key at version ver or above was tried
// before t.
func (v *keyView) removedAtOrAbove(ver uint64, t int64) bool {
	for rv, at := range v.removes {
		if rv >= ver && at <= t {
			return true
		}
	}
	return false
}

type observation struct {
	rd   *Read
	obs  Obs
	live bool
	ver  *uint64
}

func checkObservations(h *History, lg map[int64]*Logical, r *Report) {
	vs := views(h, lg)
	perKey := map[int][]observation{}
	for _, rd := range h.Reads {
		if !answered(rd) {
			continue
		}
		for _, o := range rd.Obs {
			v := vs[o.Key]
			if v == nil {
				v = &keyView{upserts: map[uint64]int64{}, removes: map[uint64]int64{}}
			}
			// What a lookup shows may be later than its position, but not before
			// it: it is held to the writes at or below it, and to nothing that is
			// about being at exactly a position (unless the node is at rest).
			exact := !o.Lookup || rd.Mode == "final"
			if exact {
				perKey[o.Key] = append(perKey[o.Key], observation{rd: rd, obs: o, live: o.Live, ver: o.Ver})
			}
			bound, src := v.lowerBound(rd.LSN)
			what := fmt.Sprintf("%s read %d on node %d at position %d", rd.Mode, rd.ID, rd.Node, rd.LSN)
			missed := func(saw string) {
				r.add("read-misses-write", o.Key, "%s saw key %d %s, but write %d (position %d: %s v%d, %s) is at or below that position",
					what, o.Key, saw, src.id, src.lsn, src.kind, src.ver, src.status)
			}
			switch {
			case o.Live && o.Ver == nil:
				r.add("harness", o.Key, "%s: a live key with no version", what)
			case o.Live:
				ver := *o.Ver
				if ver < bound {
					missed(fmt.Sprintf("live at v%d", ver))
				}
				if at, ok := v.upserts[ver]; !ok || at > rd.Ret {
					r.add("phantom-value", o.Key, "%s saw key %d live at v%d, which no write had been sent", what, o.Key, ver)
				}
				if o.Rows != nil && exact && *o.Rows != ver+1 {
					r.add("content-mismatch", o.Key, "%s saw key %d at v%d with %d rows, not %d", what, o.Key, ver, *o.Rows, ver+1)
				}
			case o.Ver != nil:
				ver := *o.Ver
				if ver < bound {
					missed(fmt.Sprintf("not live at v%d", ver))
				}
				if at, ok := v.removes[ver]; ver > 0 && (!ok || at > rd.Ret) {
					r.add("phantom-value", o.Key, "%s saw key %d removed at v%d, which no removal had been sent", what, o.Key, ver)
				}
			default:
				if bound > 0 && !v.removedAtOrAbove(bound, rd.Ret) {
					missed("not live")
				}
			}
		}
	}

	// Reads of a key, by position.
	keys := make([]int, 0, len(perKey))
	for k := range perKey {
		keys = append(keys, k)
	}
	sort.Ints(keys)
	for _, k := range keys {
		obs := perKey[k]
		sort.SliceStable(obs, func(i, j int) bool { return obs[i].rd.LSN < obs[j].rd.LSN })
		var topVer uint64
		var top *observation
		i := 0
		for i < len(obs) {
			j := i
			for j < len(obs) && obs[j].rd.LSN == obs[i].rd.LSN {
				j++
			}
			group := obs[i:j]
			for a := 1; a < len(group); a++ {
				x, y := group[0], group[a]
				if x.live != y.live || (x.ver != nil && y.ver != nil && *x.ver != *y.ver) {
					r.add("replica-divergence", k, "reads %d (node %d) and %d (node %d), both at position %d, disagree about key %d: %s and %s",
						x.rd.ID, x.rd.Node, y.rd.ID, y.rd.Node, x.rd.LSN, k, describe(x), describe(y))
				}
			}
			for gi := range group {
				g := &group[gi]
				if g.ver == nil {
					continue
				}
				if top != nil && (*g.ver < topVer || (*g.ver == topVer && g.live != top.live)) {
					r.add("version-backwards", k, "key %d was %s at position %d (read %d, node %d) and is %s at position %d (read %d, node %d)",
						k, describe(*top), top.rd.LSN, top.rd.ID, top.rd.Node, describe(*g), g.rd.LSN, g.rd.ID, g.rd.Node)
				}
			}
			for gi := range group {
				g := &group[gi]
				if g.ver != nil && (top == nil || *g.ver > topVer) {
					topVer, top = *g.ver, g
				}
			}
			i = j
		}
	}
}

func describe(o observation) string {
	switch {
	case o.live && o.ver != nil:
		return fmt.Sprintf("live at v%d", *o.ver)
	case o.live:
		return "live"
	case o.ver != nil:
		return fmt.Sprintf("removed at v%d", *o.ver)
	}
	return "not live"
}

// checkNodesMonotone: a node's position does not go back while its process
// lives. A start of the node is a new process (a node that is killed comes
// back where its last checkpoint and its log leave it).
func checkNodesMonotone(h *History, r *Report) {
	starts := map[int][]int64{}
	for _, ev := range h.Nodes {
		if ev.What == "start" {
			starts[ev.Node] = append(starts[ev.Node], ev.T)
		}
	}
	type group struct{ node, incarnation int }
	groups := map[group][]*Read{}
	for _, rd := range h.Reads {
		if !answered(rd) {
			continue
		}
		// The process that answered is the one alive when the answer came: a
		// read that began while the node was down and connected as it came up
		// was answered by the new one.
		ss := starts[rd.Node]
		inc := sort.Search(len(ss), func(i int) bool { return ss[i] > rd.Ret })
		g := group{rd.Node, inc}
		groups[g] = append(groups[g], rd)
	}
	for g, reads := range groups {
		byRet := append([]*Read(nil), reads...)
		sort.SliceStable(byRet, func(i, j int) bool { return byRet[i].Ret < byRet[j].Ret })
		byInv := append([]*Read(nil), reads...)
		sort.SliceStable(byInv, func(i, j int) bool { return byInv[i].Inv < byInv[j].Inv })
		var top uint64
		var topRead *Read
		p := 0
		for _, b := range byInv {
			for p < len(byRet) && byRet[p].Ret < b.Inv {
				if byRet[p].LSN > top || topRead == nil {
					top, topRead = max(top, byRet[p].LSN), byRet[p]
				}
				p++
			}
			if topRead != nil && b.LSN < top {
				r.add("lsn-backwards", -1, "node %d (process %d): %s read %d answered at position %d after read %d had been answered at %d",
					g.node, g.incarnation, b.Mode, b.ID, b.LSN, topRead.ID, top)
			}
		}
	}
}

// IsolationStat says what became of the writes sent to a node while it was
// cut off from the group, and of those the others took meanwhile.
type IsolationStat struct {
	Node              int            `json:"node"`
	Detail            string         `json:"detail"`
	Seconds           float64        `json:"seconds"`
	Attempts          int            `json:"attempts"`           // writes begun at the node inside the cut
	ByHTTP            map[string]int `json:"by_http"`            // ... by what they were answered (0: nothing)
	Answered          int            `json:"answered"`           // ... answered 200, which they must not be
	AnsweredElsewhere int            `json:"answered_elsewhere"` // writes the other nodes answered inside the cut
}

// checkIsolation: a node that is cut off from both the others while a write
// begins and is answered, both inside the cut, committed it with nobody.
func checkIsolation(h *History, r *Report) {
	const margin = int64(100e6)
	for _, f := range h.Faults {
		if f.Kind != "isolate" {
			continue
		}
		isolated := map[int]bool{}
		for _, n := range f.Nodes {
			isolated[n] = true
		}
		st := IsolationStat{Detail: f.Detail, Seconds: float64(f.End-f.Start) / 1e9, ByHTTP: map[string]int{}}
		if len(f.Nodes) > 0 {
			st.Node = f.Nodes[0]
		}
		for _, w := range h.Writes {
			if w.Inv < f.Start+margin || w.Ret > f.End {
				continue
			}
			if !isolated[w.Node] {
				if w.Outcome == "ok" {
					st.AnsweredElsewhere++
				}
				continue
			}
			st.Attempts++
			st.ByHTTP[strconv.Itoa(w.HTTP)]++
			if w.Outcome == "ok" {
				st.Answered++
				r.add("ack-while-isolated", -1, "write %d on node %d was answered (HTTP %d) at %.3f s, inside the isolation of node %d from %.3f to %.3f s",
					w.ID, w.Node, w.HTTP, float64(w.Ret)/1e9, w.Node, float64(f.Start)/1e9, float64(f.End)/1e9)
			}
		}
		r.Stats.Isolations = append(r.Stats.Isolations, st)
	}
}

// checksum is the sum of the XXH64 of each row of the reference a key has at
// a version: the rows the driver writes are (hash base + key, t) for t from 0
// to the version.
func checksum(base uint32, key int, ver uint64) uint64 {
	var sum uint64
	var row [8]byte
	h := base + uint32(key)
	for t := uint64(0); t <= ver; t++ {
		row[0], row[1], row[2], row[3] = byte(h), byte(h>>8), byte(h>>16), byte(h>>24)
		row[4], row[5], row[6], row[7] = byte(t), byte(t>>8), byte(t>>16), byte(t>>24)
		sum += xxhash.Sum64(row[:])
	}
	return sum
}

// checkDigests: once the group was at rest each node's digests are what the
// writes make of their keys, and the same on every node.
func checkDigests(h *History, r *Report) {
	r.Stats.DigestNodes = len(h.Digests)
	if len(h.Digests) == 0 {
		r.add("no-final-state", -1, "the history has no digests of the nodes: the run did not reach its end")
		return
	}
	var first *Digest
	for _, d := range h.Digests {
		if len(d.Lines) > r.Stats.DigestKeys {
			r.Stats.DigestKeys = len(d.Lines)
		}
		for _, l := range d.Lines {
			if l.Rows != l.Version+1 {
				r.add("content-mismatch", l.Key, "node %d: key %d at v%d has %d rows, not %d", d.Node, l.Key, l.Version, l.Rows, l.Version+1)
				continue
			}
			if want := strconv.FormatUint(checksum(h.Meta.HashBase, l.Key, l.Version), 10); l.Checksum != want {
				r.add("content-mismatch", l.Key, "node %d: key %d at v%d has checksum %s, the rows written have %s", d.Node, l.Key, l.Version, l.Checksum, want)
			}
		}
		if first == nil {
			first = d
			continue
		}
		if d.LSN != first.LSN {
			r.add("replica-divergence", -1, "nodes %d and %d were at rest at positions %d and %d", first.Node, d.Node, first.LSN, d.LSN)
		}
		if diff := diffDigests(first.Lines, d.Lines); diff != "" {
			r.add("replica-divergence", -1, "nodes %d and %d hold different references at position %d: %s", first.Node, d.Node, first.LSN, diff)
		}
	}
}

func diffDigests(a, b []DigestLine) string {
	m := map[int]DigestLine{}
	for _, l := range a {
		m[l.Key] = l
	}
	var out []string
	for _, l := range b {
		x, ok := m[l.Key]
		switch {
		case !ok:
			out = append(out, fmt.Sprintf("key %d only in the second", l.Key))
		case x != l:
			out = append(out, fmt.Sprintf("key %d: v%d/%d rows/%s against v%d/%d rows/%s", l.Key, x.Version, x.Rows, x.Checksum, l.Version, l.Rows, l.Checksum))
		}
		delete(m, l.Key)
	}
	for k := range m {
		out = append(out, fmt.Sprintf("key %d only in the first", k))
	}
	sort.Strings(out)
	if len(out) > 5 {
		out = append(out[:5], fmt.Sprintf("and %d more", len(out)-5))
	}
	s := ""
	for i, o := range out {
		if i > 0 {
			s += "; "
		}
		s += o
	}
	return s
}
