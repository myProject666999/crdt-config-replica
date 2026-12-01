package replica

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"sort"
	"sync"
)

// visible is the externally observable state of a single key: whether it
// exists and, if so, which value and clock the LWW register exposes.
type visible struct {
	exists bool
	value  string
	clock  Timestamp
}

// Replica is a single replica of the replicated configuration store. All
// methods are safe for concurrent use.
type Replica struct {
	mu      sync.Mutex
	id      string
	now     ClockFunc
	clock   hlc
	counter uint64 // last tag counter handed out by this replica

	// entries maps a key to its live dot set. A key exists iff its dot
	// set is non-empty (add-wins OR-Set); the visible value is the dot
	// with the greatest clock (LWW register over live dots).
	entries map[string]map[Tag]Dot

	// vector records every tag this replica has observed, including tags
	// whose dots have since been deleted. It is what stops a lagging
	// replica from resurrecting a deleted key.
	vector VectorClock

	logger *slog.Logger

	subsMu  sync.Mutex
	subs    map[int]func(key string)
	nextSub int
}

// New creates a replica with the given ID and physical clock source.
func New(id string, now ClockFunc) *Replica {
	if now == nil {
		panic("replica: nil clock")
	}
	return &Replica{
		id:      id,
		now:     now,
		entries: make(map[string]map[Tag]Dot),
		vector:  newVectorClock(),
		subs:    make(map[int]func(key string)),
	}
}

// SetLogger attaches a logger. Only keys and clocks are ever logged —
// never values, which may contain secrets.
func (r *Replica) SetLogger(l *slog.Logger) {
	r.mu.Lock()
	r.logger = l
	r.mu.Unlock()
}

func (r *Replica) log() *slog.Logger {
	r.mu.Lock()
	l := r.logger
	r.mu.Unlock()
	if l == nil {
		return slog.Default()
	}
	return l
}

// ID returns the replica's identifier.
func (r *Replica) ID() string { return r.id }

// Subscribe registers fn to be called once for every key whose visible
// result changes: newly appeared keys, keys whose winning value changed,
// and keys that disappeared. Callbacks run after the mutating operation
// has fully completed and never while the replica's internal lock is held,
// so a callback may safely call back into the replica. The returned
// function unregisters the callback.
func (r *Replica) Subscribe(fn func(key string)) (unsubscribe func()) {
	r.subsMu.Lock()
	r.nextSub++
	id := r.nextSub
	r.subs[id] = fn
	r.subsMu.Unlock()
	return func() {
		r.subsMu.Lock()
		delete(r.subs, id)
		r.subsMu.Unlock()
	}
}

// notify invokes subscribers outside the replica lock.
func (r *Replica) notify(keys []string) {
	if len(keys) == 0 {
		return
	}
	r.subsMu.Lock()
	fns := make([]func(string), 0, len(r.subs))
	for _, fn := range r.subs {
		fns = append(fns, fn)
	}
	r.subsMu.Unlock()
	for _, key := range keys {
		for _, fn := range fns {
			fn(key)
		}
	}
}

// visibleOf computes the visible state of a key. Caller must hold r.mu.
func (r *Replica) visibleOf(key string) visible {
	dots, ok := r.entries[key]
	if !ok || len(dots) == 0 {
		return visible{}
	}
	var best Dot
	first := true
	for _, d := range dots {
		if first || d.Clock.Compare(best.Clock) > 0 {
			best = d
			first = false
		}
	}
	return visible{exists: true, value: best.Value, clock: best.Clock}
}

// Put writes value under key. It mints a fresh tag (this replica's ID plus
// the next per-replica counter), adds it to the key's observed-remove set,
// and stamps the write with a new hybrid logical clock reading. The clock
// is monotonic even if the physical clock has been rolled back. Put
// returns the timestamp assigned to the write.
func (r *Replica) Put(key, value string) Timestamp {
	r.mu.Lock()
	r.counter++
	tag := Tag{Replica: r.id, Counter: r.counter}
	p, l := r.clock.local(r.now())
	ts := Timestamp{Physical: p, Logical: l, Replica: r.id}

	before := r.visibleOf(key)
	set, ok := r.entries[key]
	if !ok {
		set = make(map[Tag]Dot)
		r.entries[key] = set
	}
	set[tag] = Dot{Tag: tag, Value: value, Clock: ts}
	r.vector.observe(tag)
	after := r.visibleOf(key)
	r.mu.Unlock()

	r.log().Debug("put", "key", key, "tag", tag.String(), "physical", ts.Physical, "logical", ts.Logical)
	if before.exists != after.exists || (after.exists && before.value != after.value) {
		r.notify([]string{key})
	}
	return ts
}

// Delete removes the key's currently observed tags. Writes this replica
// has not yet observed (concurrent Puts elsewhere) are unaffected and will
// reappear when they synchronize in — add-wins semantics. Delete reports
// whether the key was present.
func (r *Replica) Delete(key string) bool {
	r.mu.Lock()
	_, ok := r.entries[key]
	if ok {
		delete(r.entries, key)
	}
	r.mu.Unlock()
	if ok {
		r.log().Debug("delete", "key", key)
		r.notify([]string{key})
	}
	return ok
}

// Get returns the visible value and its timestamp for key.
func (r *Replica) Get(key string) (value string, ts Timestamp, ok bool) {
	r.mu.Lock()
	v := r.visibleOf(key)
	r.mu.Unlock()
	return v.value, v.clock, v.exists
}

// Vector returns a copy of the replica's version vector.
func (r *Replica) Vector() VectorClock {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.vector.clone()
}

// Snapshot exports the full state as a Delta: every live entry plus the
// replica's complete version vector as context. It is equivalent to
// DeltaFor called with an empty vector.
func (r *Replica) Snapshot() Delta {
	return r.DeltaFor(newVectorClock())
}

// DeltaFor computes the incremental update for a peer holding the given
// vector. Every live key is included — a key's absence must unambiguously
// mean "the sender holds nothing live for it", or the receiver could not
// distinguish "deleted" from "nothing new" and reconciliation would either
// drop live keys or never propagate deletes. The incremental part is the
// payload: dots the peer's vector does not cover are sent in full, while
// covered dots travel as bare tags. Tags sitting in gaps of the peer's
// vector are not covered and are therefore (re)sent in full. The delta
// never contains deleted keys — deletes propagate through the context,
// not through tombstones.
func (r *Replica) DeltaFor(peer VectorClock) Delta {
	r.mu.Lock()
	defer r.mu.Unlock()
	d := Delta{
		Entries: make(map[string][]Dot, len(r.entries)),
		Context: r.vector.clone(),
	}
	for key, dots := range r.entries {
		list := make([]Dot, 0, len(dots))
		for _, dot := range dots {
			if peer.Covers(dot.Tag) {
				list = append(list, Dot{Tag: dot.Tag, TagOnly: true})
			} else {
				list = append(list, dot)
			}
		}
		sort.Slice(list, func(i, j int) bool {
			a, b := list[i].Tag, list[j].Tag
			if a.Replica != b.Replica {
				return a.Replica < b.Replica
			}
			return a.Counter < b.Counter
		})
		d.Entries[key] = list
	}
	return d
}

// Merge folds an incoming Delta — full state or incremental update — into
// the replica. It reports whether the replica's state changed.
//
// The merge has three phases:
//
//  1. Union: every incoming dot not yet observed is added and its tag and
//     clock are folded into the version vector and the HLC. Dots whose
//     tags are already covered by the local vector were observed (and
//     deleted) before; re-adding them would resurrect deleted keys, so
//     they are skipped.
//  2. Reconciliation: any local dot covered by the sender's context but
//     absent from the sender's live set for that key has been deleted by
//     the sender and is removed. This is how deletes propagate without
//     tombstones.
//
// The version vector is advanced only by dots actually received, never by
// the context alone: if a delta carrying r1:3 arrives before the delta
// carrying r1:2, the vector must stay at r1:1 (with r1:3 parked in the
// discrete gap set) so that r1:2 is still accepted when it finally shows
// up. Folding the context into the vector would make r1:2 look
// already-seen and permanently lose it.
func (r *Replica) Merge(d Delta) bool {
	r.mu.Lock()

	// Keys whose visible state may change: everything the delta touches
	// plus every local key holding a dot the delta's context covers.
	affected := make(map[string]struct{})
	for key := range d.Entries {
		affected[key] = struct{}{}
	}
	for key, dots := range r.entries {
		if _, ok := affected[key]; ok {
			continue
		}
		for tag := range dots {
			if d.Context.Covers(tag) {
				affected[key] = struct{}{}
				break
			}
		}
	}
	before := make(map[string]visible, len(affected))
	for key := range affected {
		before[key] = r.visibleOf(key)
	}

	changed := false

	// Phase 1: union of live dots. Bare tags (TagOnly) only assert the
	// sender still holds them; they carry no payload and are never
	// stored, nor may they advance the version vector — the receiver has
	// not observed that write's contents.
	for key, dots := range d.Entries {
		for _, dot := range dots {
			if dot.TagOnly {
				continue
			}
			set, ok := r.entries[key]
			if ok {
				if _, held := set[dot.Tag]; held {
					continue
				}
			}
			if r.vector.Covers(dot.Tag) {
				// Observed before and since deleted: a lagging
				// replica must not resurrect it.
				continue
			}
			if !ok {
				set = make(map[Tag]Dot)
				r.entries[key] = set
			}
			set[dot.Tag] = dot
			r.vector.observe(dot.Tag)
			r.clock.receive(dot.Clock.Physical, dot.Clock.Logical, r.now())
			changed = true
		}
	}

	// Phase 2: reconcile — drop local dots the sender has seen and
	// deleted.
	for key, dots := range r.entries {
		for tag := range dots {
			if d.Context.Covers(tag) && !d.has(key, tag) {
				delete(dots, tag)
				changed = true
			}
		}
		if len(dots) == 0 {
			delete(r.entries, key)
		}
	}

	// Collect keys whose visible result changed. Visibility for
	// subscriptions means existence and value — the three triggers are
	// "key appeared", "value changed", "key disappeared". A merge that
	// only adds a losing tag, or only advances the winning clock behind
	// an unchanged value, must not fire.
	var events []string
	for key, was := range before {
		now := r.visibleOf(key)
		if now.exists != was.exists || (now.exists && now.value != was.value) {
			events = append(events, key)
		}
	}
	sort.Strings(events)
	r.mu.Unlock()

	if changed {
		r.log().Debug("merge", "entries", len(d.Entries), "changed", true)
	}
	r.notify(events)
	return changed
}

// Digest returns the canonical digest of the visible state: keys sorted in
// byte order, one line per live key of the form
// "key|value|physical|logical|replica\n", hashed with SHA-256 and
// truncated to the first 8 hexadecimal characters.
func (r *Replica) Digest() string {
	sum := sha256.Sum256([]byte(r.Canonical()))
	return hex.EncodeToString(sum[:])[:8]
}

// Canonical renders the visible state in canonical form: one line per live
// key, keys in byte order, fields separated by '|', each line terminated
// by a newline.
func (r *Replica) Canonical() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, 0, len(r.entries))
	for key, dots := range r.entries {
		if len(dots) > 0 {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var b []byte
	for _, key := range keys {
		v := r.visibleOf(key)
		b = append(b, fmt.Sprintf("%s|%s|%d|%d|%s\n", key, v.value, v.clock.Physical, v.clock.Logical, v.clock.Replica)...)
	}
	return string(b)
}

// Keys returns the sorted list of live keys.
func (r *Replica) Keys() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	keys := make([]string, 0, len(r.entries))
	for key, dots := range r.entries {
		if len(dots) > 0 {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	return keys
}
