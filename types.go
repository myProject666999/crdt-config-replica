// Package replica implements an in-process replicated configuration store.
//
// Key existence is governed by an add-wins observed-remove set (OR-Set):
// every Put attaches a fresh unique tag to the key, and Delete removes only
// the tags the deleting replica has already observed. Values are chosen by a
// last-writer-wins register whose timestamps are hybrid logical clocks
// (physical milliseconds, logical counter, replica ID), compared
// lexicographically with the replica ID as the final tie-breaker.
//
// Replicas synchronize by exchanging opaque Delta values. A full state
// export is simply a delta computed against the empty vector clock, so a
// single Merge operation handles both full and incremental
// synchronization. Merges are idempotent, order independent, and commute
// with one another: replicas converge to the same state no matter in which
// order or how many times deltas are exchanged. Deleted keys never carry
// tombstones and cannot be revived by lagging replicas.
package replica

import "fmt"

// Tag uniquely identifies a single Put. It consists of the originating
// replica's ID and a per-replica monotonically increasing counter.
type Tag struct {
	Replica string `json:"replica"`
	Counter uint64 `json:"counter"`
}

// String renders the tag as "replica:counter", e.g. "r1:1".
func (t Tag) String() string { return fmt.Sprintf("%s:%d", t.Replica, t.Counter) }

// Timestamp is a hybrid logical clock value: physical milliseconds, a
// logical counter, and the ID of the replica that produced it. Timestamps
// are totally ordered lexicographically; when physical and logical parts
// are equal, the larger replica ID wins.
type Timestamp struct {
	Physical int64  `json:"physical"`
	Logical  uint64 `json:"logical"`
	Replica  string `json:"replica"`
}

// Compare returns -1, 0 or +1 depending on whether t orders before, equal
// to, or after o.
func (t Timestamp) Compare(o Timestamp) int {
	if t.Physical != o.Physical {
		if t.Physical < o.Physical {
			return -1
		}
		return 1
	}
	if t.Logical != o.Logical {
		if t.Logical < o.Logical {
			return -1
		}
		return 1
	}
	switch {
	case t.Replica < o.Replica:
		return -1
	case t.Replica > o.Replica:
		return 1
	}
	return 0
}

// Dot is a single observed write: the tag that identifies it plus the value
// and the hybrid logical clock stamped at write time. The clock's replica
// always equals the tag's replica.
//
// A dot with TagOnly set is a bare tag used inside deltas: it asserts that
// the sender still holds this tag live, without re-sending the value (the
// receiver's vector already covers it, so the receiver has the value).
// TagOnly dots are never stored.
type Dot struct {
	Tag     Tag       `json:"tag"`
	Value   string    `json:"value,omitempty"`
	Clock   Timestamp `json:"clock,omitempty"`
	TagOnly bool      `json:"tagOnly,omitempty"`
}

// Delta is the unit of synchronization. A full state export and an
// incremental update share this single representation.
//
// Entries contains every key live at the sender. For each key, dots the
// peer's vector does not cover are sent in full (value and clock); dots
// the peer already covers are sent as bare tags. A key absent from Entries
// therefore unambiguously means the sender holds nothing live for it —
// which is what allows deletes to propagate without tombstones: a receiver
// removes any local dot that is covered by Context but absent from the
// sender's live set for that key.
//
// Context is the sender's version vector at the time the delta was
// computed.
type Delta struct {
	Entries map[string][]Dot `json:"entries"`
	Context VectorClock      `json:"context"`
}

// has reports whether the delta's live set for key contains tag.
func (d Delta) has(key string, tag Tag) bool {
	for _, dot := range d.Entries[key] {
		if dot.Tag == tag {
			return true
		}
	}
	return false
}
