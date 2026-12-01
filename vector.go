package replica

// VectorClock records, per replica, which tags this replica has observed.
//
// For each origin replica it keeps the maximum contiguous counter seen so
// far plus a discrete set of counters that arrived out of order (gaps).
// Keeping the discrete set — instead of only a maximum — is essential: if
// r1:3 arrives before r1:2, the contiguous counter must stay at 1 so that
// r1:2 is still requested, sent, and honored when it finally shows up. An
// implementation that collapsed this to "max seen" would mistake r1:2 for
// already-observed and could silently drop a delete targeting it.
type VectorClock struct {
	// Contiguous maps a replica ID to the largest counter N such that
	// every counter 1..N from that replica has been observed.
	Contiguous map[string]uint64 `json:"contiguous"`
	// Discrete maps a replica ID to observed counters beyond the
	// contiguous frontier (the gap set). Counters are kept sorted.
	Discrete map[string][]uint64 `json:"discrete,omitempty"`
}

func newVectorClock() VectorClock {
	return VectorClock{
		Contiguous: make(map[string]uint64),
		Discrete:   make(map[string][]uint64),
	}
}

// Covers reports whether the given tag has been observed: either its
// counter falls within the contiguous prefix or it sits in the discrete
// gap set.
func (v VectorClock) Covers(t Tag) bool {
	if t.Counter <= v.Contiguous[t.Replica] {
		return true
	}
	for _, n := range v.Discrete[t.Replica] {
		if n == t.Counter {
			return true
		}
	}
	return false
}

// observe records a tag, advancing the contiguous frontier and draining
// the discrete set when gaps close. It reports whether the vector changed.
func (v *VectorClock) observe(t Tag) bool {
	c := v.Contiguous[t.Replica]
	if t.Counter <= c {
		return false
	}
	if t.Counter > c+1 {
		set := v.Discrete[t.Replica]
		for _, n := range set {
			if n == t.Counter {
				return false
			}
		}
		// Insert keeping the slice sorted.
		i := len(set)
		for i > 0 && set[i-1] > t.Counter {
			i--
		}
		set = append(set, 0)
		copy(set[i+1:], set[i:])
		set[i] = t.Counter
		if v.Discrete == nil {
			v.Discrete = make(map[string][]uint64)
		}
		v.Discrete[t.Replica] = set
		return true
	}
	// t.Counter == c+1: advance the frontier, then drain the gap set.
	if v.Contiguous == nil {
		v.Contiguous = make(map[string]uint64)
	}
	v.Contiguous[t.Replica] = t.Counter
	set := v.Discrete[t.Replica]
	for len(set) > 0 && set[0] == v.Contiguous[t.Replica]+1 {
		v.Contiguous[t.Replica] = set[0]
		set = set[1:]
	}
	if len(set) == 0 {
		delete(v.Discrete, t.Replica)
	} else {
		v.Discrete[t.Replica] = set
	}
	return true
}

// clone returns a deep copy.
func (v VectorClock) clone() VectorClock {
	out := VectorClock{
		Contiguous: make(map[string]uint64, len(v.Contiguous)),
		Discrete:   make(map[string][]uint64, len(v.Discrete)),
	}
	for r, n := range v.Contiguous {
		out.Contiguous[r] = n
	}
	for r, set := range v.Discrete {
		cp := make([]uint64, len(set))
		copy(cp, set)
		out.Discrete[r] = cp
	}
	return out
}
