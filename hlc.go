package replica

import "encoding/json"

// ClockFunc supplies physical time in milliseconds since an arbitrary
// epoch. It is injected so tests can control the wall clock, including
// moving it backwards to simulate clock rollback.
type ClockFunc func() int64

// hlc is the local hybrid logical clock state: the physical and logical
// parts of the last timestamp this replica produced or observed. The
// replica ID is not stored here; it is attached when a full Timestamp is
// minted.
type hlc struct {
	physical int64
	logical  uint64
}

// MarshalJSON encodes the clock for snapshots.
func (h hlc) MarshalJSON() ([]byte, error) {
	return json.Marshal([2]int64{h.physical, int64(h.logical)})
}

// UnmarshalJSON decodes the clock from a snapshot.
func (h *hlc) UnmarshalJSON(data []byte) error {
	var pair [2]int64
	if err := json.Unmarshal(data, &pair); err != nil {
		return err
	}
	h.physical = pair[0]
	h.logical = uint64(pair[1])
	return nil
}

// local advances the clock for a local event and returns the new physical
// and logical parts.
//
// The physical part is the maximum of the wall clock and the previous
// physical part, so a rolled-back wall clock never moves the HLC
// backwards. If the physical part did not advance, the logical counter
// increments; otherwise it resets to zero.
func (h *hlc) local(now int64) (int64, uint64) {
	switch {
	case now > h.physical:
		h.physical = now
		h.logical = 0
	default:
		h.logical++
	}
	return h.physical, h.logical
}

// receive merges merges a remote timestamp (lm, cm) into the local clock and
// returns the updated physical and logical parts.
//
// The new physical part is the maximum of the local part, the remote part
// and the wall clock. The logical part follows the classic HLC rules: if
// the new physical part equals both the local and the remote parts, the
// logical part is the larger of the two plus one; if it equals only the
// local part, the local counter plus one; only the remote part, the remote
// counter plus one; otherwise zero.
func (h *hlc) receive(lm int64, cm uint64, now int64) (int64, uint64) {
	p := h.physical
	if lm > p {
		p = lm
	}
	if now > p {
		p = now
	}
	switch {
	case p == h.physical && p == lm:
		if h.logical > cm {
			h.logical++
		} else {
			h.logical = cm + 1
		}
	case p == h.physical:
		h.logical++
	case p == lm:
		h.logical = cm + 1
	default:
		h.logical = 0
	}
	h.physical = p
	return h.physical, h.logical
}
