package replica

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
)

// snapshotVersion is the highest snapshot format version this build can
// read. Snapshots with a lower or equal version are accepted (older
// versions are parsed by their own decoder); a higher version is rejected
// so a newer build's file is never silently misread.
const snapshotVersion = 1

// ErrVersionTooNew is returned when a snapshot was written by a newer
// version of this library.
var ErrVersionTooNew = errors.New("replica: snapshot version too new")

// snapshot is the on-disk representation: the replica's state and causal
// context. In-flight deltas are never persisted.
type snapshot struct {
	Version    int                 `json:"version"`
	Replica    string              `json:"replica"`
	Counter    uint64              `json:"counter"`
	Clock      hlc                 `json:"clock"`
	Entries    map[string][]Dot    `json:"entries"`
	Contiguous map[string]uint64   `json:"contiguous"`
	Discrete   map[string][]uint64 `json:"discrete,omitempty"`
}

// SaveTo atomically persists the replica's state and causal context to
// path: the snapshot is written to a temporary file in the same directory,
// fsynced, and renamed over path. A crash mid-write therefore leaves at
// most a stray temporary file, which LoadFrom ignores.
func (r *Replica) SaveTo(path string) error {
	r.mu.Lock()
	snap := snapshot{
		Version:    snapshotVersion,
		Replica:    r.id,
		Counter:    r.counter,
		Clock:      r.clock,
		Entries:    make(map[string][]Dot, len(r.entries)),
		Contiguous: r.vector.Contiguous,
		Discrete:   r.vector.Discrete,
	}
	for key, dots := range r.entries {
		list := make([]Dot, 0, len(dots))
		for _, d := range dots {
			list = append(list, d)
		}
		snap.Entries[key] = list
	}
	r.mu.Unlock()

	data, err := json.Marshal(snap)
	if err != nil {
		return fmt.Errorf("replica: marshal snapshot: %w", err)
	}

	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("replica: create temp snapshot: %w", err)
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("replica: write temp snapshot: %w", err)
	}
	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("replica: sync temp snapshot: %w", err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("replica: close temp snapshot: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("replica: rename snapshot: %w", err)
	}
	return nil
}

// LoadFrom restores a replica previously saved with SaveTo. The physical
// clock source is injected again here; the replica ID, state, causal
// context, HLC and tag counter all come from the snapshot, so writes after
// a load never reuse a tag counter or move the clock backwards.
//
// A leftover temporary file (path + ".tmp") from an interrupted SaveTo is
// ignored. A snapshot whose version is newer than this build supports is
// rejected with ErrVersionTooNew.
func LoadFrom(path string, now ClockFunc) (*Replica, error) {
	data, err := os.ReadFile(filepath.Clean(path))
	if err != nil {
		return nil, fmt.Errorf("replica: read snapshot: %w", err)
	}
	var head struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(data, &head); err != nil {
		return nil, fmt.Errorf("replica: corrupt snapshot: %w", err)
	}
	if head.Version > snapshotVersion {
		return nil, fmt.Errorf("%w: got %d, support up to %d", ErrVersionTooNew, head.Version, snapshotVersion)
	}
	var snap snapshot
	if err := json.Unmarshal(data, &snap); err != nil {
		return nil, fmt.Errorf("replica: corrupt snapshot: %w", err)
	}

	r := New(snap.Replica, now)
	r.counter = snap.Counter
	r.clock = snap.Clock
	for key, dots := range snap.Entries {
		set := make(map[Tag]Dot, len(dots))
		for _, d := range dots {
			set[d.Tag] = d
		}
		if len(set) > 0 {
			r.entries[key] = set
		}
	}
	for replica, n := range snap.Contiguous {
		r.vector.Contiguous[replica] = n
	}
	for replica, set := range snap.Discrete {
		cp := make([]uint64, len(set))
		copy(cp, set)
		r.vector.Discrete[replica] = cp
	}
	// The tag counter must never fall below anything the restored vector
	// already attributes to this replica.
	if n := r.vector.Contiguous[r.id]; n > r.counter {
		r.counter = n
	}
	for _, n := range r.vector.Discrete[r.id] {
		if n > r.counter {
			r.counter = n
		}
	}
	return r, nil
}
