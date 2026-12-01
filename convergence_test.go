package replica

import (
	"bytes"
	"errors"
	"fmt"
	"log/slog"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSubscribeFiresOnlyOnVisibleChange(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)

	var events []string
	r2.Subscribe(func(key string) { events = append(events, key) })

	// New key appears via sync: fires.
	r1.Put("k", "v1")
	d := r1.DeltaFor(r2.Vector())
	r2.Merge(d)
	if len(events) != 1 || events[0] != "k" {
		t.Fatalf("after add: events %v", events)
	}

	// Duplicate delta: no visible change, no callback.
	r2.Merge(d)
	r2.Merge(d)
	if len(events) != 1 {
		t.Fatalf("duplicate delta fired callbacks: %v", events)
	}

	// Value change: fires.
	r1.Put("k", "v2")
	r2.Merge(r1.DeltaFor(r2.Vector()))
	if len(events) != 2 {
		t.Fatalf("after value change: events %v", events)
	}

	// A delta that only adds a tag which loses the LWW comparison: state
	// changes, visible result does not, no callback.
	c3 := &manualClock{t: 500} // behind: its write loses
	r3 := newTestReplica("r3", c3)
	r3.Put("k", "loser")
	before := len(events)
	if !r2.Merge(r3.Snapshot()) {
		t.Fatal("merge should report a state change (new losing tag)")
	}
	if len(events) != before {
		t.Fatalf("losing-tag delta fired a callback: %v", events)
	}
	if v, _, _ := r2.Get("k"); v != "v2" {
		t.Fatalf("visible value changed to %q", v)
	}

	// Key disappears: fires.
	r1.Delete("k")
	r2.Merge(r1.DeltaFor(r2.Vector()))
	if len(events) != 3 {
		t.Fatalf("after delete: events %v", events)
	}
}

func TestCallbackRunsWithoutLock(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)

	done := make(chan struct{})
	r2.Subscribe(func(key string) {
		// Re-entrant calls into the replica must not deadlock.
		_, _, _ = r2.Get(key)
		_ = r2.Keys()
		_ = r2.Digest()
		close(done)
	})

	r1.Put("k", "v")
	r2.Merge(r1.Snapshot())

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("callback deadlocked calling back into the replica")
	}
}

func TestLocalOpsNotify(t *testing.T) {
	clock := &manualClock{t: 1000}
	r := newTestReplica("r1", clock)
	var events []string
	unsub := r.Subscribe(func(key string) { events = append(events, key) })
	r.Put("a", "1")
	r.Put("a", "1") // same value: no visible change
	r.Put("a", "2")
	r.Delete("a")
	r.Delete("a") // absent: no event
	unsub()
	r.Put("a", "3")
	if len(events) != 3 {
		t.Fatalf("events %v, want 3 (add, change, remove)", events)
	}
}

func TestPersistenceRoundTrip(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r1.Put("app.mode", "b")
	r1.Put("log.level", "warn")
	r1.Delete("log.level")
	r1.Put("app.mode", "c")

	path := filepath.Join(t.TempDir(), "snapshot.json")
	if err := r1.SaveTo(path); err != nil {
		t.Fatal(err)
	}

	loaded, err := LoadFrom(path, clock.now)
	if err != nil {
		t.Fatal(err)
	}
	if loaded.ID() != "r1" {
		t.Fatalf("replica id: got %s", loaded.ID())
	}
	if loaded.Digest() != r1.Digest() {
		t.Fatalf("digest mismatch after load: %s vs %s", loaded.Digest(), r1.Digest())
	}
	if loaded.Canonical() != r1.Canonical() {
		t.Fatal("canonical form mismatch after load")
	}

	// The tag counter must not rewind: the next write gets r1:4, not a
	// reused counter.
	clock.set(2000)
	loaded.Put("after.load", "x")
	for _, dot := range dotsOf(loaded, "after.load") {
		if dot.Tag.Counter != 4 {
			t.Fatalf("tag after load: got %s, want r1:4", dot.Tag)
		}
	}
	// And the loaded replica converges with a peer synced from the original.
	r2 := newTestReplica("r2", clock)
	r2.Merge(loaded.Snapshot())
	r2.Merge(r1.DeltaFor(r2.Vector()))
	if loaded.Digest() != r2.Digest() {
		t.Fatal("loaded replica does not converge with peers")
	}
}

func TestPersistenceRejectsNewerVersion(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.json")
	if err := os.WriteFile(path, []byte(`{"version":999,"replica":"r1","entries":{}}`), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err := LoadFrom(path, (&manualClock{}).now)
	if !errors.Is(err, ErrVersionTooNew) {
		t.Fatalf("got %v, want ErrVersionTooNew", err)
	}
}

func TestPersistenceIgnoresTempFiles(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r1.Put("k", "v")
	dir := t.TempDir()
	path := filepath.Join(dir, "snapshot.json")
	if err := r1.SaveTo(path); err != nil {
		t.Fatal(err)
	}
	// A half-written temp file next to a good snapshot is ignored.
	if err := os.WriteFile(path+".tmp", []byte(`{"version":1,"repl`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadFrom(path, clock.now); err != nil {
		t.Fatalf("load with stray temp file: %v", err)
	}
	// A directory containing only a half-written temp file yields nothing.
	os.Remove(path)
	if _, err := LoadFrom(path, clock.now); err == nil {
		t.Fatal("load must fail when only a temp file exists")
	}
}

func TestLoggingNeverPrintsValues(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)
	var buf bytes.Buffer
	l := slog.New(slog.NewTextHandler(&buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	r1.SetLogger(l)
	r2.SetLogger(l)

	r1.Put("db.password", "s3cr3t-value")
	r2.Merge(r1.Snapshot())
	r1.Delete("db.password")

	out := buf.String()
	if strings.Contains(out, "s3cr3t-value") {
		t.Fatalf("log leaked a config value:\n%s", out)
	}
	if !strings.Contains(out, "db.password") {
		t.Fatalf("log should mention keys and clocks, got:\n%s", out)
	}
}

// TestRandomConvergence hammers a cluster with random operations and random
// synchronization schedules — full and delta syncs, duplicated and
// reordered deliveries — and checks that every replica converges to the
// same canonical digest.
func TestRandomConvergence(t *testing.T) {
	for _, seed := range []int64{20261202, 1, 7, 42, 999983} {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			runConvergence(t, seed)
		})
	}
}

func runConvergence(t *testing.T, seed int64) {
	const (
		replicas = 4
		rounds   = 300
		keys     = 8
	)
	rng := rand.New(rand.NewSource(seed))
	clock := &manualClock{t: 1000}

	rs := make([]*Replica, replicas)
	for i := range rs {
		rs[i] = newTestReplica("r"+string(rune('1'+i)), clock)
	}

	// pending holds deltas in flight so deliveries can be delayed,
	// reordered and duplicated.
	type inFlight struct {
		dst int
		d   Delta
	}
	var pending []inFlight

	syncPair := func(src, dst int) {
		var d Delta
		if rng.Intn(2) == 0 {
			d = rs[src].Snapshot()
		} else {
			d = rs[src].DeltaFor(rs[dst].Vector())
		}
		pending = append(pending, inFlight{dst, d})
		if rng.Intn(4) == 0 {
			pending = append(pending, inFlight{dst, d}) // duplicate delivery
		}
	}
	deliverSome := func() {
		for len(pending) > 0 && rng.Intn(2) == 0 {
			i := rng.Intn(len(pending))
			p := pending[i]
			pending = append(pending[:i], pending[i+1:]...)
			rs[p.dst].Merge(p.d)
		}
	}

	for round := 0; round < rounds; round++ {
		clock.set(clock.t + int64(rng.Intn(5)))
		i := rng.Intn(replicas)
		key := "cfg.key." + string(rune('a'+rng.Intn(keys)))
		switch rng.Intn(10) {
		case 0, 1, 2:
			rs[i].Delete(key)
		default:
			rs[i].Put(key, string(rune('A'+rng.Intn(26))))
		}
		if rng.Intn(2) == 0 {
			syncPair(rng.Intn(replicas), rng.Intn(replicas))
		}
		deliverSome()
	}

	// Flush everything still in flight, in random order.
	for len(pending) > 0 {
		i := rng.Intn(len(pending))
		p := pending[i]
		pending = append(pending[:i], pending[i+1:]...)
		rs[p.dst].Merge(p.d)
	}

	// Drive to a fixpoint with delta syncs against current vectors.
	for i := 0; i < replicas*replicas*2; i++ {
		changed := false
		for src := 0; src < replicas; src++ {
			for dst := 0; dst < replicas; dst++ {
				if src != dst && rs[dst].Merge(rs[src].DeltaFor(rs[dst].Vector())) {
					changed = true
				}
			}
		}
		if !changed {
			break
		}
	}

	want := rs[0].Digest()
	for i, r := range rs {
		if r.Digest() != want {
			t.Fatalf("replica %d diverged:\n%s\nwant canonical of replica 0:\n%s",
				i, r.Canonical(), rs[0].Canonical())
		}
	}

	// A final full-state exchange must not change anything.
	for src := 0; src < replicas; src++ {
		for dst := 0; dst < replicas; dst++ {
			if src != dst && rs[dst].Merge(rs[src].Snapshot()) {
				t.Fatalf("full sync after fixpoint changed replica %d", dst)
			}
		}
	}
}
