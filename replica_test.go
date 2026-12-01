package replica

import (
	"testing"
)

// manualClock is a test clock the test drives by hand.
type manualClock struct{ t int64 }

func (c *manualClock) now() int64  { return c.t }
func (c *manualClock) set(t int64) { c.t = t }

func newTestReplica(id string, clock *manualClock) *Replica {
	return New(id, clock.now)
}

// dotsOf returns the live dots of key in the replica's full export.
func dotsOf(r *Replica, key string) []Dot {
	return r.Snapshot().Entries[key]
}

func TestHLCSpecExample(t *testing.T) {
	// Replica 3: wall clock stuck behind, remote clock in the future.
	clock := &manualClock{t: 490}
	var h hlc // local (0,0)

	p, l := h.receive(500, 2, clock.now())
	if p != 500 || l != 3 {
		t.Fatalf("after receive(500,2): got (%d,%d), want (500,3)", p, l)
	}

	clock.set(491)
	p, l = h.local(clock.now())
	if p != 500 || l != 4 {
		t.Fatalf("local write at wall 491: got (%d,%d), want (500,4)", p, l)
	}

	clock.set(520)
	p, l = h.local(clock.now())
	if p != 520 || l != 0 {
		t.Fatalf("local write at wall 520: got (%d,%d), want (520,0)", p, l)
	}
}

func TestHLCReceiveRules(t *testing.T) {
	// New physical part equals both local and remote: max logical + 1.
	h := hlc{physical: 100, logical: 5}
	p, l := h.receive(100, 2, 90)
	if p != 100 || l != 6 {
		t.Fatalf("equal local+remote: got (%d,%d), want (100,6)", p, l)
	}
	// Equals only local: local logical + 1.
	h = hlc{physical: 100, logical: 5}
	p, l = h.receive(80, 9, 90)
	if p != 100 || l != 6 {
		t.Fatalf("equal local only: got (%d,%d), want (100,6)", p, l)
	}
	// Equals only remote: remote logical + 1.
	h = hlc{physical: 100, logical: 5}
	p, l = h.receive(200, 9, 90)
	if p != 200 || l != 10 {
		t.Fatalf("equal remote only: got (%d,%d), want (200,10)", p, l)
	}
	// Wall clock ahead of both: logical resets to 0.
	h = hlc{physical: 100, logical: 5}
	p, l = h.receive(200, 9, 300)
	if p != 300 || l != 0 {
		t.Fatalf("wall ahead: got (%d,%d), want (300,0)", p, l)
	}
}

func TestDeleteDoesNotTakeUnseenConcurrentWrite(t *testing.T) {
	// The acceptance scenario: r1 writes app.mode=a (r1:1, clock
	// (100,0,r1)) and syncs to r2; r2 deletes the key while r1
	// concurrently writes b (r1:2, clock (105,0,r1)). After merging, the
	// key exists with value b and only tag r1:1's removal is honored —
	// the tag set is exactly {r1:2}.
	c1, c2 := &manualClock{t: 100}, &manualClock{t: 100}
	r1 := newTestReplica("r1", c1)
	r2 := newTestReplica("r2", c2)

	ts := r1.Put("app.mode", "a")
	if ts != (Timestamp{Physical: 100, Logical: 0, Replica: "r1"}) {
		t.Fatalf("first put clock: got %+v", ts)
	}
	r2.Merge(r1.Snapshot())

	if !r2.Delete("app.mode") {
		t.Fatal("r2 should have app.mode to delete")
	}

	c1.set(105)
	ts = r1.Put("app.mode", "b")
	if ts != (Timestamp{Physical: 105, Logical: 0, Replica: "r1"}) {
		t.Fatalf("second put clock: got %+v", ts)
	}

	// r2 learns of the concurrent write; r1 learns of the delete.
	r2.Merge(r1.DeltaFor(r2.Vector()))
	r1.Merge(r2.DeltaFor(r1.Vector()))

	for _, r := range []*Replica{r1, r2} {
		v, ts, ok := r.Get("app.mode")
		if !ok || v != "b" {
			t.Fatalf("%s: got (%q,%v), want (b,true)", r.ID(), v, ok)
		}
		if ts != (Timestamp{Physical: 105, Logical: 0, Replica: "r1"}) {
			t.Fatalf("%s: winning clock %+v, want (105,0,r1)", r.ID(), ts)
		}
		dots := dotsOf(r, "app.mode")
		if len(dots) != 1 || dots[0].Tag != (Tag{Replica: "r1", Counter: 2}) {
			t.Fatalf("%s: live tags %+v, want exactly {r1:2}", r.ID(), dots)
		}
	}
	if d := r1.Digest(); d != "7e18c7cd" {
		t.Fatalf("canonical digest: got %s, want 7e18c7cd", d)
	}
	if r1.Digest() != r2.Digest() {
		t.Fatalf("replicas diverged: %s vs %s", r1.Digest(), r2.Digest())
	}
}

func TestSameMillisecondTieBreakByReplicaID(t *testing.T) {
	// Two replicas write the same key in the same millisecond; both
	// clocks are (200,0) and r2 > r1, so r2's value wins. Both tags stay
	// in the set.
	c1, c2 := &manualClock{t: 200}, &manualClock{t: 200}
	r1 := newTestReplica("r1", c1)
	r2 := newTestReplica("r2", c2)

	r1.Put("log.level", "info")
	r2.Put("log.level", "warn")

	r1.Merge(r2.Snapshot())
	r2.Merge(r1.Snapshot())

	for _, r := range []*Replica{r1, r2} {
		v, ts, ok := r.Get("log.level")
		if !ok || v != "warn" {
			t.Fatalf("%s: got (%q,%v), want (warn,true)", r.ID(), v, ok)
		}
		if ts != (Timestamp{Physical: 200, Logical: 0, Replica: "r2"}) {
			t.Fatalf("%s: winning clock %+v, want (200,0,r2)", r.ID(), ts)
		}
		if n := len(dotsOf(r, "log.level")); n != 2 {
			t.Fatalf("%s: %d live tags, want 2 (both writes retained)", r.ID(), n)
		}
	}
}

func TestDigestGoldenVectors(t *testing.T) {
	c1, c2 := &manualClock{t: 105}, &manualClock{t: 200}
	r1 := newTestReplica("r1", c1)
	r2 := newTestReplica("r2", c2)

	r1.Put("app.mode", "b")
	if d := r1.Digest(); d != "7e18c7cd" {
		t.Fatalf("single-key digest: got %s, want 7e18c7cd", d)
	}

	r2.Put("log.level", "warn")
	r1.Merge(r2.Snapshot())
	if d := r1.Digest(); d != "5f79ac84" {
		t.Fatalf("two-key digest: got %s, want 5f79ac84", d)
	}
	want := "app.mode|b|105|0|r1\nlog.level|warn|200|0|r2\n"
	if c := r1.Canonical(); c != want {
		t.Fatalf("canonical form:\n got %q\nwant %q", c, want)
	}
}

func TestDeltaContainsOnlyMissingEntries(t *testing.T) {
	// r1 writes k1 (r1:1), k2 (r1:2), deletes k1, writes k3 (r1:3).
	// r2's vector is r1:1. The delta for r2 must contain exactly the live
	// entries k2 and k3 plus context r1:3 — nothing about k1, and no
	// tombstones anywhere.
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)

	r1.Put("k1", "v1")
	r2.Merge(r1.Snapshot()) // r2 now at vector r1:1

	r1.Put("k2", "v2")
	r1.Delete("k1")
	r1.Put("k3", "v3")

	d := r1.DeltaFor(r2.Vector())
	if len(d.Entries) != 2 {
		t.Fatalf("delta entries: got %v, want exactly {k2,k3}", keysOfDelta(d))
	}
	if _, ok := d.Entries["k1"]; ok {
		t.Fatal("delta must not mention deleted key k1")
	}
	if _, ok := d.Entries["k2"]; !ok {
		t.Fatal("delta missing k2")
	}
	if _, ok := d.Entries["k3"]; !ok {
		t.Fatal("delta missing k3")
	}
	if d.Context.Contiguous["r1"] != 3 {
		t.Fatalf("delta context: got r1:%d, want r1:3", d.Context.Contiguous["r1"])
	}

	if !r2.Merge(d) {
		t.Fatal("merge should report a change")
	}
	if _, _, ok := r2.Get("k1"); ok {
		t.Fatal("k1 must be deleted on r2: its tag r1:1 is covered by the context and absent from the live set")
	}
	if v, _, ok := r2.Get("k2"); !ok || v != "v2" {
		t.Fatalf("k2: got (%q,%v)", v, ok)
	}
	if v, _, ok := r2.Get("k3"); !ok || v != "v3" {
		t.Fatalf("k3: got (%q,%v)", v, ok)
	}
	// No tombstones: k1 is absent from r2's state entirely.
	if _, ok := r2.Snapshot().Entries["k1"]; ok {
		t.Fatal("tombstone for k1 leaked into r2's state")
	}

	// Reapplying the same delta is a no-op.
	if r2.Merge(d) {
		t.Fatal("reapplying the same delta must not change state")
	}
	if r1.Digest() != r2.Digest() {
		t.Fatalf("replicas diverged: %s vs %s", r1.Digest(), r2.Digest())
	}
}

func keysOfDelta(d Delta) []string {
	var keys []string
	for k := range d.Entries {
		keys = append(keys, k)
	}
	return keys
}

func TestVectorClockToleratesGaps(t *testing.T) {
	// r2 receives the delta carrying r1:3 before the one carrying r1:2.
	// While r1:2 is missing, r2's vector must stay at r1:1 with r1:3
	// parked in the discrete set; once r1:2 arrives the vector advances
	// to r1:3 and the discrete set drains.
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)

	r1.Put("k1", "v1")
	r2.Merge(r1.Snapshot()) // r2 vector: r1:1

	r1.Put("k2", "v2")
	dK2 := r1.DeltaFor(r2.Vector()) // carries r1:2, context r1:2

	r1.Put("k3", "v3")
	// Delta computed as if r2 already had r1:2 (e.g. an in-flight delta
	// computed against a newer advertisement).
	dK3 := r1.DeltaFor(VectorClock{Contiguous: map[string]uint64{"r1": 2}})

	// Deliver out of order: r1:3 first.
	r2.Merge(dK3)
	if _, _, ok := r2.Get("k3"); !ok {
		t.Fatal("k3 should be live after its delta arrives")
	}
	if _, _, ok := r2.Get("k2"); ok {
		t.Fatal("k2 has not arrived yet")
	}
	v := r2.Vector()
	if v.Contiguous["r1"] != 1 {
		t.Fatalf("contiguous frontier: got r1:%d, want r1:1", v.Contiguous["r1"])
	}
	if len(v.Discrete["r1"]) != 1 || v.Discrete["r1"][0] != 3 {
		t.Fatalf("discrete set: got %v, want [3]", v.Discrete["r1"])
	}

	// Now r1:2 arrives: the frontier closes over the gap.
	r2.Merge(dK2)
	v = r2.Vector()
	if v.Contiguous["r1"] != 3 {
		t.Fatalf("contiguous frontier: got r1:%d, want r1:3", v.Contiguous["r1"])
	}
	if len(v.Discrete["r1"]) != 0 {
		t.Fatalf("discrete set should be empty, got %v", v.Discrete["r1"])
	}
	if _, _, ok := r2.Get("k2"); !ok {
		t.Fatal("k2 must be accepted even though r1:3 arrived first")
	}

	// A max-only vector would already sit at r1:3 and would have dropped
	// dK2's dot as "already seen"; assert the tag really landed.
	found := false
	for _, d := range dotsOf(r2, "k2") {
		if d.Tag == (Tag{Replica: "r1", Counter: 2}) {
			found = true
		}
	}
	if !found {
		t.Fatal("tag r1:2 lost — vector must not collapse to max-only")
	}
	if r1.Digest() != r2.Digest() {
		t.Fatalf("replicas diverged: %s vs %s", r1.Digest(), r2.Digest())
	}
}

func TestDeletedKeyNotRevivedByLaggingReplica(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)
	r3 := newTestReplica("r3", clock)

	r1.Put("secret.rotation", "v1")
	r2.Merge(r1.Snapshot())
	r3.Merge(r1.Snapshot())

	// r2 deletes and the delete reaches r1; r3 never hears about it.
	r2.Delete("secret.rotation")
	r1.Merge(r2.DeltaFor(r1.Vector()))
	r2.Merge(r1.DeltaFor(r2.Vector()))

	// Lagging r3 re-sends its stale state, repeatedly and to both.
	for i := 0; i < 3; i++ {
		stale := r3.Snapshot()
		if r1.Merge(stale) {
			t.Fatal("r1 must ignore the resurrecting dot")
		}
		if r2.Merge(stale) {
			t.Fatal("r2 must ignore the resurrecting dot")
		}
	}
	for _, r := range []*Replica{r1, r2} {
		if _, _, ok := r.Get("secret.rotation"); ok {
			t.Fatalf("%s: deleted key revived by lagging replica", r.ID())
		}
	}
}

func TestAddWinsWithSmallerClockWrite(t *testing.T) {
	// After a delete, a replica that never saw the delete writes the same
	// key with a *smaller* clock. Add-wins: the key exists, and the value
	// is that of this write (the only live dot). An implementation that
	// decided existence with an LWW tombstone would report the key
	// absent — the exact inversion this test pins down.
	c1, c2, c3 := &manualClock{t: 200}, &manualClock{t: 200}, &manualClock{t: 100}
	r1 := newTestReplica("r1", c1)
	r2 := newTestReplica("r2", c2)
	r3 := newTestReplica("r3", c3)

	r1.Put("feature.flag", "on") // clock (200,0,r1)
	r2.Merge(r1.Snapshot())
	r2.Delete("feature.flag")

	r3.Put("feature.flag", "off") // clock (100,0,r3), unaware of everything

	r2.Merge(r3.Snapshot())
	v, ts, ok := r2.Get("feature.flag")
	if !ok || v != "off" {
		t.Fatalf("add-wins: got (%q,%v), want (off,true)", v, ok)
	}
	if ts != (Timestamp{Physical: 100, Logical: 0, Replica: "r3"}) {
		t.Fatalf("winning clock %+v, want (100,0,r3)", ts)
	}
}

func TestClockRollbackKeepsMonotonic(t *testing.T) {
	clock := &manualClock{t: 500}
	r := newTestReplica("r1", clock)

	ts1 := r.Put("a", "1")
	if ts1.Physical != 500 {
		t.Fatalf("got physical %d, want 500", ts1.Physical)
	}
	clock.set(100) // wall clock jumps backwards
	ts2 := r.Put("b", "2")
	if ts2.Compare(ts1) <= 0 {
		t.Fatalf("clock not monotonic across rollback: %+v then %+v", ts1, ts2)
	}
	if ts2.Physical != 500 || ts2.Logical != 1 {
		t.Fatalf("got (%d,%d), want (500,1)", ts2.Physical, ts2.Logical)
	}
	// And never below any clock already in the store, including remote ones.
	remote := newTestReplica("r2", &manualClock{t: 900})
	remote.Put("c", "3")
	r.Merge(remote.Snapshot())
	clock.set(50)
	ts3 := r.Put("d", "4")
	if ts3.Physical < 900 {
		t.Fatalf("local write clock %+v fell below a stored clock (900,...)", ts3)
	}
}

func TestFullAndDeltaSyncCommute(t *testing.T) {
	clock := &manualClock{t: 1000}
	r1 := newTestReplica("r1", clock)
	r2 := newTestReplica("r2", clock)

	r1.Put("a", "1")
	r1.Put("b", "2")
	r1.Delete("a")
	r1.Put("c", "3")

	// Path 1: full state then the same delta again then the full state again.
	full := r1.Snapshot()
	delta := r1.DeltaFor(r2.Vector())
	r2.Merge(full)
	d1 := r2.Digest()
	if r2.Merge(delta) {
		// delta against the pre-sync vector is a subset of what the full
		// sync already delivered: no visible change allowed.
		t.Fatal("delta after full sync must be a no-op")
	}
	r2.Merge(full)
	if r2.Digest() != d1 {
		t.Fatal("repeated full sync changed the state")
	}

	// Path 2: a fresh replica applying delta-then-full reaches the same state.
	r3 := newTestReplica("r3", clock)
	r3.Merge(delta)
	r3.Merge(full)
	if r3.Digest() != d1 {
		t.Fatalf("delta-then-full diverged: %s vs %s", r3.Digest(), d1)
	}
	if r1.Digest() != d1 {
		t.Fatalf("source diverged: %s vs %s", r1.Digest(), d1)
	}
}
