package reconcile

import (
	"log/slog"
	"testing"

	"github.com/openweft/weft-ha-postgresql/internal/dcs"
)

func quiet() *Reconciler { return &Reconciler{log: slog.New(slog.DiscardHandler)} }

func mem(name string, lsn uint64, tl uint32) dcs.Member {
	return dcs.Member{Name: name, DC: name, LSN: lsn, Timeline: tl}
}

// snapFor builds the view member self has of a cluster made of ms.
func snapFor(self string, ms ...dcs.Member) Snapshot {
	s := Snapshot{Members: ms}
	for _, m := range ms {
		if m.Name == self {
			s.Self = m
		}
	}
	return s
}

// A member that is not fresh announces timeline 0. That BLOCKS every other
// member (it may be the most advanced one), whatever its own position says.
func TestIsMostAdvanced_PeerWithoutTimelineBlocks(t *testing.T) {
	r := quiet()
	if r.isMostAdvanced(snapFor("b", mem("a", 900, 0), mem("b", 100, 3))) {
		t.Error("b promoted while a announced no timeline (not fresh)")
	}
	if r.isMostAdvanced(snapFor("b", mem("a", 900, 2), mem("b", 100, 3))) {
		t.Error("b ranked a peer on another timeline: LSNs are not comparable")
	}
	if !r.isMostAdvanced(snapFor("b", mem("a", 90, 3), mem("b", 100, 3))) {
		t.Error("b, ahead on the same timeline, must win")
	}
}

// The key's timeline of 0 (a key written before the field existed) names no
// timeline: the member's own exact timeline stands for it, so a peer on another
// timeline refuses instead of switching the guard off.
func TestKeyedGate_KeyTimelineZeroUsesOwnTimelineAsGuard(t *testing.T) {
	r := quiet()
	st := dcs.SyncState{Leader: "a", Members: []string{"b", "c"}}
	if r.keyedGate(snapFor("b", mem("b", 100, 3), mem("c", 50, 2)), st) {
		t.Error("legacy key (timeline 0) let b promote with a peer on another timeline")
	}
	if r.keyedGate(snapFor("b", mem("b", 100, 3), mem("c", 50, 0)), st) {
		t.Error("a peer announcing timeline 0 (not fresh) did not block")
	}
	if !r.keyedGate(snapFor("b", mem("b", 100, 3), mem("c", 50, 3)), st) {
		t.Error("every member on the same timeline, b ahead: b must be allowed")
	}
}

// The A/B scenario the exact-or-not-fresh rule exists for. A really ran on
// timeline T and holds the most WAL; B is on T with less. If A announced a
// LOWER timeline than its own (the checkpoint timeline T-1), B would rank
// higher on (timeline, LSN) and promote over A's acknowledged commits.
func TestColdStart_AB_NotFreshBlocksAndUnderstatementWouldNotLose(t *testing.T) {
	const T = 3
	r := quiet()
	key := dcs.SyncState{Leader: "x", Timeline: T, Members: []string{"a", "b"}}
	view := func(self string, a, b dcs.Member) Snapshot { return snapFor(self, a, b) }

	// New rule: A is not fresh and announces 0. B must NOT promote.
	a0, b := mem("a", 900, 0), mem("b", 100, T)
	if r.keyedGate(view("b", a0, b), key) || r.isMostAdvanced(view("b", a0, b)) {
		t.Fatal("B promoted over a not-fresh A that holds more WAL")
	}
	// A itself does not promote either: it cannot vouch for its timeline.
	if r.keyedGate(view("a", a0, b), key) || r.isMostAdvanced(view("a", a0, b)) {
		t.Fatal("a member with no timeline promoted")
	}

	// Control, the hazard: A under-states (T-1). The key's timeline T is then
	// not A's, so the gate refuses B on "diverged" - and without a key, the
	// timeline guard of isMostAdvanced refuses too. Under-statement is only
	// safe because the guards refuse mixed timelines; it must never be announced.
	aLow := mem("a", 900, T-1)
	if r.keyedGate(view("b", aLow, b), key) {
		t.Error("B promoted next to a peer on another timeline")
	}
	if r.isMostAdvanced(view("b", aLow, b)) {
		t.Error("isMostAdvanced ranked a peer on another timeline")
	}

	// Positive case: both announce their exact, recorded timeline: exactly one
	// of them promotes, with no human.
	a1 := mem("a", 900, T)
	wa := r.keyedGate(view("a", a1, b), key)
	wb := r.keyedGate(view("b", a1, b), key)
	if !wa || wb {
		t.Errorf("exact timelines: a promotes=%v b promotes=%v; want only a", wa, wb)
	}
	if !r.isMostAdvanced(view("a", a1, b)) || r.isMostAdvanced(view("b", a1, b)) {
		t.Error("isMostAdvanced did not elect exactly A")
	}
}
