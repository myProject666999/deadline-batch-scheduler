package scheduler

import (
	"errors"
	"fmt"
	"strings"
	"testing"
)

// A task released in the future must not run before its release time.
func TestFutureReleaseNotRunnable(t *testing.T) {
	s, _ := New(1)
	if r, err := s.Admit(spec("early", 0, 2, 8)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	if r, err := s.Admit(spec("future", 3, 2, 8)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	if err := s.Advance(3); err != nil {
		t.Fatal(err)
	}
	// Slots 0,1,2 must only run "early"; future starts at slot 3.
	for _, d := range decisionRuns(s.Log()) {
		if d[0] != "early" {
			t.Fatalf("future task ran before release: %v", d)
		}
	}
	states := map[string]TaskState{}
	for _, st := range s.Tasks() {
		states[st.ID] = st
	}
	if states["early"].Work != 0 {
		t.Fatalf("early should be done, work=%d", states["early"].Work)
	}
	if states["future"].Work != 2 {
		t.Fatalf("future must be untouched, work=%d", states["future"].Work)
	}
}

// Analyze on an empty batch is trivially feasible.
func TestAnalyzeEmpty(t *testing.T) {
	s, _ := New(2)
	a, err := s.Analyze(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !a.Feasible || a.Violation != nil || len(a.Late) != 0 {
		t.Fatalf("empty batch: %+v", a)
	}
}

// The log, errors and snapshots must never contain command lines or
// environment variables; they only carry task ids and scheduler values.
func TestNoSecretsInOutputs(t *testing.T) {
	s, _ := New(1)
	t.Setenv("SCHEDULER_SECRET_TOKEN", "super-secret-value-123")
	if r, err := s.Admit(spec("J", 0, 2, 5)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	_, err := s.Admit(spec("J", 0, 1, 2)) // duplicate
	if err == nil {
		t.Fatal("expected duplicate error")
	}
	if err := s.Advance(2); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()
	combined := snap + "\n" + err.Error() + "\n" + fmt.Sprint(s.Log())
	if strings.Contains(combined, "super-secret-value-123") || strings.Contains(combined, "SCHEDULER_SECRET_TOKEN") {
		t.Fatalf("secret leaked into observable output: %s", combined)
	}
}

// Restore must reproduce per-slot choices and completion times exactly,
// including when restored mid-flight and advanced one unit at a time.
func TestSnapshotPerUnitEquivalence(t *testing.T) {
	mk := func() *Scheduler {
		s, _ := New(2)
		for _, j := range []TaskSpec{spec("A", 0, 2, 10), spec("B", 0, 2, 10), spec("C", 0, 10, 11)} {
			if r, err := s.Admit(j); err != nil || !r.Accepted {
				t.Fatal(err)
			}
		}
		return s
	}
	direct := mk()
	if err := direct.Advance(5); err != nil {
		t.Fatal(err)
	}
	directDecisionsAtSnapshot := len(decisionRuns(direct.Log()))
	snap := direct.Snapshot()
	restored, _ := New(2)
	if err := restored.Restore(snap); err != nil {
		t.Fatal(err)
	}
	for direct.Now() < 11 {
		if err := direct.Advance(direct.Now() + 1); err != nil {
			t.Fatal(err)
		}
		if err := restored.Advance(restored.Now() + 1); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(restored.Completed()) != fmt.Sprint(direct.Completed()) {
		t.Fatalf("restored=%v direct=%v", restored.Completed(), direct.Completed())
	}
	// The restored instance reproduces every decision made after the
	// snapshot point; its pre-restore history is intentionally absent.
	directTail := decisionRuns(direct.Log())[directDecisionsAtSnapshot:]
	restoredRuns := decisionRuns(restored.Log())
	if fmt.Sprint(restoredRuns) != fmt.Sprint(directTail) {
		t.Fatalf("post-restore decisions differ: restored=%v directTail=%v",
			restoredRuns, directTail)
	}
}

// Rejected, canceled and completed tasks disappear from every query.
func TestGoneTasksNotQueryable(t *testing.T) {
	s, _ := New(1)
	if r, _ := s.Admit(spec("J", 0, 2, 5)); !r.Accepted {
		t.Fatal("J should admit")
	}
	if r, _ := s.Admit(spec("K", 0, 5, 6)); r.Accepted {
		t.Fatal("K should be rejected")
	}
	// A malformed spec is an error, not a rejection.
	if _, err := s.Admit(spec("bad id", 0, 0, 5)); err == nil {
		t.Fatal("expected parameter error")
	}
	if err := s.Cancel("J"); err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel("J"); err == nil {
		t.Fatal("cancel of gone task must error")
	}
	if len(s.Tasks()) != 0 {
		t.Fatalf("no active tasks expected, got %+v", s.Tasks())
	}
	// Re-admitting a previously canceled id is allowed (it is not active).
	if r2, err := s.Admit(spec("J", 0, 1, 3)); err != nil || !r2.Accepted {
		t.Fatalf("re-admit J: %+v err=%v", r2, err)
	}
	if err := s.Advance(1); err != nil {
		t.Fatal(err)
	}
	if len(s.Tasks()) != 0 {
		t.Fatalf("completed J should leave active set: %+v", s.Tasks())
	}
	if s.Completed()["J"] != 1 {
		t.Fatalf("J completion not recorded: %+v", s.Completed())
	}
}

// Oversized scheduling windows and task counts are rejected explicitly with
// ErrLimitExceeded rather than silently building an enormous flow graph.
func TestLimitsEnforced(t *testing.T) {
	s, _ := New(1)
	if _, err := s.Admit(spec("wide", 0, 1, MaxHorizon+2)); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("expected ErrLimitExceeded, got %v", err)
	}
	// Analyze enforces the same horizon cap.
	big := []TaskSpec{{ID: "x", Release: 0, Work: 1, Deadline: MaxHorizon + 2}}
	if _, err := s.Analyze(big); !errors.Is(err, ErrLimitExceeded) {
		t.Fatalf("analyze horizon: expected ErrLimitExceeded, got %v", err)
	}
	// A within-limit task is unaffected.
	if r, err := s.Admit(spec("ok", 0, 1, MaxHorizon)); err != nil || !r.Accepted {
		t.Fatalf("within-limit admit failed: %+v err=%v", r, err)
	}
}

// Advancing with no ready tasks is a no-op on decisions but moves time.
func TestAdvanceThroughIdle(t *testing.T) {
	s, _ := New(2)
	if r, _ := s.Admit(spec("late", 5, 1, 8)); !r.Accepted {
		t.Fatal("admit failed")
	}
	if err := s.Advance(5); err != nil {
		t.Fatal(err)
	}
	if len(decisionRuns(s.Log())) != 0 {
		t.Fatalf("no decisions expected while idle: %v", s.Log())
	}
	if err := s.Advance(6); err != nil {
		t.Fatal(err)
	}
	if s.Completed()["late"] != 6 {
		t.Fatalf("late completion: %+v", s.Completed())
	}
}
