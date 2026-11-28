package scheduler

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
)

func spec(id string, release, work, deadline int64) TaskSpec {
	return TaskSpec{ID: id, Release: release, Work: work, Deadline: deadline}
}

// decisionRuns extracts the per-slot Run lists from a log that also contains
// lifecycle entries.
func decisionRuns(log []LogEntry) [][]string {
	var out [][]string
	for _, e := range log {
		if e.Event == "decision" {
			out = append(out, e.Run)
		}
	}
	return out
}

// ---- Exact feasibility: the four acceptance batches via Analyze ----

func TestAnalyzeCase1(t *testing.T) {
	s, err := New(2)
	if err != nil {
		t.Fatal(err)
	}
	a, err := s.Analyze([]TaskSpec{
		spec("A", 0, 2, 10),
		spec("B", 0, 2, 10),
		spec("C", 0, 10, 11),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !a.Feasible || a.Violation != nil {
		t.Fatalf("expected feasible, got %+v", a.Violation)
	}
	if a.Completions["A"] != 2 || a.Completions["B"] != 2 || a.Completions["C"] != 12 {
		t.Fatalf("unexpected EDF completions: %+v", a.Completions)
	}
	if len(a.Late) != 1 || a.Late[0].ID != "C" || a.Late[0].Lateness != 1 || a.Late[0].Complete != 12 {
		t.Fatalf("unexpected late list: %+v", a.Late)
	}
	// First EDF slot must run A and B.
	if len(a.Decisions) == 0 || fmt.Sprint(a.Decisions[0].Run) != "[A B]" {
		t.Fatalf("unexpected first decision: %+v", a.Decisions)
	}
}

func TestAnalyzeCase2(t *testing.T) {
	s, _ := New(2)
	a, err := s.Analyze([]TaskSpec{
		spec("a", 0, 4, 8),
		spec("b", 0, 4, 8),
		spec("c", 2, 6, 9),
	})
	if err != nil {
		t.Fatal(err)
	}
	if !a.Feasible {
		t.Fatalf("expected feasible, got violation %+v", a.Violation)
	}
	if a.Completions["a"] != 4 || a.Completions["b"] != 4 || a.Completions["c"] != 10 {
		t.Fatalf("unexpected EDF completions: %+v", a.Completions)
	}
	if len(a.Late) != 1 || a.Late[0].ID != "c" || a.Late[0].Lateness != 1 {
		t.Fatalf("unexpected late list: %+v", a.Late)
	}
}

func TestAnalyzeCase3(t *testing.T) {
	s, _ := New(1)
	a, err := s.Analyze([]TaskSpec{
		spec("P", 0, 3, 4),
		spec("Q", 0, 2, 4),
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.Feasible {
		t.Fatal("expected infeasible")
	}
	v := a.Violation
	if v == nil || v.From != 0 || v.To != 4 || v.Demand != 5 || v.Capacity != 4 {
		t.Fatalf("unexpected violation: %+v", v)
	}
}

func TestAnalyzeCase4(t *testing.T) {
	s, _ := New(2)
	a, err := s.Analyze([]TaskSpec{
		spec("X", 0, 3, 3),
		spec("Y", 0, 3, 3),
		spec("Z", 1, 2, 3),
	})
	if err != nil {
		t.Fatal(err)
	}
	if a.Feasible {
		t.Fatal("expected infeasible")
	}
	v := a.Violation
	if v == nil || v.From != 0 || v.To != 3 || v.Demand != 8 || v.Capacity != 6 {
		t.Fatalf("unexpected violation: %+v", v)
	}
	// Every single task fits its own window, but the aggregate does not.
	for _, j := range []TaskSpec{spec("X", 0, 3, 3), spec("Y", 0, 3, 3), spec("Z", 1, 2, 3)} {
		one, _ := s.Analyze([]TaskSpec{j})
		if !one.Feasible {
			t.Fatalf("task %s should be individually feasible", j.ID)
		}
	}
}

// ---- Exact online scheduling must not degrade into EDF ----

func runToEnd(t *testing.T, s *Scheduler, horizon int64) map[string]int64 {
	t.Helper()
	if err := s.Advance(horizon); err != nil {
		t.Fatal(err)
	}
	return s.Completed()
}

func TestExactScheduleCase1(t *testing.T) {
	s, _ := New(2)
	for _, j := range []TaskSpec{spec("A", 0, 2, 10), spec("B", 0, 2, 10), spec("C", 0, 10, 11)} {
		r, err := s.Admit(j)
		if err != nil || !r.Accepted {
			t.Fatalf("admit %s failed: %+v err=%v", j.ID, r, err)
		}
	}
	got := runToEnd(t, s, 11)
	want := map[string]int64{"A": 2, "B": 3, "C": 11}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("completions = %v, want %v", got, want)
	}
	// Verify the prescribed per-slot sequence.
	wantRuns := [][]string{
		{"A", "B"}, // t=0
		{"A", "C"}, // t=1
		{"B", "C"}, // t=2
		{"C"},      // t=3
	}
	decisions := decisionRuns(s.Log())
	for i, want := range wantRuns {
		if fmt.Sprint(decisions[i]) != fmt.Sprint(want) {
			t.Fatalf("slot %d: got %v want %v (decisions: %v)", i, decisions[i], want, decisions)
		}
	}
}

func TestExactScheduleCase2(t *testing.T) {
	s, _ := New(2)
	for _, j := range []TaskSpec{spec("a", 0, 4, 8), spec("b", 0, 4, 8), spec("c", 2, 6, 9)} {
		if r, err := s.Admit(j); err != nil || !r.Accepted {
			t.Fatalf("admit %s failed: %+v err=%v", j.ID, r, err)
		}
	}
	got := runToEnd(t, s, 9)
	want := map[string]int64{"a": 4, "b": 5, "c": 9}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("completions = %v, want %v", got, want)
	}
	wantRuns := [][]string{
		{"a", "b"}, // t=0,1,2
		{"a", "b"},
		{"a", "b"},
		{"a", "c"}, // t=3
		{"b", "c"}, // t=4
	}
	decisions := decisionRuns(s.Log())
	for i, want := range wantRuns {
		if fmt.Sprint(decisions[i]) != fmt.Sprint(want) {
			t.Fatalf("slot %d: got %v want %v", i, decisions[i], want)
		}
	}
}

// ---- Online admission uses remaining workload, not original ----

func TestAdmitRemainingWorkload(t *testing.T) {
	s, _ := New(1)
	r, err := s.Admit(spec("J", 0, 6, 10))
	if err != nil || !r.Accepted {
		t.Fatal(err)
	}
	if err := s.Advance(4); err != nil {
		t.Fatal(err)
	}
	// J has 2 units left; K needs 4 in [4,10): 2+4 == 6 exactly.
	r, err = s.Admit(spec("K", 4, 4, 10))
	if err != nil || !r.Accepted {
		t.Fatalf("K should be admitted on remaining workload: %+v err=%v", r, err)
	}
	got := runToEnd(t, s, 10)
	if got["J"] != 6 || got["K"] != 10 {
		t.Fatalf("unexpected completions %v", got)
	}
}

func TestAdmitRejectionLeavesStateUntouched(t *testing.T) {
	s, _ := New(1)
	if r, err := s.Admit(spec("J", 0, 6, 10)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	if err := s.Advance(4); err != nil {
		t.Fatal(err)
	}
	// K needs 5: remaining demand 2+5 = 7 > capacity 6.
	r, err := s.Admit(spec("K", 4, 5, 10))
	if err != nil {
		t.Fatal(err)
	}
	if r.Accepted || r.Reason != RejectInterval {
		t.Fatalf("expected interval rejection, got %+v", r)
	}
	if r.Violation == nil || r.Violation.Demand != 7 || r.Violation.Capacity != 6 {
		t.Fatalf("unexpected violation %+v", r.Violation)
	}
	if len(s.Tasks()) != 1 || s.Tasks()[0].ID != "J" || s.Tasks()[0].Work != 2 {
		t.Fatalf("state changed after rejection: %+v", s.Tasks())
	}
	// J still finishes on time.
	got := runToEnd(t, s, 10)
	if got["J"] != 6 {
		t.Fatalf("J completion = %v, want 6", got)
	}
}

func TestSingleTaskRejectionIsDistinct(t *testing.T) {
	s, _ := New(2)
	if err := s.Advance(5); err != nil {
		t.Fatal(err)
	}
	// release adjusted to 5, deadline 7, work 4: only 2 slots.
	r, err := s.Admit(spec("L", 0, 4, 7))
	if err != nil {
		t.Fatal(err)
	}
	if r.Accepted || r.Reason != RejectSingleTask {
		t.Fatalf("expected single-task rejection: %+v", r)
	}
	if !r.ReleaseAdjusted || r.EffectiveRelease != 5 {
		t.Fatalf("expected adjusted release 5: %+v", r)
	}
}

// ---- Concurrent admits: exactly one of two mutually exclusive tasks wins ----

func TestConcurrentAdmitRacingBarrier(t *testing.T) {
	s, _ := New(1)
	var ready, start, done sync.WaitGroup
	ready.Add(2)
	start.Add(1)
	done.Add(2)
	results := make([]AdmitResult, 2)
	errs := make([]error, 2)
	for i := 0; i < 2; i++ {
		i := i
		go func() {
			defer done.Done()
			ready.Done()
			start.Wait() // start barrier, no sleeping
			results[i], errs[i] = s.Admit(spec(fmt.Sprintf("T%d", i), 0, 3, 4))
		}()
	}
	ready.Wait()
	start.Done()
	done.Wait()
	accepted := 0
	for i := 0; i < 2; i++ {
		if errs[i] != nil {
			t.Fatal(errs[i])
		}
		if results[i].Accepted {
			accepted++
		} else if results[i].Reason != RejectInterval {
			t.Fatalf("loser should fail on interval demand: %+v", results[i])
		}
	}
	if accepted != 1 {
		t.Fatalf("exactly one admission expected, got %d", accepted)
	}
	// The surviving set is feasible and completes on time.
	got := runToEnd(t, s, 4)
	for id, c := range got {
		if c > 4 {
			t.Fatalf("task %s late: %d", id, c)
		}
	}
}

// ---- Cancel ----

func TestCancelQueuedRunningAndFuture(t *testing.T) {
	s, _ := New(2)
	for _, j := range []TaskSpec{
		spec("A", 0, 3, 8),
		spec("B", 0, 3, 8),
		spec("F", 5, 2, 9),
	} {
		if r, err := s.Admit(j); err != nil || !r.Accepted {
			t.Fatal(err)
		}
	}
	if err := s.Advance(1); err != nil {
		t.Fatal(err)
	}
	if err := s.Cancel("B"); err != nil { // running/queued
		t.Fatal(err)
	}
	if err := s.Cancel("F"); err != nil { // not yet released
		t.Fatal(err)
	}
	if err := s.Cancel("ghost"); err == nil {
		t.Fatal("cancel of unknown id must error")
	}
	got := runToEnd(t, s, 8)
	if _, ok := got["B"]; ok {
		t.Fatal("canceled task must not complete")
	}
	if _, ok := got["F"]; ok {
		t.Fatal("future task canceled before release must not run")
	}
	if got["A"] != 3 { // one unit already ran at t=0, then alone for two
		t.Fatalf("A completion = %v, want 3", got["A"])
	}
}

// ---- Advance equivalence: one big call vs per-unit calls ----

func TestAdvanceEquivalence(t *testing.T) {
	build := func() *Scheduler {
		s, _ := New(2)
		for _, j := range []TaskSpec{spec("A", 0, 2, 10), spec("B", 0, 2, 10), spec("C", 0, 10, 11)} {
			if r, err := s.Admit(j); err != nil || !r.Accepted {
				t.Fatal(err)
			}
		}
		return s
	}
	big := build()
	if err := big.Advance(11); err != nil {
		t.Fatal(err)
	}
	unit := build()
	for unit.Now() < 11 {
		if err := unit.Advance(unit.Now() + 1); err != nil {
			t.Fatal(err)
		}
	}
	if fmt.Sprint(big.Completed()) != fmt.Sprint(unit.Completed()) {
		t.Fatalf("big=%v unit=%v", big.Completed(), unit.Completed())
	}
	if fmt.Sprint(big.Log()) != fmt.Sprint(unit.Log()) {
		t.Fatalf("decision logs differ:\nbig:  %+v\nunit: %+v", big.Log(), unit.Log())
	}
}

// ---- Snapshot / restore determinism ----

func TestSnapshotRoundTrip(t *testing.T) {
	s, _ := New(2)
	for _, j := range []TaskSpec{spec("A", 0, 2, 10), spec("B", 0, 2, 10), spec("C", 0, 10, 11)} {
		if r, err := s.Admit(j); err != nil || !r.Accepted {
			t.Fatal(err)
		}
	}
	if err := s.Advance(3); err != nil {
		t.Fatal(err)
	}
	snap := s.Snapshot()

	// Direct continuation.
	if err := s.Advance(11); err != nil {
		t.Fatal(err)
	}
	direct := s.Completed()

	// Restore and continue identically.
	s2, _ := New(2)
	if err := s2.Restore(snap); err != nil {
		t.Fatal(err)
	}
	if err := s2.Advance(11); err != nil {
		t.Fatal(err)
	}
	if fmt.Sprint(s2.Completed()) != fmt.Sprint(direct) {
		t.Fatalf("restored=%v direct=%v", s2.Completed(), direct)
	}
	if s2.Now() != 11 {
		t.Fatalf("restored now = %d", s2.Now())
	}
}

func TestSnapshotRejectsTruncationAndVersions(t *testing.T) {
	s, _ := New(2)
	if r, err := s.Admit(spec("A", 0, 2, 10)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	snap := s.Snapshot()

	// Truncated text.
	cut := snap[:len(snap)-4]
	before := fmt.Sprint(s.Tasks())
	if err := s.Restore(cut); err == nil {
		t.Fatal("truncated snapshot must be rejected")
	}
	if fmt.Sprint(s.Tasks()) != before {
		t.Fatal("state changed after failed restore")
	}
	// Corrupted body.
	corrupt := strings.Replace(snap, "work=2", "work=3", 1)
	if err := s.Restore(corrupt); err == nil {
		t.Fatal("corrupted snapshot must be rejected")
	}
	// Higher version.
	high := strings.Replace(snap, "version=2", "version=3", 1)
	if err := s.Restore(high); err == nil {
		t.Fatal("higher version must be rejected")
	}
}

func TestSnapshotV1ReleaseDefaultsToNow(t *testing.T) {
	s, _ := New(1)
	if r, err := s.Admit(spec("J", 0, 6, 10)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	if err := s.Advance(4); err != nil {
		t.Fatal(err)
	}
	// Hand-build a v1 snapshot: no release column, release defaults to now=4.
	body := "time=4\ntask id=J work=2 deadline=10\n"
	v1 := fmt.Sprintf("version=1\n%ssha256=%s\nEND\n", body, checksumText(1, body))
	s2, _ := New(1)
	if err := s2.Restore(v1); err != nil {
		t.Fatal(err)
	}
	tasks := s2.Tasks()
	if len(tasks) != 1 || tasks[0].Release != 4 || tasks[0].Work != 2 {
		t.Fatalf("v1 restore: %+v", tasks)
	}
	if err := s2.Advance(6); err != nil {
		t.Fatal(err)
	}
	if s2.Completed()["J"] != 6 {
		t.Fatalf("v1 restored schedule: %+v", s2.Completed())
	}
}

// ---- Parameter validation ----

func TestParameterValidation(t *testing.T) {
	if _, err := New(0); err == nil {
		t.Fatal("m=0 must be rejected")
	}
	if _, err := New(MaxMachines + 1); err == nil {
		t.Fatal("m above limit must be rejected")
	}
	s, _ := New(1)
	bad := []TaskSpec{
		spec("z", 0, 0, 4),
		spec("z", 0, -1, 4),
		spec("z", 4, 2, 4),
		spec("z", 5, 2, 5),
		spec("bad\nid", 0, 1, 4),
	}
	for _, b := range bad {
		if _, err := s.Admit(b); err == nil {
			t.Fatalf("bad spec accepted: %+v", b)
		}
	}
	if r, err := s.Admit(spec("dup", 0, 1, 4)); err != nil || !r.Accepted {
		t.Fatal(err)
	}
	if _, err := s.Admit(spec("dup", 0, 1, 4)); err == nil {
		t.Fatal("duplicate id must be rejected")
	}
	if err := s.Advance(3); err != nil {
		t.Fatal(err)
	}
	if err := s.Advance(2); err == nil {
		t.Fatal("backwards Advance must be rejected")
	}
}

// ---- Randomized oracle: flow verdict vs independent witness checks ----

// TestFlowWitnessConsistency verifies the internal contract: whenever the
// unit-slot flow rejects a set, findViolation produces a witness that is
// genuinely over capacity under the stated rule.
func TestFlowWitnessConsistency(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	for iter := 0; iter < 500; iter++ {
		n := 1 + rng.Intn(8)
		m := int64(1 + rng.Intn(3))
		jobs := make([]job, 0, n)
		for i := 0; i < n; i++ {
			rel := int64(rng.Intn(6))
			dl := rel + 1 + int64(rng.Intn(8))
			w := int64(1 + rng.Intn(6))
			jobs = append(jobs, job{
				id:       fmt.Sprintf("j%d", i),
				release:  rel,
				work:     w,
				deadline: dl,
			})
		}
		flowOK := flowFeasible(m, jobs)
		v, intervalOK := intervalFeasible(m, jobs)
		if flowOK != intervalOK {
			t.Fatalf("verdict disagreement iter=%d m=%d jobs=%+v flow=%v interval=%v",
				iter, m, jobs, flowOK, intervalOK)
		}
		if !flowOK {
			// Every witness, regardless of shape, must at least report a
			// genuine overload.
			if v.Demand <= v.Capacity {
				t.Fatalf("iter=%d: witness not over capacity: %+v", iter, v)
			}
			// Single-job window witnesses name exactly that job and use the
			// window length as capacity.
			if len(v.TaskIDs) == 1 {
				var j job
				for _, cand := range jobs {
					if cand.id == v.TaskIDs[0] {
						j = cand
					}
				}
				if j.work <= j.deadline-j.release || v.Capacity != j.deadline-j.release {
					t.Fatalf("iter=%d: false single-job witness %+v", iter, v)
				}
				continue
			}
			// Aggregate witnesses: either a spec-form interval overload
			// (capacity = m*(b-a)) or a minimum-cut witness (capacity =
			// reachable slot capacity).
			var intervalDemand int64
			for _, j := range jobs {
				if j.release >= v.From && j.deadline <= v.To {
					intervalDemand += j.work
				}
			}
			intervalCap := m * (v.To - v.From)
			if intervalDemand == v.Demand && v.Capacity == intervalCap {
				continue // well-formed interval witness
			}
			// Otherwise it must be a cut witness: demand equals the summed
			// workload of exactly the named stranded jobs.
			var namedWork int64
			byID := map[string]job{}
			for _, j := range jobs {
				byID[j.id] = j
			}
			for _, id := range v.TaskIDs {
				namedWork += byID[id].work
			}
			if namedWork != v.Demand {
				t.Fatalf("iter=%d: cut witness demand mismatch: %+v", iter, v)
			}
		}
	}
}

// TestIndependentBruteForceOracle cross-checks the flow against an
// independent exhaustive scheduler for tiny horizons.
func TestIndependentBruteForceOracle(t *testing.T) {
	rng := rand.New(rand.NewSource(99))
	for iter := 0; iter < 150; iter++ {
		m := int64(1 + rng.Intn(2))
		n := 1 + rng.Intn(4)
		horizon := int64(6)
		jobs := make([]job, 0, n)
		for i := 0; i < n; i++ {
			rel := int64(rng.Intn(3))
			dl := rel + 1 + int64(rng.Intn(int(horizon)))
			w := int64(1 + rng.Intn(4))
			jobs = append(jobs, job{
				id:       fmt.Sprintf("j%d", i),
				release:  rel,
				work:     w,
				deadline: dl,
			})
		}
		flowOK := flowFeasible(m, jobs)
		bruteOK := bruteForceFeasible(int(m), jobs, horizon+2)
		if flowOK != bruteOK {
			t.Fatalf("iter=%d m=%d jobs=%+v flow=%v brute=%v", iter, m, jobs, flowOK, bruteOK)
		}
	}
}

// bruteForceFeasible exhaustively searches for a preemptive schedule by
// recursively assigning up to m distinct ready jobs to each slot.
func bruteForceFeasible(m int, jobs []job, horizon int64) bool {
	work := map[string]int64{}
	var minRel int64
	for i, j := range jobs {
		work[j.id] = j.work
		if i == 0 || j.release < minRel {
			minRel = j.release
		}
	}
	var rec func(t int64) bool
	rec = func(t int64) bool {
		if t > horizon {
			return false
		}
		ready := []string{}
		for _, j := range jobs {
			if work[j.id] > 0 && j.release <= t {
				ready = append(ready, j.id)
			}
		}
		if len(ready) == 0 {
			for _, w := range work {
				if w > 0 {
					return rec(t + 1)
				}
			}
			return true
		}
		k := m
		if len(ready) < k {
			k = len(ready)
		}
		var choose func(start, size int, picked []string) bool
		choose = func(start, size int, picked []string) bool {
			if size == 0 {
				for _, id := range picked {
					work[id]--
				}
				allDone := true
				for _, w := range work {
					if w > 0 {
						allDone = false
					}
				}
				ok := allDone
				if !ok {
					hopeless := false
					for _, j := range jobs {
						if work[j.id] > 0 && t+1 >= j.deadline {
							hopeless = true
						}
					}
					if !hopeless {
						ok = rec(t + 1)
					}
				}
				for _, id := range picked {
					work[id]++
				}
				return ok
			}
			for i := start; i <= len(ready)-size; i++ {
				if choose(i+1, size-1, append(picked, ready[i])) {
					return true
				}
			}
			return false
		}
		for size := k; size >= 1; size-- {
			if choose(0, size, nil) {
				return true
			}
		}
		return false
	}
	return rec(minRel)
}

// ---- Randomized end-to-end: exact scheduler always meets deadlines ----

func TestExactSchedulerNeverLate(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for iter := 0; iter < 200; iter++ {
		m := 1 + rng.Intn(3)
		s, _ := New(m)
		horizon := int64(12 + rng.Intn(8))
		n := 2 + rng.Intn(6)
		ids := map[string]int64{}
		for i := 0; i < n; i++ {
			id := fmt.Sprintf("t%d", i)
			rel := int64(rng.Intn(8))
			dl := rel + 1 + int64(rng.Intn(int(horizon)))
			if dl > horizon+4 {
				dl = horizon + 4
			}
			w := int64(1 + rng.Intn(4))
			r, err := s.Admit(spec(id, rel, w, dl))
			if err != nil {
				t.Fatal(err)
			}
			if r.Accepted {
				ids[id] = dl
			}
		}
		if err := s.Advance(horizon + 4); err != nil {
			t.Fatal(err)
		}
		for id, dl := range ids {
			c, ok := s.Completed()[id]
			if !ok {
				t.Fatalf("iter=%d: admitted task %s never completed", iter, id)
			}
			if c > dl {
				t.Fatalf("iter=%d: task %s completed %d after deadline %d", iter, id, c, dl)
			}
		}
		if len(s.Tasks()) != 0 {
			t.Fatalf("iter=%d: leftover tasks %+v", iter, s.Tasks())
		}
	}
}
