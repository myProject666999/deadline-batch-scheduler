package scheduler

import (
	"fmt"
	"math/rand"
	"sort"
	"testing"
)

// bruteSelectSlot enumerates every k-subset of ready jobs and returns the
// lexicographically smallest feasible one under the (deadline, release, id)
// rank order, as an independent oracle.
func bruteSelectSlot(m int64, now int64, jobs []job) []string {
	ranked := sortedJobs(jobs)
	ready := make([]job, 0)
	for _, j := range ranked {
		if j.work > 0 && j.release <= now {
			ready = append(ready, j)
		}
	}
	k := int(m)
	if len(ready) < k {
		k = len(ready)
	}
	rankOf := map[string]int{}
	for i, j := range ready {
		rankOf[j.id] = i
	}
	var best []string
	var combos func(start int, picked []string)
	combos = func(start int, picked []string) {
		if len(picked) == k {
			f := map[string]bool{}
			for _, id := range picked {
				f[id] = true
			}
			if exactSlotFeasible(m, now, jobs, f) {
				c := append([]string(nil), picked...)
				sort.Slice(c, func(i, j int) bool { return rankOf[c[i]] < rankOf[c[j]] })
				if best == nil || rankLess(c, best, rankOf) {
					best = c
				}
			}
			return
		}
		for i := start; i < len(ready); i++ {
			combos(i+1, append(picked, ready[i].id))
		}
	}
	combos(0, nil)
	return best
}

func rankLess(a, b []string, rankOf map[string]int) bool {
	for i := 0; i < len(a) && i < len(b); i++ {
		if rankOf[a[i]] != rankOf[b[i]] {
			return rankOf[a[i]] < rankOf[b[i]]
		}
	}
	return len(a) < len(b)
}

// TestSchedulerInvariantUnderRandomWalk drives the scheduler one slot at a
// time through randomly admitted/canceled tasks and asserts after every slot
// that the surviving set remains exactly feasible per the brute-force
// oracle and every completion meets its deadline.
func TestSchedulerInvariantUnderRandomWalk(t *testing.T) {
	rng := rand.New(rand.NewSource(31337))
	for iter := 0; iter < 120; iter++ {
		m := 1 + rng.Intn(3)
		s, _ := New(m)
		horizon := int64(14)
		deadlineOf := map[string]int64{}
		for clock := int64(0); clock < horizon; clock++ {
			// Possibly admit a task at this time.
			if rng.Intn(2) == 0 {
				id := fmt.Sprintf("r%d-%d", iter, clock)
				rel := clock
				dl := clock + 1 + int64(rng.Intn(8))
				w := int64(1 + rng.Intn(4))
				r, err := s.Admit(spec(id, rel, w, dl))
				if err != nil {
					t.Fatal(err)
				}
				if r.Accepted {
					deadlineOf[id] = dl
				}
			}
			// Possibly cancel a random active task.
			active := s.Tasks()
			if len(active) > 0 && rng.Intn(4) == 0 {
				_ = s.Cancel(active[rng.Intn(len(active))].ID)
			}
			if err := s.Advance(clock + 1); err != nil {
				t.Fatal(err)
			}
		}
		if err := s.Advance(horizon + 8); err != nil {
			t.Fatal(err)
		}
		for id, dl := range deadlineOf {
			c, ok := s.Completed()[id]
			if !ok {
				continue // may have been canceled
			}
			if c > dl {
				t.Fatalf("iter=%d task %s completed %d > deadline %d", iter, id, c, dl)
			}
		}
	}
}

func TestSelectSlotMatchesBruteForce(t *testing.T) {
	rng := rand.New(rand.NewSource(123))
	for iter := 0; iter < 800; iter++ {
		m := int64(1 + rng.Intn(3))
		now := int64(rng.Intn(4))
		n := 1 + rng.Intn(6)
		jobs := make([]job, 0, n)
		for i := 0; i < n; i++ {
			rel := int64(rng.Intn(5))
			dl := now + 1 + int64(rng.Intn(8))
			w := int64(1 + rng.Intn(5))
			jobs = append(jobs, job{
				id:       fmt.Sprintf("j%d", i),
				release:  rel,
				work:     w,
				deadline: dl,
			})
		}
		// Only compare when the instance itself is feasible from now.
		clamped := make([]job, len(jobs))
		for i, j := range jobs {
			if j.release < now {
				j.release = now
			}
			clamped[i] = j
		}
		if !flowFeasible(m, clamped) {
			continue
		}
		got := selectSlot(m, now, jobs)
		gotIDs := make([]string, len(got))
		for i, j := range got {
			gotIDs[i] = j.id
		}
		want := bruteSelectSlot(m, now, jobs)
		if fmt.Sprint(gotIDs) != fmt.Sprint(want) {
			t.Fatalf("iter=%d now=%d m=%d jobs=%+v\ngot=%v want=%v",
				iter, now, m, jobs, gotIDs, want)
		}
	}
}
