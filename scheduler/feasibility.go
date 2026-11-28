package scheduler

import "sort"

// job is the internal representation of an admitted task. Only remaining
// workload matters for every decision.
type job struct {
	id       string
	release  int64
	work     int64
	deadline int64
}

// rankKey defines the global tie-break order used by both EDF and the exact
// per-slot selection: deadline, then release, then id.
func lessRank(a, b job) bool {
	if a.deadline != b.deadline {
		return a.deadline < b.deadline
	}
	if a.release != b.release {
		return a.release < b.release
	}
	return a.id < b.id
}

func sortedJobs(jobs []job) []job {
	out := append([]job(nil), jobs...)
	sort.Slice(out, func(i, j int) bool { return lessRank(out[i], out[j]) })
	return out
}

// eventPoints returns the sorted, deduplicated union of release times and
// deadlines of all jobs with remaining work. When fromTime is non-negative it
// is forced into the set: in online use the current time is the effective
// release boundary of every active job, so feasibility intervals must be
// allowed to start there even when no job originally released at that instant.
func eventPoints(jobs []job, fromTime int64) []int64 {
	seen := map[int64]struct{}{}
	if fromTime >= 0 {
		seen[fromTime] = struct{}{}
	}
	for _, j := range jobs {
		if j.work <= 0 {
			continue
		}
		seen[j.release] = struct{}{}
		seen[j.deadline] = struct{}{}
	}
	points := make([]int64, 0, len(seen))
	for p := range seen {
		points = append(points, p)
	}
	sort.Slice(points, func(i, j int) bool { return points[i] < points[j] })
	return points
}

// findIntervalViolation enumerates the interval witnesses in the form the
// specification calls out: a job whose work exceeds its own window, or an
// interval [a,b) on event endpoints whose contained workload exceeds
// m*(b-a). It returns ok=false when no such interval exists even though the
// instance may still be infeasible for a subtler minimum-cut reason.
func findIntervalViolation(m int64, jobs []job, fromTime int64) (Violation, bool) {
	active := make([]job, 0, len(jobs))
	for _, j := range jobs {
		if j.work > 0 {
			active = append(active, j)
		}
	}
	for _, j := range sortedJobs(active) {
		window := j.deadline - j.release
		if j.work > window {
			return Violation{
				From:     j.release,
				To:       j.deadline,
				Demand:   j.work,
				Capacity: window,
				TaskIDs:  []string{j.id},
			}, true
		}
	}
	points := eventPoints(active, fromTime)
	for ai, a := range points {
		for bi := ai + 1; bi < len(points); bi++ {
			b := points[bi]
			var demand int64
			ids := []string{}
			for _, j := range active {
				if j.release >= a && j.deadline <= b {
					demand += j.work
					ids = append(ids, j.id)
				}
			}
			capacity := m * (b - a)
			if demand > capacity {
				sort.Strings(ids)
				return Violation{
					From:     a,
					To:       b,
					Demand:   demand,
					Capacity: capacity,
					TaskIDs:  ids,
				}, true
			}
		}
	}
	return Violation{}, false
}

// exactFeasible runs the authoritative unit-slot max-flow test. On failure
// it first looks for a spec-form interval witness (single-job window or
// aggregate interval overload); if none exists, it returns the minimum-cut
// witness describing the stranded jobs and the slot capacity they can reach.
// exactFeasible is the feasibility entry point. When fromTime is negative the
// call is an offline batch analysis; otherwise it is an online decision and
// fromTime is the current time, which is added to the witness event
// endpoints because every active job's effective release is clamped to it.
func exactFeasible(m int64, jobs []job, fromTime int64) (Violation, bool) {
	cutViolation, ok := flowCheck(m, jobs, fromTime)
	if ok {
		return Violation{}, true
	}
	if v, found := findIntervalViolation(m, jobs, fromTime); found {
		return v, false
	}
	return cutViolation, false
}

// intervalFeasible is the offline batch variant used by Analyze.
func intervalFeasible(m int64, jobs []job) (Violation, bool) {
	return exactFeasible(m, jobs, -1)
}

// flowCheck is the exact Horn (1974) max-flow formulation on unit time slots.
// For every integer slot t inside the scheduling horizon a slot node connects
// to the sink with capacity m; every job connects to the slots inside
// [release, deadline) with a unit-capacity edge, which enforces that a job
// occupies at most one machine in any single slot.
//
//	job    -> slot t in [release, deadline), capacity 1
//	slot t -> sink, capacity m
//	source -> job, capacity = remaining workload
//
// The set is feasible iff max flow equals total remaining workload. When it
// is not, a witness is derived from the residual reachable set (the source
// side of a minimum cut): the workload of the stranded jobs exceeds the
// capacity of every slot they can reach.
func flowCheck(m int64, jobs []job, fromTime int64) (Violation, bool) {
	active := make([]job, 0, len(jobs))
	var total int64
	minT, maxT := int64(-1), int64(0)
	for _, j := range jobs {
		if j.work <= 0 {
			continue
		}
		active = append(active, j)
		total += j.work
		if minT == -1 || j.release < minT {
			minT = j.release
		}
		if j.deadline > maxT {
			maxT = j.deadline
		}
	}
	if total == 0 {
		return Violation{}, true
	}
	if fromTime >= 0 && minT < fromTime {
		minT = fromTime
	}
	slotCount := maxT - minT
	if slotCount <= 0 {
		// Work exists but no slot lies inside any job window.
		ids := make([]string, len(active))
		for i, j := range active {
			ids[i] = j.id
		}
		sort.Strings(ids)
		return Violation{From: minT, To: maxT, Demand: total, Capacity: 0, TaskIDs: ids}, false
	}
	nJobs := len(active)
	jobBase := 1
	slotBase := jobBase + nJobs
	sink := slotBase + int(slotCount)
	d := newDinic(sink + 1)
	source := 0
	for i, j := range active {
		d.addEdge(source, jobBase+i, j.work)
	}
	for t := minT; t < maxT; t++ {
		d.addEdge(slotBase+int(t-minT), sink, m)
	}
	for i, j := range active {
		for t := j.release; t < j.deadline; t++ {
			if t < minT {
				continue
			}
			d.addEdge(jobBase+i, slotBase+int(t-minT), 1)
		}
	}
	if d.maxFlow(source, sink) == total {
		return Violation{}, true
	}
	// Residual reachability defines the source side of a minimum cut.
	d.bfs(source, sink)
	stranded := []string{}
	var strandedWork int64
	var from, to int64
	first := true
	for i, j := range active {
		if d.level[jobBase+i] != -1 {
			stranded = append(stranded, j.id)
			strandedWork += j.work
			if first || j.release < from {
				from = j.release
			}
			if first || j.deadline > to {
				to = j.deadline
			}
			first = false
		}
	}
	// Capacity available to the stranded jobs: the slots they can reach that
	// are themselves on the source side of the cut.
	reachableSlotCap := int64(0)
	for t := minT; t < maxT; t++ {
		if d.level[slotBase+int(t-minT)] != -1 {
			reachableSlotCap += m
		}
	}
	sort.Strings(stranded)
	return Violation{
		From:     from,
		To:       to,
		Demand:   strandedWork,
		Capacity: reachableSlotCap,
		TaskIDs:  stranded,
	}, false
}

// flowFeasibleAt is the boolean form used by internal callers that only need
// the verdict.
func flowFeasibleAt(m int64, jobs []job, fromTime int64) bool {
	_, ok := flowCheck(m, jobs, fromTime)
	return ok
}

// flowFeasible is the batch (offline) oracle used by tests.
func flowFeasible(m int64, jobs []job) bool {
	return flowFeasibleAt(m, jobs, -1)
}

// exactSlotFeasible reports whether a feasible schedule exists in which
// exactly the jobs in forced each spend one unit in the current slot
// [now, now+1); no other ready job may run there. Forced jobs have their
// workload decremented by one and connect only to slots starting at now+1,
// while every other job likewise schedules its remaining work from now+1.
// It is the membership test used by lexicographic backtracking.
func exactSlotFeasible(m int64, now int64, jobs []job, forced map[string]bool) bool {
	if int64(len(forced)) > m {
		return false
	}
	type state struct {
		j    job
		work int64
	}
	states := make([]state, 0, len(jobs))
	var total int64
	for _, j := range jobs {
		w := j.work
		if forced[j.id] {
			w--
			if w < 0 {
				return false
			}
		}
		if w <= 0 {
			continue
		}
		states = append(states, state{j: j, work: w})
		total += w
	}
	if total == 0 {
		return true
	}
	// Every remaining unit is scheduled in slots [now+1, deadline).
	minT := now + 1
	maxT := int64(0)
	for _, st := range states {
		if st.j.deadline > maxT {
			maxT = st.j.deadline
		}
	}
	slotCount := maxT - minT
	if slotCount <= 0 {
		return false // remaining work but no future slot fits it
	}
	nJobs := len(states)
	jobBase := 1
	slotBase := jobBase + nJobs
	sink := slotBase + int(slotCount)
	d := newDinic(sink + 1)
	source := 0
	for i, st := range states {
		d.addEdge(source, jobBase+i, st.work)
	}
	for t := minT; t < maxT; t++ {
		d.addEdge(slotBase+int(t-minT), sink, m)
	}
	for i, st := range states {
		for t := minT; t < st.j.deadline; t++ {
			d.addEdge(jobBase+i, slotBase+int(t-minT), 1)
		}
	}
	return d.maxFlow(source, sink) == total
}

// selectSlot chooses the tasks to run during [now, now+1). Among all sets of
// exactly min(m, #ready) ready tasks whose remaining workload stays exactly
// feasible after the slot, it returns the lexicographically smallest one
// under (deadline, release, id) ordering of the selected ids.
//
// A plain left-to-right greedy is unsound here: forcing a job alone can be
// infeasible while forcing it together with a later-ranked job is feasible,
// so earlier jobs must remain selectable after tentative failures. The
// lexicographically smallest feasible k-set is therefore found by
// backtracking over the ranked ready list, using exactSlotFeasible as the
// membership test and pruning branches that cannot still reach size k.
func selectSlot(m int64, now int64, jobs []job) []job {
	ready := make([]job, 0, len(jobs))
	for _, j := range sortedJobs(jobs) {
		if j.work > 0 && j.release <= now {
			ready = append(ready, j)
		}
	}
	k := int(m)
	if len(ready) < k {
		k = len(ready)
	}
	if k == 0 {
		return nil
	}
	chosen := make([]job, 0, k)
	forced := map[string]bool{}
	var dfs func(pos int) bool
	dfs = func(pos int) bool {
		if len(chosen) == k {
			// Only full k-sets are tested: a partial forced prefix may be
			// infeasible on its own while extendable to a feasible k-set
			// (e.g. forcing A alone saturates a tight slot, but {A,C} works).
			return exactSlotFeasible(m, now, jobs, forced)
		}
		// Not enough candidates left to reach k.
		if len(ready)-pos < k-len(chosen) {
			return false
		}
		// Prefer including ready[pos] to obtain the lexicographically
		// smallest feasible set, then fall back to skipping it.
		j := ready[pos]
		forced[j.id] = true
		chosen = append(chosen, j)
		if dfs(pos + 1) {
			return true
		}
		chosen = chosen[:len(chosen)-1]
		delete(forced, j.id)
		return dfs(pos + 1)
	}
	if !dfs(0) {
		// Unreachable while the feasibility invariant holds; return a
		// deterministic full-machine set rather than panicking.
		chosen = chosen[:0]
		for _, j := range ready[:k] {
			chosen = append(chosen, j)
		}
	}
	return chosen
}
