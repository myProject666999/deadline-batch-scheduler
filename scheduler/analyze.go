package scheduler

import "sort"

// edfSimulate runs the global earliest-deadline-first simulation described in
// the specification: in every slot the up to m ready tasks with the smallest
// (deadline, release, id) rank each run for one unit. Idle slots are skipped
// by jumping to the next release time. The simulation runs until every task
// completes, even if deadlines are already missed.
func edfSimulate(m int64, specs []TaskSpec) (decisions []Decision, completions map[string]int64) {
	completions = map[string]int64{}
	if len(specs) == 0 {
		return nil, completions
	}
	jobs := make([]job, len(specs))
	work := make(map[string]int64, len(specs))
	for i, s := range specs {
		jobs[i] = job{id: s.ID, release: s.Release, work: s.Work, deadline: s.Deadline}
		work[s.ID] = s.Work
	}
	t := jobs[0].release
	for _, j := range jobs {
		if j.release < t {
			t = j.release
		}
	}
	for len(completions) < len(jobs) {
		ready := make([]job, 0)
		for _, j := range sortedJobs(jobs) {
			if work[j.id] > 0 && j.release <= t {
				ready = append(ready, j)
			}
		}
		if len(ready) == 0 {
			// Jump to the next future release instead of burning idle
			// slots one by one; no decision occurs while idle.
			var next int64 = -1
			for _, j := range jobs {
				if work[j.id] > 0 && j.release > t && (next == -1 || j.release < next) {
					next = j.release
				}
			}
			if next == -1 {
				break
			}
			t = next
			continue
		}
		run := ready
		if int64(len(run)) > m {
			run = run[:m]
		}
		ids := make([]string, len(run))
		for i, j := range run {
			work[j.id]--
			ids[i] = j.id
			if work[j.id] == 0 {
				completions[j.id] = t + 1
			}
		}
		decisions = append(decisions, Decision{Time: t, Run: ids})
		t++
	}
	return decisions, completions
}

// analyze computes the exact feasibility verdict, a violating interval when
// infeasible, the global EDF simulation and the list of late tasks.
func analyze(m int64, specs []TaskSpec) Analysis {
	jobs := make([]job, len(specs))
	for i, s := range specs {
		jobs[i] = job{id: s.ID, release: s.Release, work: s.Work, deadline: s.Deadline}
	}
	res := Analysis{Completions: map[string]int64{}}
	if v, ok := intervalFeasible(m, jobs); !ok {
		res.Feasible = false
		violation := v
		res.Violation = &violation
	} else {
		res.Feasible = true
	}
	decisions, completions := edfSimulate(m, specs)
	res.Decisions = decisions
	res.Completions = completions
	byID := map[string]TaskSpec{}
	for _, s := range specs {
		byID[s.ID] = s
	}
	for id, c := range completions {
		dl := byID[id].Deadline
		if c > dl {
			res.Late = append(res.Late, LateTask{
				ID:       id,
				Complete: c,
				Deadline: dl,
				Lateness: c - dl,
			})
		}
	}
	sort.Slice(res.Late, func(i, j int) bool {
		if res.Late[i].Complete != res.Late[j].Complete {
			return res.Late[i].Complete < res.Late[j].Complete
		}
		return res.Late[i].ID < res.Late[j].ID
	})
	return res
}
