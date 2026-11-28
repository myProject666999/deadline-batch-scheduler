package scheduler

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// LogEntry is one structured decision or lifecycle record. Only task ids and
// scheduler-level values are ever recorded; command lines and environment
// variables are never touched.
type LogEntry struct {
	Time      int64            `json:"time,omitempty"`
	Event     string           `json:"event"`
	TaskID    string           `json:"task_id,omitempty"`
	Run       []string         `json:"run,omitempty"`
	Reason    string           `json:"reason,omitempty"`
	Violation *Violation       `json:"violation,omitempty"`
	Fields    map[string]int64 `json:"fields,omitempty"`
}

// Scheduler is an online preemptive scheduler for m identical machines.
// Every method is safe for concurrent use; all operations are serialized
// internally, so any interleaving is equivalent to some serial order.
type Scheduler struct {
	mu sync.Mutex

	m         int64
	now       int64
	active    map[string]*job
	completed map[string]int64 // id -> completion time
	log       []LogEntry
}

// New constructs a Scheduler for m identical machines. m must be positive and
// no greater than MaxMachines.
func New(m int) (*Scheduler, error) {
	if m <= 0 || m > MaxMachines {
		return nil, fmt.Errorf("%w: machines must be in [1,%d], got %d", ErrLimitExceeded, MaxMachines, m)
	}
	return &Scheduler{
		m:         int64(m),
		active:    map[string]*job{},
		completed: map[string]int64{},
	}, nil
}

// validID rejects empty ids, control characters (which could otherwise forge
// log lines or snapshot rows) and surrounding whitespace.
func validID(id string) bool {
	if id == "" || strings.TrimSpace(id) != id {
		return false
	}
	for _, r := range id {
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func (s *Scheduler) appendLog(e LogEntry) {
	s.log = append(s.log, e)
	if len(s.log) > maxLogEntries {
		s.log = append([]LogEntry(nil), s.log[len(s.log)-maxLogEntries:]...)
	}
}

// Log returns a copy of the retained decision log (bounded ring buffer).
func (s *Scheduler) Log() []LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]LogEntry, len(s.log))
	copy(out, s.log)
	return out
}

// Now returns the current scheduler time.
func (s *Scheduler) Now() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.now
}

// Machines returns the configured number of machines.
func (s *Scheduler) Machines() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return int(s.m)
}

func validateSpec(spec TaskSpec) error {
	if !validID(spec.ID) {
		return fmt.Errorf("%w: invalid task id", ErrInvalidArgument)
	}
	if spec.Work <= 0 {
		return fmt.Errorf("%w: workload must be positive, got %d", ErrInvalidArgument, spec.Work)
	}
	if spec.Deadline <= spec.Release {
		return fmt.Errorf("%w: deadline %d must be later than release %d", ErrInvalidArgument, spec.Deadline, spec.Release)
	}
	return nil
}

// Admit adds a task at the current time. The exact feasibility test uses the
// remaining workloads of already admitted tasks; the task is admitted only
// when the combined set stays exactly feasible. A refusal changes no state.
func (s *Scheduler) Admit(spec TaskSpec) (AdmitResult, error) {
	if err := validateSpec(spec); err != nil {
		return AdmitResult{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.active[spec.ID]; exists {
		return AdmitResult{}, fmt.Errorf("%w: duplicate task id %q", ErrInvalidArgument, spec.ID)
	}
	if _, done := s.completed[spec.ID]; done {
		return AdmitResult{}, fmt.Errorf("%w: duplicate task id %q", ErrInvalidArgument, spec.ID)
	}
	if len(s.active) >= MaxTasks {
		return AdmitResult{}, fmt.Errorf("%w: at most %d active tasks", ErrLimitExceeded, MaxTasks)
	}

	eff := spec.Release
	adjusted := false
	if eff < s.now {
		eff = s.now
		adjusted = true
	}
	if spec.Deadline-eff > MaxHorizon {
		return AdmitResult{}, fmt.Errorf("%w: scheduling window %d exceeds MaxHorizon %d",
			ErrLimitExceeded, spec.Deadline-eff, MaxHorizon)
	}
	// The combined horizon spans the earliest effective release through the
	// furthest deadline of every active task plus this one.
	if len(s.active) > 0 {
		var minRel, maxDl int64 = eff, spec.Deadline
		for _, j := range s.active {
			r := j.release
			if r < s.now {
				r = s.now
			}
			if r < minRel {
				minRel = r
			}
			if j.deadline > maxDl {
				maxDl = j.deadline
			}
		}
		if maxDl-minRel > MaxHorizon {
			return AdmitResult{}, fmt.Errorf("%w: combined scheduling window exceeds MaxHorizon %d",
				ErrLimitExceeded, MaxHorizon)
		}
	}
	res := AdmitResult{EffectiveRelease: eff, ReleaseAdjusted: adjusted}

	// Single-task check first: with a dedicated machine the task needs
	// work slots inside [eff, deadline). This rejection is distinct from an
	// interval-demand violation.
	if spec.Work > spec.Deadline-eff {
		res.Accepted = false
		res.Reason = RejectSingleTask
		s.appendLog(LogEntry{
			Time:   s.now,
			Event:  "admit-rejected",
			TaskID: spec.ID,
			Reason: string(RejectSingleTask),
			Fields: map[string]int64{
				"work": spec.Work, "release": eff, "deadline": spec.Deadline,
			},
		})
		return res, nil
	}

	candidate := make([]job, 0, len(s.active)+1)
	// Remaining-work feasibility is an online problem: every job already
	// released has its effective release clamped to now, because its
	// remaining work can only be scheduled in [now, deadline).
	for _, j := range s.active {
		r := j.release
		if r < s.now {
			r = s.now
		}
		candidate = append(candidate, job{
			id:       j.id,
			release:  r,
			work:     j.work,
			deadline: j.deadline,
		})
	}
	candidate = append(candidate, job{
		id:       spec.ID,
		release:  eff,
		work:     spec.Work,
		deadline: spec.Deadline,
	})
	if v, ok := intervalFeasible(s.m, candidate); !ok {
		res.Accepted = false
		res.Reason = RejectInterval
		violation := v
		res.Violation = &violation
		s.appendLog(LogEntry{
			Time:      s.now,
			Event:     "admit-rejected",
			TaskID:    spec.ID,
			Reason:    string(RejectInterval),
			Violation: &violation,
		})
		return res, nil
	}

	s.active[spec.ID] = &job{
		id:       spec.ID,
		release:  eff,
		work:     spec.Work,
		deadline: spec.Deadline,
	}
	res.Accepted = true
	s.appendLog(LogEntry{
		Time:   s.now,
		Event:  "admitted",
		TaskID: spec.ID,
		Fields: map[string]int64{
			"work": spec.Work, "release": eff, "deadline": spec.Deadline,
		},
	})
	return res, nil
}

// Cancel removes a queued, running or not-yet-released task and discards its
// remaining workload. Later slots are selected anew from the current time.
func (s *Scheduler) Cancel(id string) error {
	if !validID(id) {
		return fmt.Errorf("%w: invalid task id", ErrInvalidArgument)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	j, ok := s.active[id]
	if !ok {
		return fmt.Errorf("%w: %q", ErrUnknownTask, id)
	}
	delete(s.active, id)
	s.appendLog(LogEntry{
		Time:   s.now,
		Event:  "canceled",
		TaskID: id,
		Fields: map[string]int64{"remaining_work": j.work},
	})
	return nil
}

// step runs one unit slot [now, now+1): select the exact-feasible set,
// decrement workloads and record completions at the slot boundary.
func (s *Scheduler) step() {
	jobs := make([]job, 0, len(s.active))
	for _, j := range s.active {
		jobs = append(jobs, *j)
	}
	chosen := selectSlot(s.m, s.now, jobs)
	if len(chosen) == 0 {
		return
	}
	ids := make([]string, len(chosen))
	for i, j := range chosen {
		ids[i] = j.id
		active := s.active[j.id]
		active.work--
		if active.work == 0 {
			s.completed[j.id] = s.now + 1
			delete(s.active, j.id)
		}
	}
	s.appendLog(LogEntry{Time: s.now, Event: "decision", Run: ids})
}

// Advance moves scheduler time to t, executing one selection per crossed unit
// slot, so its result is identical to repeated one-unit calls. Completions
// are recorded on the slot boundary where they occur.
func (s *Scheduler) Advance(t int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if t < s.now {
		return fmt.Errorf("%w: cannot advance backwards from %d to %d", ErrInvalidArgument, s.now, t)
	}
	for s.now < t {
		s.step()
		s.now++
	}
	return nil
}

// Tasks returns the current state of every admitted, not-yet-completed task,
// ordered by (deadline, release, id).
func (s *Scheduler) Tasks() []TaskState {
	s.mu.Lock()
	defer s.mu.Unlock()
	jobs := make([]job, 0, len(s.active))
	for _, j := range s.active {
		jobs = append(jobs, *j)
	}
	sortJobs := sortedJobs(jobs)
	out := make([]TaskState, len(sortJobs))
	for i, j := range sortJobs {
		out[i] = TaskState{ID: j.id, Release: j.release, Work: j.work, Deadline: j.deadline}
	}
	return out
}

// Completed returns a copy of the completed-task set with completion times.
func (s *Scheduler) Completed() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int64, len(s.completed))
	for id, t := range s.completed {
		out[id] = t
	}
	return out
}

// Analyze runs an exact feasibility analysis plus EDF simulation over an
// ad-hoc batch without touching scheduler state.
func (s *Scheduler) Analyze(specs []TaskSpec) (Analysis, error) {
	for _, spec := range specs {
		if err := validateSpec(spec); err != nil {
			return Analysis{}, err
		}
	}
	ids := map[string]struct{}{}
	for _, spec := range specs {
		if _, dup := ids[spec.ID]; dup {
			return Analysis{}, fmt.Errorf("%w: duplicate task id %q", ErrInvalidArgument, spec.ID)
		}
		ids[spec.ID] = struct{}{}
	}
	if len(specs) > MaxTasks {
		return Analysis{}, fmt.Errorf("%w: at most %d tasks per analysis", ErrLimitExceeded, MaxTasks)
	}
	if len(specs) > 0 {
		minRel, maxDl := specs[0].Release, specs[0].Deadline
		for _, spec := range specs[1:] {
			if spec.Release < minRel {
				minRel = spec.Release
			}
			if spec.Deadline > maxDl {
				maxDl = spec.Deadline
			}
		}
		if maxDl-minRel > MaxHorizon {
			return Analysis{}, fmt.Errorf("%w: scheduling window exceeds MaxHorizon %d",
				ErrLimitExceeded, MaxHorizon)
		}
	}
	s.mu.Lock()
	m := s.m
	s.mu.Unlock()
	return analyze(m, specs), nil
}

// snapshot versioning:
//
//	v1: no per-task release columns; on restore every task's release is taken
//	    to be the snapshot's current time (the original submission time).
//	v2: explicit release column plus machine count and checksum.
//
// Both versions end with a checksum line and an END marker; truncated text
// fails verification and leaves state untouched. Unknown higher versions are
// rejected.
const (
	snapshotV1 = 1
	snapshotV2 = 2
)

func checksumText(version int, body string) string {
	h := sha256.Sum256([]byte(fmt.Sprintf("v%d\n%s", version, body)))
	return hex.EncodeToString(h[:])
}

// Snapshot returns a versioned, checksummed text snapshot of the scheduler.
// Layout:
//
//	version=<v>\n
//	<body, every line terminated by \n>
//	sha256=<hex>\n
//	END\n
//
// The checksum covers "v<version>\n<body>".
func (s *Scheduler) Snapshot() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var body strings.Builder
	fmt.Fprintf(&body, "machines=%d\n", s.m)
	fmt.Fprintf(&body, "time=%d\n", s.now)
	jobs := make([]job, 0, len(s.active))
	for _, j := range s.active {
		jobs = append(jobs, *j)
	}
	for _, j := range sortedJobs(jobs) {
		fmt.Fprintf(&body, "task id=%s release=%d work=%d deadline=%d\n",
			j.id, j.release, j.work, j.deadline)
	}
	completed := make([]string, 0, len(s.completed))
	for id := range s.completed {
		completed = append(completed, id)
	}
	sort.Strings(completed)
	for _, id := range completed {
		fmt.Fprintf(&body, "done id=%s at=%d\n", id, s.completed[id])
	}
	bodyText := body.String()
	var out strings.Builder
	fmt.Fprintf(&out, "version=%d\n", snapshotV2)
	out.WriteString(bodyText)
	fmt.Fprintf(&out, "sha256=%s\n", checksumText(snapshotV2, bodyText))
	out.WriteString("END\n")
	return out.String()
}

// Restore atomically replaces scheduler state from a Snapshot-produced text.
// A higher or unknown version, a failed checksum, truncation or any malformed
// line is rejected and leaves the current state unchanged.
func (s *Scheduler) Restore(text string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	lines := strings.Split(strings.TrimSuffix(text, "\n"), "\n")
	if len(lines) < 3 {
		return fmt.Errorf("%w: snapshot truncated", ErrInvalidArgument)
	}
	if lines[len(lines)-1] != "END" {
		return fmt.Errorf("%w: snapshot truncated (missing END marker)", ErrInvalidArgument)
	}
	var version int
	if _, err := fmt.Sscanf(lines[0], "version=%d", &version); err != nil {
		return fmt.Errorf("%w: malformed version header", ErrInvalidArgument)
	}
	if version > snapshotV2 {
		return fmt.Errorf("%w: unsupported snapshot version %d (highest supported %d)",
			ErrInvalidArgument, version, snapshotV2)
	}
	if version != snapshotV1 && version != snapshotV2 {
		return fmt.Errorf("%w: unknown snapshot version %d", ErrInvalidArgument, version)
	}
	checksumLine := lines[len(lines)-2]
	var gotSum string
	if _, err := fmt.Sscanf(checksumLine, "sha256=%s", &gotSum); err != nil {
		return fmt.Errorf("%w: malformed checksum", ErrInvalidArgument)
	}
	body := strings.Join(lines[1:len(lines)-2], "\n") + "\n"
	if checksumText(version, body) != gotSum {
		return fmt.Errorf("%w: snapshot checksum mismatch (truncated or corrupted)", ErrInvalidArgument)
	}

	pending := map[string]*job{}
	pendingDone := map[string]int64{}
	var newNow, newM int64
	newM = s.m

	bodyLines := strings.Split(strings.TrimSuffix(body, "\n"), "\n")
	for _, line := range bodyLines {
		switch {
		case strings.HasPrefix(line, "machines="):
			if version != snapshotV2 {
				return fmt.Errorf("%w: machines line unsupported in v%d snapshot", ErrInvalidArgument, version)
			}
			if _, err := fmt.Sscanf(line, "machines=%d", &newM); err != nil {
				return fmt.Errorf("%w: malformed machines line", ErrInvalidArgument)
			}
			if newM != s.m {
				return fmt.Errorf("%w: snapshot machine count %d differs from scheduler %d",
					ErrInvalidArgument, newM, s.m)
			}
		case strings.HasPrefix(line, "time="):
			if _, err := fmt.Sscanf(line, "time=%d", &newNow); err != nil {
				return fmt.Errorf("%w: malformed time line", ErrInvalidArgument)
			}
		case strings.HasPrefix(line, "task "):
			var id string
			var work, dl int64
			if version == snapshotV2 {
				var release int64
				if _, err := fmt.Sscanf(line, "task id=%s release=%d work=%d deadline=%d", &id, &release, &work, &dl); err != nil {
					return fmt.Errorf("%w: malformed task line: %q", ErrInvalidArgument, line)
				}
				if !validID(id) {
					return fmt.Errorf("%w: malformed task id", ErrInvalidArgument)
				}
				if _, dup := pending[id]; dup {
					return fmt.Errorf("%w: duplicate task id %q in snapshot", ErrInvalidArgument, id)
				}
				pending[id] = &job{id: id, release: release, work: work, deadline: dl}
			} else {
				// v1 carries no release time; it defaults to snapshot time.
				if _, err := fmt.Sscanf(line, "task id=%s work=%d deadline=%d", &id, &work, &dl); err != nil {
					return fmt.Errorf("%w: malformed v1 task line: %q", ErrInvalidArgument, line)
				}
				if !validID(id) {
					return fmt.Errorf("%w: malformed task id", ErrInvalidArgument)
				}
				if _, dup := pending[id]; dup {
					return fmt.Errorf("%w: duplicate task id %q in snapshot", ErrInvalidArgument, id)
				}
				pending[id] = &job{id: id, release: newNow, work: work, deadline: dl}
			}
		case strings.HasPrefix(line, "done "):
			var id string
			var at int64
			if _, err := fmt.Sscanf(line, "done id=%s at=%d", &id, &at); err != nil {
				return fmt.Errorf("%w: malformed done line: %q", ErrInvalidArgument, line)
			}
			if !validID(id) {
				return fmt.Errorf("%w: malformed task id", ErrInvalidArgument)
			}
			if _, dup := pendingDone[id]; dup {
				return fmt.Errorf("%w: duplicate completed id %q in snapshot", ErrInvalidArgument, id)
			}
			pendingDone[id] = at
		default:
			return fmt.Errorf("%w: malformed snapshot line: %q", ErrInvalidArgument, line)
		}
	}
	if len(pending) > MaxTasks {
		return fmt.Errorf("%w: snapshot exceeds task limit", ErrLimitExceeded)
	}
	// Commit only after the entire snapshot has parsed and verified.
	s.now = newNow
	s.active = pending
	s.completed = pendingDone
	s.appendLog(LogEntry{Time: s.now, Event: "restored", Fields: map[string]int64{
		"version": int64(version), "active": int64(len(pending)), "completed": int64(len(pendingDone)),
	}})
	return nil
}
