// Package scheduler implements an online preemptive batch scheduler for
// identical parallel machines with release times, workloads and absolute
// deadlines.
//
// Time is discrete: every workload unit occupies one machine for one unit
// slot [t, t+1). Tasks may be preempted and migrated between machines, but a
// task can run on at most one machine in any single slot. The scheduler never
// reads the system clock; time advances only through Advance.
package scheduler

import "errors"

// Limits enforced by the implementation. Exceeding any limit returns
// ErrLimitExceeded without changing state. The limits are deliberately
// conservative; see docs/design.md for the complexity reasoning.
const (
	// MaxTasks is the maximum number of simultaneously admitted (active)
	// tasks, and the maximum batch size accepted by Analyze.
	MaxTasks = 64
	// MaxMachines is the maximum number of machines m.
	MaxMachines = 32
	// MaxHorizon is the maximum scheduling window in unit slots that the
	// unit-slot flow network will build. A larger window is rejected with
	// ErrLimitExceeded rather than allocating an unbounded graph.
	MaxHorizon = 4096
	// maxLogEntries is the size of the in-memory decision log ring buffer.
	maxLogEntries = 512
)

// RejectReason classifies why an Admit call refused a task.
type RejectReason string

const (
	// RejectSingleTask means the task cannot meet its own deadline even
	// with a dedicated machine: work > deadline - effective release.
	RejectSingleTask RejectReason = "single-task-infeasible"
	// RejectInterval means the combined remaining workload violates an
	// exact interval-demand condition.
	RejectInterval RejectReason = "interval-demand"
)

// Parameter and limit errors. Admission rejections are not errors; they are
// reported through AdmitResult so that callers can distinguish a refused task
// from a malformed call.
var (
	// ErrInvalidArgument is returned for malformed input (non-positive
	// workload, deadline not after release, duplicate or invalid id,
	// Advance backwards, Restore of an unknown task id, ...).
	ErrInvalidArgument = errors.New("scheduler: invalid argument")
	// ErrUnknownTask is returned by Cancel for an id that is not currently
	// admitted. Rejected, canceled and completed tasks are not queryable.
	ErrUnknownTask = errors.New("scheduler: unknown task id")
	// ErrLimitExceeded is returned when MaxTasks or MaxMachines would be
	// exceeded.
	ErrLimitExceeded = errors.New("scheduler: configured limit exceeded")
)

// TaskSpec is a task as submitted by the caller.
type TaskSpec struct {
	// ID is the caller-provided identifier. It must be non-empty, must not
	// contain control characters and must be unique among active tasks.
	ID string
	// Release is the earliest time at which the task may run.
	Release int64
	// Work is the required workload in integer machine-time units.
	Work int64
	// Deadline is the absolute completion deadline.
	Deadline int64
}

// TaskState is an externally visible snapshot of an admitted task.
type TaskState struct {
	ID       string
	Release  int64
	Work     int64 // remaining workload
	Deadline int64
}

// Violation describes an interval [From, To) whose demand exceeds its
// capacity: the summed workload of tasks released no earlier than From and
// due no later than To is Demand, while the machines provide Capacity.
type Violation struct {
	From     int64
	To       int64
	Demand   int64
	Capacity int64
	TaskIDs  []string
}

// LateTask records the completion of a task that missed its deadline during
// EDF simulation.
type LateTask struct {
	ID       string
	Complete int64
	Deadline int64
	Lateness int64
}

// Decision is the set of tasks run during one unit slot [Time, Time+1).
type Decision struct {
	Time int64
	// Run holds task ids ordered by (deadline, release, id).
	Run []string
}

// Analysis is the result of an exact feasibility analysis plus an EDF
// simulation of one batch of tasks.
type Analysis struct {
	// Feasible reports whether ANY schedule exists that completes every
	// task by its deadline. The verdict is exact (equivalent to a max-flow
	// verdict), not a sufficient condition.
	Feasible bool
	// Violation is nil when Feasible is true. Otherwise it carries the
	// first violating interval [From, To), its demand and capacity.
	Violation *Violation
	// Decisions is the per-slot choice of the global EDF simulation.
	Decisions []Decision
	// Completions maps every task id to its EDF completion time.
	Completions map[string]int64
	// Late lists the tasks that miss their deadline under EDF, ordered by
	// completion time then id.
	Late []LateTask
}

// AdmitResult is the outcome of Scheduler.Admit.
type AdmitResult struct {
	// Accepted is true exactly when the task was admitted.
	Accepted bool
	// Reason is empty on acceptance; otherwise RejectSingleTask or
	// RejectInterval.
	Reason RejectReason
	// Violation carries the interval demand when Reason is RejectInterval.
	Violation *Violation
	// EffectiveRelease is the release time actually used: max(spec.Release,
	// current time).
	EffectiveRelease int64
	// ReleaseAdjusted reports whether the release time was moved forward to
	// the current time.
	ReleaseAdjusted bool
}
