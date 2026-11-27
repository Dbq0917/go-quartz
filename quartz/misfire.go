package quartz

import (
	"fmt"
	"sync"
	"time"
)

// MisfirePolicy defines how the scheduler handles a job whose scheduled
// execution time has passed without being executed. A misfire happens when
// the scheduler is down or unable to keep up, e.g. during a machine
// restart or while all worker threads are busy.
//
// The policy is declared per job through [JobDetailOptions] and is only
// consulted once a scheduled run is older than the configured
// OutdatedThreshold.
type MisfirePolicy int

const (
	// MisfirePolicySkip does not attempt to recover the missed execution.
	// A misfire event is emitted to the configured MisfiredChan, when one
	// is set, and the trigger is advanced from the current time to its
	// next scheduled fire time. This is the default policy and preserves
	// the historical scheduler behavior.
	MisfirePolicySkip MisfirePolicy = iota

	// MisfirePolicyFireNow schedules a single recovery execution as soon
	// as the misfire recovery queue can dispatch it. Consecutive missed
	// runs are not replayed one by one: exactly one recovery execution
	// is produced per misfire, and the trigger is then advanced from the
	// original scheduled time so that the job keeps its original phase.
	// Recovery executions are paced by the scheduler's
	// MisfireRecoveryInterval to avoid overwhelming downstream systems
	// when many jobs misfire at the same time.
	MisfirePolicyFireNow

	// MisfirePolicyMerge collapses every missed run into a single
	// recovery execution. The recovery run is dispatched through the
	// paced misfire recovery queue, after which the trigger is advanced
	// from the current time, so the schedule restarts from the next
	// future fire time rather than catching up on every missed tick.
	MisfirePolicyMerge
)

// String returns the string representation of the MisfirePolicy.
func (p MisfirePolicy) String() string {
	switch p {
	case MisfirePolicySkip:
		return "MisfirePolicySkip"
	case MisfirePolicyFireNow:
		return "MisfirePolicyFireNow"
	case MisfirePolicyMerge:
		return "MisfirePolicyMerge"
	default:
		return fmt.Sprintf("MisfirePolicy(%d)", int(p))
	}
}

// misfiredJob is a job execution queued for paced recovery after a misfire.
// The runTime field carries the original scheduled time so that, when job
// metadata is enabled, the recovered execution can be distinguished from a
// regular run.
type misfiredJob struct {
	jobDetail *JobDetail
	runTime   int64
}

// misfiredJobQueue buffers recovery executions produced by the scheduler
// main loop. The buffer absorbs a burst of misfires, such as the thousands
// of jobs that become due while the machine is down, without ever blocking
// the main loop. The recovery loop drains the queue at a fixed pace to
// spread the load over time.
type misfiredJobQueue struct {
	mtx     sync.Mutex
	entries []misfiredJob
	notify  chan struct{}
	// pending is true while a notification is already buffered on notify,
	// which lets enqueue coalesce repeated signals without ever losing a
	// wake-up for entries that arrive after a drain starts.
	pending bool
}

const misfiredJobQueueCapacity = 4096

func newMisfiredJobQueue() *misfiredJobQueue {
	return &misfiredJobQueue{
		entries: make([]misfiredJob, 0, misfiredJobQueueCapacity),
		notify:  make(chan struct{}, 1),
	}
}

// enqueue appends a recovery execution and wakes up the recovery loop.
// The notify channel has a capacity of one and the pending flag ensures at
// most one signal is ever in flight, so an enqueue never blocks no matter
// how many jobs misfire simultaneously.
func (q *misfiredJobQueue) enqueue(entry misfiredJob) {
	q.mtx.Lock()
	q.entries = append(q.entries, entry)
	signal := !q.pending
	q.pending = true
	q.mtx.Unlock()

	if signal {
		q.notify <- struct{}{}
	}
}

// dequeue removes and returns the next recovery execution. It returns
// false when the queue is empty.
func (q *misfiredJobQueue) dequeue() (misfiredJob, bool) {
	q.mtx.Lock()
	defer q.mtx.Unlock()
	if len(q.entries) == 0 {
		q.pending = false
		return misfiredJob{}, false
	}
	entry := q.entries[0]
	q.entries = q.entries[1:]
	return entry, true
}

// size returns the number of buffered recovery executions.
func (q *misfiredJobQueue) size() int {
	q.mtx.Lock()
	defer q.mtx.Unlock()
	return len(q.entries)
}

// handleMisfire emits the misfire notification, applies the job's declared
// policy and returns the next run time along with whether a recovery
// execution should be dispatched.
//
// The trigger is always advanced from a point in the past: either the
// original scheduled time to preserve the trigger phase, or the current
// time to rebase the schedule. Advancing from the current time alone would
// permanently skip every missed tick, since triggers only know how to
// compute the fire time following the one passed in as a reference.
func (sched *StdScheduler) handleMisfire(
	job ScheduledJob,
) (nextRunTime int64, recover bool, err error) {
	sched.emitMisfiredEvent(job)

	originalRunTime := job.NextRunTime()
	policy := job.JobDetail().opts.MisfirePolicy
	sched.logger.Info("Job is outdated",
		"key", job.JobDetail().jobKey.String(),
		"duration", time.Duration(NowNano()-originalRunTime),
		"policy", policy.String())

	switch policy {
	case MisfirePolicyFireNow:
		// Keep the original schedule phase by walking the trigger forward
		// from the missed fire time until it points into the future.
		nextRunTime, err = sched.advanceTrigger(job.Trigger(), originalRunTime)
		if err != nil {
			return 0, false, err
		}
		return nextRunTime, true, nil

	case MisfirePolicyMerge:
		// Merge all missed ticks into one run and rebase the schedule on
		// the next fire time following the current time.
		nextRunTime, err = sched.advanceTrigger(job.Trigger(), NowNano())
		if err != nil {
			return 0, false, err
		}
		return nextRunTime, true, nil

	case MisfirePolicySkip:
		nextRunTime, err = job.Trigger().NextFireTime(NowNano())
		if err != nil {
			return 0, false, err
		}
		return nextRunTime, false, nil

	default:
		sched.logger.Warn("Unknown misfire policy, skipping recovery",
			"key", job.JobDetail().jobKey.String(), "policy", policy)
		nextRunTime, err = job.Trigger().NextFireTime(NowNano())
		if err != nil {
			return 0, false, err
		}
		return nextRunTime, false, nil
	}
}

// emitMisfiredEvent delivers the misfired scheduled job to the configured
// listener channel. Sending is best effort: when no channel is configured
// or its buffer is full, the event is dropped without blocking the
// scheduler, matching the historical notification semantics.
func (sched *StdScheduler) emitMisfiredEvent(job ScheduledJob) {
	if sched.opts.MisfiredChan == nil {
		return
	}
	select {
	case sched.opts.MisfiredChan <- job:
	default:
	}
}

// advanceTrigger repeatedly computes the next fire time starting from the
// given reference time until the result is strictly in the future. It
// guarantees progress for well-behaved triggers and returns an error if a
// trigger fails to advance, e.g. because it has expired.
func (sched *StdScheduler) advanceTrigger(trigger Trigger, from int64) (int64, error) {
	const maxIterations = 1_000_000

	now := NowNano()
	next := from
	var err error
	for i := 0; i < maxIterations; i++ {
		next, err = trigger.NextFireTime(next)
		if err != nil {
			return 0, err
		}
		if next > now {
			return next, nil
		}
	}

	return 0, fmt.Errorf("%w: trigger failed to advance after %d iterations",
		ErrIllegalState, maxIterations)
}
