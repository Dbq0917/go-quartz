package quartz

import "sync"

// JobExecutionStats contains cumulative execution statistics for a job.
// All counters are monotonic for the lifetime of the scheduler.
type JobExecutionStats struct {
	// Started is the number of times the job execution was started.
	Started uint64

	// Completed is the number of executions that returned without an error.
	Completed uint64

	// Failed is the number of executions that returned an error or panicked.
	Failed uint64

	// TimedOut is the number of executions that exceeded their configured
	// execution timeout.
	TimedOut uint64

	// Abandoned is the number of executions the scheduler stopped waiting for
	// after their context was canceled, for example when a job ignored context
	// cancellation and the shutdown grace period expired.
	Abandoned uint64
}

type counts struct {
	started   uint64
	completed uint64
	failed    uint64
	timedOut  uint64
	abandoned uint64
}

type statsRegistry struct {
	mtx   sync.Mutex
	byKey map[string]*counts
}

func newStatsRegistry() *statsRegistry {
	return &statsRegistry{
		byKey: make(map[string]*counts),
	}
}

func (r *statsRegistry) get(jobKey *JobKey) *counts {
	key := jobKey.String()
	c, ok := r.byKey[key]
	if !ok {
		c = &counts{}
		r.byKey[key] = c
	}
	return c
}

func (r *statsRegistry) start(jobKey *JobKey) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.get(jobKey).started++
}

func (r *statsRegistry) complete(jobKey *JobKey) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.get(jobKey).completed++
}

func (r *statsRegistry) fail(jobKey *JobKey) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.get(jobKey).failed++
}

func (r *statsRegistry) timeout(jobKey *JobKey) {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	r.get(jobKey).timedOut++
}

func (r *statsRegistry) abandon(jobKey *JobKey) uint64 {
	r.mtx.Lock()
	defer r.mtx.Unlock()
	c := r.get(jobKey)
	c.abandoned++
	return c.abandoned
}

// GetJobExecutionStats returns cumulative execution statistics for the
// specified job. The second return value is false if the job has no execution
// history in this scheduler.
func (sched *StdScheduler) GetJobExecutionStats(jobKey *JobKey) (JobExecutionStats, bool) {
	if jobKey == nil {
		return JobExecutionStats{}, false
	}

	sched.stats.mtx.Lock()
	defer sched.stats.mtx.Unlock()
	c, ok := sched.stats.byKey[jobKey.String()]
	if !ok {
		return JobExecutionStats{}, false
	}
	return JobExecutionStats{
		Started:   c.started,
		Completed: c.completed,
		Failed:    c.failed,
		TimedOut:  c.timedOut,
		Abandoned: c.abandoned,
	}, true
}
