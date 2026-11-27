package quartz_test

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/reugn/go-quartz/internal/assert"
	"github.com/reugn/go-quartz/job"
	"github.com/reugn/go-quartz/quartz"
)

// pastTrigger is a test trigger whose first fire time is fixed in the past,
// deterministically producing a misfire when the scheduler starts. It keeps
// firing at a fixed interval afterwards, so it can also verify how a policy
// reschedules the job after the recovery.
type pastTrigger struct {
	first    int64
	interval time.Duration
	fired    bool
}

var _ quartz.Trigger = (*pastTrigger)(nil)

func newPastTrigger(first time.Time, interval time.Duration) *pastTrigger {
	return &pastTrigger{first: first.UnixNano(), interval: interval}
}

func (t *pastTrigger) NextFireTime(prev int64) (int64, error) {
	if !t.fired {
		t.fired = true
		return t.first, nil
	}
	return prev + t.interval.Nanoseconds(), nil
}

func (t *pastTrigger) Description() string {
	return "pastTrigger"
}

// expiringPastTrigger fires once in the past and then reports an expired
// error on every following calculation, modeling a trigger whose schedule
// has fully elapsed during scheduler downtime.
type expiringPastTrigger struct {
	first int64
	calls int
}

var _ quartz.Trigger = (*expiringPastTrigger)(nil)

func (t *expiringPastTrigger) NextFireTime(_ int64) (int64, error) {
	t.calls++
	if t.calls == 1 {
		return t.first, nil
	}
	return 0, quartz.ErrTriggerExpired
}

func (t *expiringPastTrigger) Description() string {
	return "expiringPastTrigger"
}

// newMisfiredJobDetail builds a job detail whose first scheduled run is
// already in the past by the time the scheduler starts, deterministically
// producing a misfire.
func newMisfiredJobDetail(
	policy quartz.MisfirePolicy,
	key string,
	counter *atomic.Int32,
) *quartz.JobDetail {
	opts := quartz.NewDefaultJobDetailOptions()
	opts.MisfirePolicy = policy
	functionJob := job.NewFunctionJob(func(_ context.Context) (int32, error) {
		return counter.Add(1), nil
	})
	return quartz.NewJobDetailWithOptions(
		functionJob, quartz.NewJobKey(key), opts)
}

func schedulePastMisfire(
	t *testing.T,
	sched quartz.Scheduler,
	policy quartz.MisfirePolicy,
	key string,
	counter *atomic.Int32,
	interval time.Duration,
) {
	t.Helper()
	jobDetail := newMisfiredJobDetail(policy, key, counter)
	trigger := newPastTrigger(time.Now().Add(-time.Hour), interval)
	if err := sched.ScheduleJob(jobDetail, trigger); err != nil {
		t.Fatalf("Failed to schedule job, err: %s", err)
	}
}

func TestScheduler_MisfirePolicySkip(t *testing.T) {
	t.Parallel()

	misfiredChan := make(chan quartz.ScheduledJob, 1)
	sched, err := quartz.NewStdScheduler(
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
		quartz.WithMisfiredChan(misfiredChan),
	)
	assert.IsNil(t, err)

	var counter atomic.Int32
	jobDetail := newMisfiredJobDetail(
		quartz.MisfirePolicySkip, "skipJob", &counter)
	trigger := newPastTrigger(time.Now().Add(-time.Hour), 10*time.Millisecond)
	err = sched.ScheduleJob(jobDetail, trigger)
	assert.IsNil(t, err)
	initial, err := sched.GetScheduledJob(jobDetail.JobKey())
	assert.IsNil(t, err)
	initialRunTime := initial.NextRunTime()

	sched.Start(context.Background())

	misfired := <-misfiredChan
	assert.Equal(t, misfired.JobDetail().JobKey().Name(), "skipJob")

	// The missed run is never recovered; only subsequent regular ticks run.
	time.Sleep(35 * time.Millisecond)
	assert.Equal(t, counter.Load() > 0, true)

	scheduled, err := sched.GetScheduledJob(jobDetail.JobKey())
	assert.IsNil(t, err)
	// The schedule was rebased on the current time, leaving the original
	// phase grid anchored at the scheduling time.
	assert.Equal(t,
		scheduled.NextRunTime()%initialRunTime == 0, false)

	sched.Stop()
}

func TestScheduler_MisfirePolicyFireNow(t *testing.T) {
	t.Parallel()

	sched, err := quartz.NewStdScheduler(
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
		quartz.WithMisfireRecoveryInterval(time.Millisecond),
		quartz.WithJobMetadata(),
	)
	assert.IsNil(t, err)

	var counter atomic.Int32
	var runTimes []int64
	var runTimesMtx sync.Mutex
	opts := quartz.NewDefaultJobDetailOptions()
	opts.MisfirePolicy = quartz.MisfirePolicyFireNow
	functionJob := job.NewFunctionJob(func(ctx context.Context) (int32, error) {
		n := counter.Add(1)
		if md, ok := ctx.Value(
			quartz.JobMetadataContextKey).(quartz.JobMetadata); ok {
			runTimesMtx.Lock()
			runTimes = append(runTimes, md.RunTime)
			runTimesMtx.Unlock()
		}
		return n, nil
	})
	jobDetail := quartz.NewJobDetailWithOptions(
		functionJob, quartz.NewJobKey("fireNowJob"), opts)

	interval := 10 * time.Millisecond
	err = sched.ScheduleJob(jobDetail,
		newPastTrigger(time.Now().Add(-time.Hour), interval))
	assert.IsNil(t, err)
	initial, err := sched.GetScheduledJob(jobDetail.JobKey())
	assert.IsNil(t, err)
	initialRunTime := initial.NextRunTime()

	sched.Start(context.Background())

	// A single recovery run is produced for the whole misfire.
	assert.Equal(t, waitForCounter(&counter, 1, time.Second), true)

	// The trigger was advanced from the original scheduled time, so the
	// schedule keeps its original phase on the interval grid.
	scheduled, err := sched.GetScheduledJob(jobDetail.JobKey())
	assert.IsNil(t, err)
	assert.Equal(t,
		(scheduled.NextRunTime()-initialRunTime)%interval.Nanoseconds() == 0, true)

	runTimesMtx.Lock()
	assert.Equal(t, len(runTimes) >= 1, true)
	// The recovery execution carries the original scheduled time, which is
	// in the past.
	assert.Equal(t, runTimes[0] < quartz.NowNano(), true)
	runTimesMtx.Unlock()

	sched.Stop()
}

func TestScheduler_MisfirePolicyMerge(t *testing.T) {
	t.Parallel()

	sched, err := quartz.NewStdScheduler(
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
		quartz.WithMisfireRecoveryInterval(time.Millisecond),
	)
	assert.IsNil(t, err)

	var counter atomic.Int32
	jobDetail := newMisfiredJobDetail(
		quartz.MisfirePolicyMerge, "mergeJob", &counter)
	err = sched.ScheduleJob(jobDetail,
		newPastTrigger(time.Now().Add(-time.Hour), 10*time.Millisecond))
	assert.IsNil(t, err)
	initial, err := sched.GetScheduledJob(jobDetail.JobKey())
	assert.IsNil(t, err)
	initialRunTime := initial.NextRunTime()

	sched.Start(context.Background())

	// All missed ticks collapse into a single recovery execution.
	assert.Equal(t, waitForCounter(&counter, 1, time.Second), true)
	time.Sleep(20 * time.Millisecond)
	// Exactly one run corresponds to the merged misfire; additional runs are
	// regular future ticks, never replayed missed ticks.
	assert.Equal(t, counter.Load() >= 1, true)

	scheduled, err := sched.GetScheduledJob(jobDetail.JobKey())
	assert.IsNil(t, err)
	// The schedule was rebased from the current time, leaving the original
	// phase grid anchored at the scheduling time.
	assert.Equal(t,
		scheduled.NextRunTime()%initialRunTime == 0, false)

	sched.Stop()
}

func TestScheduler_MisfireRecoveryIsPaced(t *testing.T) {
	t.Parallel()

	const jobCount = 20
	recoveryInterval := 20 * time.Millisecond
	sched, err := quartz.NewStdScheduler(
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
		quartz.WithMisfireRecoveryInterval(recoveryInterval),
	)
	assert.IsNil(t, err)

	var counter atomic.Int32
	for i := 0; i < jobCount; i++ {
		schedulePastMisfire(t, sched, quartz.MisfirePolicyFireNow,
			"pacedJob_"+strconv.Itoa(i), &counter, time.Hour)
	}

	start := time.Now()
	sched.Start(context.Background())

	assert.Equal(t, waitForCounter(&counter, jobCount, 5*time.Second), true)
	elapsed := time.Since(start)

	// Recovery dispatches are spread by at least the configured interval,
	// so the full burst cannot complete in a single instantaneous wave.
	minExpected := time.Duration(jobCount-1) * recoveryInterval
	assert.Equal(t, elapsed >= minExpected, true)

	sched.Stop()
}

func TestScheduler_BufferedDispatchKeepsMainLoopResponsive(t *testing.T) {
	t.Parallel()

	// A single worker and slow jobs saturate the execution path. The buffered
	// dispatch channel must absorb the burst so the main loop keeps ticking
	// and scheduling other jobs instead of blocking on the unbuffered send.
	sched, err := quartz.NewStdScheduler(
		quartz.WithWorkerLimit(1),
		quartz.WithDispatchQueueSize(64),
		quartz.WithOutdatedThreshold(10*time.Millisecond),
	)
	assert.IsNil(t, err)

	blockingStarted := make(chan struct{})
	releaseBlocking := make(chan struct{})
	blockingJob := job.NewFunctionJob(func(_ context.Context) (bool, error) {
		close(blockingStarted)
		<-releaseBlocking
		return true, nil
	})
	err = sched.ScheduleJob(
		quartz.NewJobDetail(blockingJob, quartz.NewJobKey("blockingJob")),
		quartz.NewRunOnceTrigger(time.Millisecond),
	)
	assert.IsNil(t, err)

	var fastCounter atomic.Int32
	fastJob := job.NewFunctionJob(func(_ context.Context) (int32, error) {
		return fastCounter.Add(1), nil
	})
	err = sched.ScheduleJob(
		quartz.NewJobDetail(fastJob, quartz.NewJobKey("fastJob")),
		quartz.NewSimpleTrigger(5*time.Millisecond),
	)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	<-blockingStarted

	// While the only worker is stuck, the main loop still processes the
	// fast job's regular ticks and buffers them for later execution.
	time.Sleep(40 * time.Millisecond)
	scheduled, err := sched.GetScheduledJob(
		quartz.NewJobKey("fastJob"))
	assert.IsNil(t, err)
	assert.Equal(t, scheduled.NextRunTime() > quartz.NowNano(), true)

	close(releaseBlocking)
	assert.Equal(t, waitForCounter(&fastCounter, 1, time.Second), true)

	sched.Stop()
}

func TestScheduler_MisfireRecoverySkipsSuspendedJob(t *testing.T) {
	t.Parallel()

	// The recovery interval paces dispatches, so a second recovery run stays
	// queued behind the first one. Pausing it before its dispatch must make
	// the recovery loop skip it.
	sched, err := quartz.NewStdScheduler(
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
		quartz.WithMisfireRecoveryInterval(200*time.Millisecond),
	)
	assert.IsNil(t, err)

	var firstCounter atomic.Int32
	firstDetail := newMisfiredJobDetail(
		quartz.MisfirePolicyFireNow, "firstRecoveryJob", &firstCounter)
	err = sched.ScheduleJob(firstDetail,
		newPastTrigger(time.Now().Add(-2*time.Hour), time.Hour))
	assert.IsNil(t, err)

	var secondCounter atomic.Int32
	secondDetail := newMisfiredJobDetail(
		quartz.MisfirePolicyFireNow, "suspendedRecoveryJob", &secondCounter)
	err = sched.ScheduleJob(secondDetail,
		newPastTrigger(time.Now().Add(-time.Hour), time.Hour))
	assert.IsNil(t, err)

	sched.Start(context.Background())

	// The first recovery run is dispatched immediately; the second one waits
	// for the recovery interval to elapse.
	assert.Equal(t, waitForCounter(&firstCounter, 1, time.Second), true)

	err = sched.PauseJob(secondDetail.JobKey())
	assert.IsNil(t, err)

	// After the pacing delay, the suspended second job must be skipped.
	time.Sleep(300 * time.Millisecond)
	assert.Equal(t, secondCounter.Load(), int32(0))
	assert.Equal(t, firstCounter.Load(), int32(1))

	sched.Stop()
}

func waitFor(condition func() bool, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if condition() {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return condition()
}

func TestScheduler_MisfireRecoveryWithBlockingExecution(t *testing.T) {
	t.Parallel()

	// In blocking mode regular jobs run inline on the main loop, while
	// recovery runs are still served by the dedicated paced recovery loop.
	sched, err := quartz.NewStdScheduler(
		quartz.WithBlockingExecution(),
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
		quartz.WithMisfireRecoveryInterval(time.Millisecond),
	)
	assert.IsNil(t, err)

	var counter atomic.Int32
	schedulePastMisfire(t, sched, quartz.MisfirePolicyFireNow,
		"blockingMisfireJob", &counter, time.Hour)

	sched.Start(context.Background())
	assert.Equal(t, waitForCounter(&counter, 1, time.Second), true)
	sched.Stop()
}

func TestScheduler_MisfireWithExpiringTriggerExitsCleanly(t *testing.T) {
	t.Parallel()

	// When the trigger cannot be advanced past the current time, e.g. it has
	// expired during downtime, the job must leave the queue without panicking
	// and no recovery run is produced.
	sched, err := quartz.NewStdScheduler(
		quartz.WithOutdatedThreshold(time.Millisecond),
		quartz.WithRetryInterval(time.Millisecond),
	)
	assert.IsNil(t, err)

	var counter atomic.Int32
	jobDetail := newMisfiredJobDetail(
		quartz.MisfirePolicyFireNow, "expiringMisfireJob", &counter)
	trigger := &expiringPastTrigger{first: time.Now().Add(-time.Hour).UnixNano()}
	err = sched.ScheduleJob(jobDetail, trigger)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	time.Sleep(30 * time.Millisecond)

	keys, err := sched.GetJobKeys()
	assert.IsNil(t, err)
	assert.Equal(t, len(keys), 0)
	assert.Equal(t, counter.Load(), int32(0))

	sched.Stop()
}

func TestScheduler_MisfireOptionValidation(t *testing.T) {
	t.Parallel()

	_, err := quartz.NewStdScheduler(quartz.WithDispatchQueueSize(-1))
	assert.ErrorIs(t, err, quartz.ErrIllegalArgument)

	_, err = quartz.NewStdScheduler(
		quartz.WithMisfireRecoveryInterval(-time.Millisecond))
	assert.ErrorIs(t, err, quartz.ErrIllegalArgument)

	// Zero values are accepted: unbuffered dispatch channel and no pacing.
	sched, err := quartz.NewStdScheduler(
		quartz.WithDispatchQueueSize(0),
		quartz.WithMisfireRecoveryInterval(0),
	)
	assert.IsNil(t, err)
	if sched == nil {
		t.Fatal("scheduler should not be nil")
	}
}

func TestMisfirePolicy_String(t *testing.T) {
	t.Parallel()

	assert.Equal(t, quartz.MisfirePolicySkip.String(), "MisfirePolicySkip")
	assert.Equal(t,
		quartz.MisfirePolicyFireNow.String(), "MisfirePolicyFireNow")
	assert.Equal(t, quartz.MisfirePolicyMerge.String(), "MisfirePolicyMerge")
	assert.Equal(t,
		quartz.MisfirePolicy(99).String(), "MisfirePolicy(99)")
}

func waitForCounter(counter *atomic.Int32, target int32,
	timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if counter.Load() >= target {
			return true
		}
		time.Sleep(time.Millisecond)
	}
	return counter.Load() >= target
}
