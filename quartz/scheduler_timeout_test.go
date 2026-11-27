package quartz_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/reugn/go-quartz/internal/assert"
	"github.com/reugn/go-quartz/job"
	"github.com/reugn/go-quartz/quartz"
)

func TestScheduler_ExecutionTimeoutCancelsContext(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	returned := make(chan error, 1)
	timeoutJob := job.NewFunctionJob(func(ctx context.Context) (bool, error) {
		if _, ok := ctx.Deadline(); !ok {
			return false, errors.New("job context has no deadline")
		}
		close(started)
		<-ctx.Done()
		returned <- ctx.Err()
		return false, ctx.Err()
	})

	sched, err := quartz.NewStdScheduler()
	assert.IsNil(t, err)

	opts := quartz.NewDefaultJobDetailOptions()
	opts.ExecutionTimeout = 20 * time.Millisecond
	jobKey := quartz.NewJobKey("timeoutJob")
	err = sched.ScheduleJob(
		quartz.NewJobDetailWithOptions(timeoutJob, jobKey, opts),
		quartz.NewRunOnceTrigger(time.Millisecond),
	)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	defer sched.Stop()

	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("job did not start")
	}

	select {
	case err := <-returned:
		assert.ErrorIs(t, err, context.DeadlineExceeded)
	case <-time.After(time.Second):
		t.Fatal("job context was not canceled at the execution timeout")
	}
}

func TestScheduler_ExecutionTimeoutDoesNotBlockScheduler(t *testing.T) {
	t.Parallel()

	stuckStarted := make(chan struct{})
	releaseStuck := make(chan struct{})
	defer close(releaseStuck)

	stuckJob := job.NewFunctionJob(func(_ context.Context) (bool, error) {
		close(stuckStarted)
		<-releaseStuck
		return true, nil
	})
	fastDone := make(chan struct{})
	fastJob := job.NewFunctionJob(func(_ context.Context) (bool, error) {
		close(fastDone)
		return true, nil
	})

	sched, err := quartz.NewStdScheduler(quartz.WithBlockingExecution())
	assert.IsNil(t, err)

	opts := quartz.NewDefaultJobDetailOptions()
	opts.ExecutionTimeout = 20 * time.Millisecond
	stuckKey := quartz.NewJobKey("stuckJob")
	err = sched.ScheduleJob(
		quartz.NewJobDetailWithOptions(stuckJob, stuckKey, opts),
		quartz.NewRunOnceTrigger(time.Millisecond),
	)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	defer sched.Stop()

	select {
	case <-stuckStarted:
	case <-time.After(time.Second):
		t.Fatal("stuck job did not start")
	}

	err = sched.ScheduleJob(
		quartz.NewJobDetail(fastJob, quartz.NewJobKey("fastJob")),
		quartz.NewRunOnceTrigger(30*time.Millisecond),
	)
	assert.IsNil(t, err)

	select {
	case <-fastDone:
	case <-time.After(time.Second):
		t.Fatal("stuck job blocked the scheduler after its execution timeout")
	}

	stats, ok := sched.GetJobExecutionStats(stuckKey)
	assert.Equal(t, ok, true)
	assert.Equal(t, stats.TimedOut, uint64(1))
	assert.Equal(t, stats.Abandoned, uint64(1))
}

func TestScheduler_ShutdownAbandonsStuckJob(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	release := make(chan struct{})
	defer close(release)
	blockingJob := job.NewFunctionJob(func(_ context.Context) (bool, error) {
		close(started)
		<-release
		return true, nil
	})

	sched, err := quartz.NewStdScheduler(
		quartz.WithShutdownTimeout(25 * time.Millisecond),
	)
	assert.IsNil(t, err)

	jobKey := quartz.NewJobKey("blockingJob")
	err = sched.ScheduleJob(
		quartz.NewJobDetail(blockingJob, jobKey),
		quartz.NewRunOnceTrigger(time.Millisecond),
	)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("job did not start")
	}

	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	stoppedAt := time.Now()
	sched.Stop()
	sched.Wait(waitCtx)
	assert.IsNil(t, waitCtx.Err())

	if elapsed := time.Since(stoppedAt); elapsed < 20*time.Millisecond {
		t.Fatalf("scheduler did not honor the shutdown grace period: %s", elapsed)
	}

	stats, ok := sched.GetJobExecutionStats(jobKey)
	assert.Equal(t, ok, true)
	assert.Equal(t, stats.Abandoned, uint64(1))
}

func TestScheduler_ShutdownGraceAllowsCleanup(t *testing.T) {
	t.Parallel()

	started := make(chan struct{})
	cleanedUp := make(chan struct{})
	cleanupJob := job.NewFunctionJob(func(ctx context.Context) (bool, error) {
		close(started)
		<-ctx.Done()
		time.Sleep(20 * time.Millisecond)
		close(cleanedUp)
		return false, ctx.Err()
	})

	sched, err := quartz.NewStdScheduler(
		quartz.WithShutdownTimeout(200 * time.Millisecond),
	)
	assert.IsNil(t, err)

	jobKey := quartz.NewJobKey("cleanupJob")
	err = sched.ScheduleJob(
		quartz.NewJobDetail(cleanupJob, jobKey),
		quartz.NewRunOnceTrigger(time.Millisecond),
	)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("job did not start")
	}

	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sched.Stop()
	sched.Wait(waitCtx)
	assert.IsNil(t, waitCtx.Err())

	select {
	case <-cleanedUp:
	default:
		t.Fatal("cleanup did not complete before the scheduler stopped waiting")
	}

	stats, ok := sched.GetJobExecutionStats(jobKey)
	assert.Equal(t, ok, true)
	assert.Equal(t, stats.Started, uint64(1))
	assert.Equal(t, stats.Abandoned, uint64(0))
}

func TestScheduler_LongRunningJobWithinTimeout(t *testing.T) {
	t.Parallel()

	ran := make(chan struct{})
	longJob := job.NewFunctionJob(func(_ context.Context) (bool, error) {
		time.Sleep(30 * time.Millisecond)
		close(ran)
		return true, nil
	})

	sched, err := quartz.NewStdScheduler()
	assert.IsNil(t, err)

	opts := quartz.NewDefaultJobDetailOptions()
	opts.ExecutionTimeout = time.Second
	jobKey := quartz.NewJobKey("longJob")
	err = sched.ScheduleJob(
		quartz.NewJobDetailWithOptions(longJob, jobKey, opts),
		quartz.NewRunOnceTrigger(time.Millisecond),
	)
	assert.IsNil(t, err)

	sched.Start(context.Background())
	select {
	case <-ran:
	case <-time.After(time.Second):
		t.Fatal("long job did not complete")
	}

	waitCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	sched.Stop()
	sched.Wait(waitCtx)
	assert.IsNil(t, waitCtx.Err())

	stats, ok := sched.GetJobExecutionStats(jobKey)
	assert.Equal(t, ok, true)
	assert.Equal(t, stats.Completed, uint64(1))
	assert.Equal(t, stats.TimedOut, uint64(0))
	assert.Equal(t, stats.Abandoned, uint64(0))
}

func TestScheduler_ShutdownTimeoutValidation(t *testing.T) {
	t.Parallel()

	sched, err := quartz.NewStdScheduler(
		quartz.WithShutdownTimeout(-time.Millisecond),
	)
	assert.IsNil(t, sched)
	assert.ErrorIs(t, err, quartz.ErrIllegalArgument)
}
