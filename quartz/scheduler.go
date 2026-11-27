package quartz

import (
	"context"
	"errors"
	"math"
	"sync"
	"time"

	"github.com/reugn/go-quartz/logger"
)

// ScheduledJob represents a scheduled Job with the Trigger associated
// with it and the next run epoch time.
type ScheduledJob interface {
	JobDetail() *JobDetail
	Trigger() Trigger
	NextRunTime() int64
}

// Scheduler represents a Job orchestrator.
// Schedulers are responsible for executing Jobs when their associated
// Triggers fire (when their scheduled time arrives).
type Scheduler interface {
	// Start starts the scheduler. The scheduler will run until
	// the Stop method is called or the context is canceled. Use
	// the Wait method to block until all running jobs have completed.
	Start(context.Context)

	// IsStarted determines whether the scheduler has been started.
	IsStarted() bool

	// ScheduleJob schedules a job using the provided trigger.
	ScheduleJob(jobDetail *JobDetail, trigger Trigger) error

	// GetJobKeys returns the keys of scheduled jobs.
	// For a job key to be returned, the job must satisfy all of the
	// matchers specified.
	// Given no matchers, it returns the keys of all scheduled jobs.
	GetJobKeys(...Matcher[ScheduledJob]) ([]*JobKey, error)

	// GetScheduledJob returns the scheduled job with the specified key.
	GetScheduledJob(jobKey *JobKey) (ScheduledJob, error)

	// DeleteJob removes the job with the specified key from the
	// scheduler's execution queue.
	DeleteJob(jobKey *JobKey) error

	// PauseJob suspends the job with the specified key from being
	// executed by the scheduler.
	PauseJob(jobKey *JobKey) error

	// ResumeJob restarts the suspended job with the specified key.
	ResumeJob(jobKey *JobKey) error

	// Clear removes all of the scheduled jobs.
	Clear() error

	// Wait blocks until the scheduler stops running and all jobs
	// have returned. Wait will return when the context passed to
	// it has expired. Until the context passed to start is
	// cancelled or Stop is called directly.
	Wait(context.Context)

	// Stop shutdowns the scheduler.
	Stop()
}

type dispatchedJob struct {
	ctx       context.Context
	jobDetail *JobDetail
}

type contextKey string

// JobMetadataContextKey is a context key used to store and retrieve [JobMetadata]
// from the [context.Context] passed to a job's Execute method.
const JobMetadataContextKey = contextKey("JobMetadata")

// StdScheduler implements the [Scheduler] interface.
type StdScheduler struct {
	mtx sync.RWMutex
	wg  sync.WaitGroup

	interrupt chan struct{}
	cancel    context.CancelFunc
	dispatch  chan dispatchedJob
	misfired  *misfiredJobQueue
	started   bool

	queue       JobQueue
	queueLocker sync.Locker

	opts   SchedulerConfig
	logger logger.Logger
}

var _ Scheduler = (*StdScheduler)(nil)

type SchedulerConfig struct {
	// When true, the scheduler will run jobs synchronously, waiting
	// for each execution instance of the job to return before starting
	// the next execution. Running with this option effectively serializes
	// all job execution.
	BlockingExecution bool

	// When greater than 0, all jobs will be dispatched to a pool of
	// goroutines of WorkerLimit size to limit the total number of processes
	// usable by the scheduler. If all worker threads are in use, job
	// scheduling will wait till a job can be dispatched.
	// If BlockingExecution is set, then WorkerLimit is ignored.
	WorkerLimit int

	// When the scheduler attempts to execute a job, if the time elapsed
	// since the job's scheduled execution time is less than or equal to the
	// configured threshold, the scheduler will execute the job.
	// Otherwise, the job will be rescheduled as outdated. By default,
	// NewStdScheduler sets the threshold to 100ms.
	//
	// As a rule of thumb, your OutdatedThreshold should always be
	// greater than 0, but less than the shortest interval used by
	// your job or jobs.
	OutdatedThreshold time.Duration

	// This retry interval will be used if the scheduler fails to
	// calculate the next time to interrupt for job execution. By default,
	// the NewStdScheduler constructor sets this interval to 100
	// milliseconds. Changing the default value may be beneficial when
	// using a custom implementation of the JobQueue, where operations
	// may timeout or fail.
	RetryInterval time.Duration

	// MisfiredChan allows the creation of event listeners to handle jobs that
	// have failed to be executed on time and have been skipped by the scheduler.
	//
	// Misfires can occur due to insufficient resources or scheduler downtime.
	// Adjust OutdatedThreshold to establish an acceptable delay time and
	// ensure regular job execution.
	MisfiredChan chan ScheduledJob

	// DispatchQueueSize is the capacity of the internal buffered channel used
	// to hand due jobs from the scheduler main loop to the execution path
	// (a worker pool or a dedicated goroutine). A buffered channel absorbs
	// short bursts of due jobs so that the main loop, which is also
	// responsible for the regular schedule, is not blocked when the
	// execution path is saturated. When the buffer is full, the main loop
	// falls back to a context-aware blocking send rather than dropping jobs.
	// This value is ignored when BlockingExecution is enabled, since jobs
	// are then executed inline. The default value is zero, which leaves the
	// channel unbuffered and applies backpressure to the main loop as soon
	// as the configured workers are saturated, matching the historical
	// behavior. Misfire recovery runs are decoupled separately through the
	// misfire recovery queue and are never affected by this capacity.
	DispatchQueueSize int

	// MisfireRecoveryInterval is the minimum interval between two recovery
	// executions dispatched for jobs that have missed their scheduled time.
	// When a scheduler outage makes many jobs due at once, their recovery
	// runs, as configured by the job's MisfirePolicy, are spread over time
	// instead of being fired simultaneously and overwhelming downstream
	// systems. A zero value disables pacing and dispatches recovery runs as
	// soon as a slot is available. By default, NewStdScheduler sets it to
	// 10 milliseconds.
	MisfireRecoveryInterval time.Duration

	// JobMetadata, when set to true, enables the scheduler to enrich the context
	// passed to a job's Execute method with JobMetadata. This provides custom
	// Job implementations with access to additional contextual information
	// about the job.
	JobMetadata bool
}

// JobMetadata provides read-only details about a specific job execution's scheduling
// context. It is added to the context by the scheduler.
type JobMetadata struct {
	// RunTime is the Unix timestamp at which the job was originally scheduled to
	// begin execution.
	RunTime int64
}

// SchedulerOpt is a functional option type used to configure an [StdScheduler].
type SchedulerOpt func(*StdScheduler) error

// WithBlockingExecution configures the scheduler to use blocking execution.
// In blocking execution mode, jobs are executed synchronously in the scheduler's
// main loop.
func WithBlockingExecution() SchedulerOpt {
	return func(c *StdScheduler) error {
		c.opts.BlockingExecution = true
		return nil
	}
}

// WithJobMetadata configures the scheduler to attach a [JobMetadata] struct to the
// [context.Context] passed to each job's Execute method.
//
// To retrieve this metadata within a custom [Job] implementation:
//
//	func (j *customJob) Execute(ctx context.Context) error {
//		md, ok := ctx.Value(quartz.JobMetadataContextKey).(quartz.JobMetadata)
//		// use md as needed
//		return nil
//	}
func WithJobMetadata() SchedulerOpt {
	return func(c *StdScheduler) error {
		c.opts.JobMetadata = true
		return nil
	}
}

// WithWorkerLimit configures the number of worker goroutines for concurrent job execution.
// This option is only used when blocking execution is disabled. If blocking execution
// is enabled, this setting will be ignored. The workerLimit must be non-negative.
func WithWorkerLimit(workerLimit int) SchedulerOpt {
	return func(c *StdScheduler) error {
		if workerLimit < 0 {
			return newIllegalArgumentError("workerLimit must be non-negative")
		}
		c.opts.WorkerLimit = workerLimit
		return nil
	}
}

// WithOutdatedThreshold configures the time duration after which a scheduled job is
// considered outdated.
func WithOutdatedThreshold(outdatedThreshold time.Duration) SchedulerOpt {
	return func(c *StdScheduler) error {
		c.opts.OutdatedThreshold = outdatedThreshold
		return nil
	}
}

// WithRetryInterval configures the time interval the scheduler waits before
// retrying to determine the next execution time for a job.
func WithRetryInterval(retryInterval time.Duration) SchedulerOpt {
	return func(c *StdScheduler) error {
		c.opts.RetryInterval = retryInterval
		return nil
	}
}

// WithMisfiredChan configures the channel to which misfired jobs are sent.
// A misfired job is a job that the scheduler was unable to execute according to
// its trigger schedule. If a channel is provided, misfired jobs are sent to it.
func WithMisfiredChan(misfiredChan chan ScheduledJob) SchedulerOpt {
	return func(c *StdScheduler) error {
		if misfiredChan == nil {
			return newIllegalArgumentError("misfiredChan is nil")
		}
		c.opts.MisfiredChan = misfiredChan
		return nil
	}
}

// WithDispatchQueueSize configures the capacity of the internal buffered
// channel that transfers due jobs from the scheduler main loop to the job
// execution path. The buffer keeps the main loop responsive to the regular
// schedule when job execution is temporarily slower than job arrival. A
// zero size makes the channel unbuffered. This option is ignored when
// blocking execution is enabled.
func WithDispatchQueueSize(size int) SchedulerOpt {
	return func(c *StdScheduler) error {
		if size < 0 {
			return newIllegalArgumentError("dispatchQueueSize must be non-negative")
		}
		c.opts.DispatchQueueSize = size
		return nil
	}
}

// WithMisfireRecoveryInterval configures the minimum interval between
// recovery executions of misfired jobs. Pacing spreads a burst of misfires
// over time instead of firing all recovery runs at once. A zero interval
// disables pacing.
func WithMisfireRecoveryInterval(interval time.Duration) SchedulerOpt {
	return func(c *StdScheduler) error {
		if interval < 0 {
			return newIllegalArgumentError(
				"misfireRecoveryInterval must be non-negative")
		}
		c.opts.MisfireRecoveryInterval = interval
		return nil
	}
}

// WithQueue configures the scheduler's job queue.
// Custom [JobQueue] and [sync.Locker] implementations can be provided to manage scheduled
// jobs which allows for persistent storage in distributed mode.
// A standard in-memory queue and a [sync.Mutex] are used by default.
func WithQueue(queue JobQueue, queueLocker sync.Locker) SchedulerOpt {
	return func(c *StdScheduler) error {
		if queue == nil {
			return newIllegalArgumentError("queue is nil")
		}
		if queueLocker == nil {
			return newIllegalArgumentError("queueLocker is nil")
		}
		c.queue = queue
		c.queueLocker = queueLocker
		return nil
	}
}

// WithLogger configures the logger used by the scheduler for logging messages.
// This enables the use of a custom logger implementation that satisfies the
// [logger.Logger] interface.
func WithLogger(logger logger.Logger) SchedulerOpt {
	return func(c *StdScheduler) error {
		if logger == nil {
			return newIllegalArgumentError("logger is nil")
		}
		c.logger = logger
		return nil
	}
}

// NewStdScheduler returns a new [StdScheduler] configured using the provided
// functional options.
//
// The following options are available for configuring the scheduler:
//
//   - WithBlockingExecution()
//   - WithJobMetadata()
//   - WithWorkerLimit(workerLimit int)
//   - WithOutdatedThreshold(outdatedThreshold time.Duration)
//   - WithRetryInterval(retryInterval time.Duration)
//   - WithMisfiredChan(misfiredChan chan ScheduledJob)
//   - WithDispatchQueueSize(size int)
//   - WithMisfireRecoveryInterval(interval time.Duration)
//   - WithQueue(queue JobQueue, queueLocker sync.Locker)
//   - WithLogger(logger logger.Logger)
//
// Example usage:
//
//	scheduler, err := quartz.NewStdScheduler(
//		quartz.WithOutdatedThreshold(time.Second),
//		quartz.WithLogger(myLogger),
//	)
func NewStdScheduler(opts ...SchedulerOpt) (Scheduler, error) {
	// default scheduler configuration
	config := SchedulerConfig{
		OutdatedThreshold:       100 * time.Millisecond,
		RetryInterval:           100 * time.Millisecond,
		DispatchQueueSize:       0,
		MisfireRecoveryInterval: 10 * time.Millisecond,
	}

	// initialize the scheduler with default values
	scheduler := &StdScheduler{
		interrupt:   make(chan struct{}, 1),
		misfired:    newMisfiredJobQueue(),
		queue:       NewJobQueue(),
		queueLocker: &sync.Mutex{},
		opts:        config,
		logger:      logger.NoOpLogger{},
	}

	// apply functional options to configure the scheduler
	for _, opt := range opts {
		if err := opt(scheduler); err != nil {
			return nil, err
		}
	}

	// the dispatch channel capacity is configurable and must be created
	// after the options have been applied
	scheduler.dispatch = make(chan dispatchedJob, scheduler.opts.DispatchQueueSize)

	return scheduler, nil
}

// ScheduleJob schedules a Job using the provided Trigger.
func (sched *StdScheduler) ScheduleJob(
	jobDetail *JobDetail,
	trigger Trigger,
) error {
	if jobDetail == nil {
		return newIllegalArgumentError("jobDetail is nil")
	}
	if jobDetail.jobKey == nil {
		return newIllegalArgumentError("jobDetail.jobKey is nil")
	}
	if jobDetail.jobKey.name == "" {
		return newIllegalArgumentError("empty key name is not allowed")
	}
	if trigger == nil {
		return newIllegalArgumentError("trigger is nil")
	}

	nextRunTime := int64(math.MaxInt64)
	var err error
	if !jobDetail.opts.Suspended {
		nextRunTime, err = trigger.NextFireTime(NowNano())
		if err != nil {
			return err
		}
	}
	toSchedule := &scheduledJob{
		job:      jobDetail,
		trigger:  trigger,
		priority: nextRunTime,
	}

	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	if err = sched.queue.Push(toSchedule); err == nil {
		sched.logger.Debug("Successfully added job", "key", jobDetail.jobKey.String())
		if sched.IsStarted() {
			sched.Reset()
		}
	}
	return err
}

// Start starts the StdScheduler execution loop.
func (sched *StdScheduler) Start(ctx context.Context) {
	sched.mtx.Lock()
	defer sched.mtx.Unlock()

	if sched.started {
		sched.logger.Info("Scheduler is already running")
		return
	}

	ctx, sched.cancel = context.WithCancel(ctx)
	go func() { <-ctx.Done(); sched.Stop() }()

	// start worker pool if configured
	sched.startWorkers(ctx)

	// start scheduler execution loop
	sched.wg.Add(1)
	go sched.startExecutionLoop(ctx)

	// start the paced misfire recovery loop
	sched.wg.Add(1)
	go sched.startMisfireRecoveryLoop(ctx)

	sched.started = true
}

// Wait blocks until the scheduler shuts down.
func (sched *StdScheduler) Wait(ctx context.Context) {
	sig := make(chan struct{})
	go func() { defer close(sig); sched.wg.Wait() }()
	select {
	case <-ctx.Done():
	case <-sig:
	}
}

// IsStarted determines whether the scheduler has been started.
func (sched *StdScheduler) IsStarted() bool {
	sched.mtx.RLock()
	defer sched.mtx.RUnlock()

	return sched.started
}

// GetJobKeys returns the keys of scheduled jobs.
// For a job key to be returned, the job must satisfy all of the matchers specified.
// Given no matchers, it returns the keys of all scheduled jobs.
func (sched *StdScheduler) GetJobKeys(matchers ...Matcher[ScheduledJob]) ([]*JobKey, error) {
	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	scheduledJobs, err := sched.queue.ScheduledJobs(matchers)
	if err != nil {
		return nil, err
	}

	keys := make([]*JobKey, 0, len(scheduledJobs))
	for _, scheduled := range scheduledJobs {
		keys = append(keys, scheduled.JobDetail().jobKey)
	}
	return keys, nil
}

// GetScheduledJob returns the ScheduledJob with the specified key.
func (sched *StdScheduler) GetScheduledJob(jobKey *JobKey) (ScheduledJob, error) {
	if jobKey == nil {
		return nil, newIllegalArgumentError("jobKey is nil")
	}

	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	return sched.queue.Get(jobKey)
}

// DeleteJob removes the Job with the specified key if present.
func (sched *StdScheduler) DeleteJob(jobKey *JobKey) error {
	if jobKey == nil {
		return newIllegalArgumentError("jobKey is nil")
	}

	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	_, err := sched.queue.Remove(jobKey)
	if err == nil {
		sched.logger.Debug("Successfully deleted job", "key", jobKey.String())
		if sched.IsStarted() {
			sched.Reset()
		}
	}
	return err
}

// PauseJob suspends the job with the specified key from being
// executed by the scheduler.
func (sched *StdScheduler) PauseJob(jobKey *JobKey) error {
	if jobKey == nil {
		return newIllegalArgumentError("jobKey is nil")
	}

	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	job, err := sched.queue.Get(jobKey)
	if err != nil {
		return err
	}
	if job.JobDetail().opts.Suspended {
		return newIllegalStateError(ErrJobIsSuspended)
	}

	job, err = sched.queue.Remove(jobKey)
	if err == nil {
		job.JobDetail().opts.Suspended = true
		paused := &scheduledJob{
			job:      job.JobDetail(),
			trigger:  job.Trigger(),
			priority: int64(math.MaxInt64),
		}
		if err = sched.queue.Push(paused); err == nil {
			sched.logger.Debug("Successfully paused job", "key", jobKey.String())
			if sched.IsStarted() {
				sched.Reset()
			}
		}
	}
	return err
}

// ResumeJob restarts the suspended job with the specified key.
func (sched *StdScheduler) ResumeJob(jobKey *JobKey) error {
	if jobKey == nil {
		return newIllegalArgumentError("jobKey is nil")
	}

	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	job, err := sched.queue.Get(jobKey)
	if err != nil {
		return err
	}
	if !job.JobDetail().opts.Suspended {
		return newIllegalStateError(ErrJobIsActive)
	}

	job, err = sched.queue.Remove(jobKey)
	if err == nil {
		job.JobDetail().opts.Suspended = false
		var nextRunTime int64
		nextRunTime, err = job.Trigger().NextFireTime(NowNano())
		if err != nil {
			return err
		}
		resumed := &scheduledJob{
			job:      job.JobDetail(),
			trigger:  job.Trigger(),
			priority: nextRunTime,
		}
		if err = sched.queue.Push(resumed); err == nil {
			sched.logger.Debug("Successfully resumed job", "key", jobKey.String())
			if sched.IsStarted() {
				sched.Reset()
			}
		}
	}
	return err
}

// Clear removes all of the scheduled jobs.
func (sched *StdScheduler) Clear() error {
	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	// reset the job queue
	err := sched.queue.Clear()
	if err == nil {
		sched.logger.Debug("Successfully cleared job queue")
		if sched.IsStarted() {
			sched.Reset()
		}
	}
	return err
}

// Stop exits the StdScheduler execution loop.
func (sched *StdScheduler) Stop() {
	sched.mtx.Lock()
	defer sched.mtx.Unlock()

	if !sched.started {
		sched.logger.Info("Scheduler is not running")
		return
	}

	sched.logger.Info("Closing the scheduler")
	sched.cancel()
	sched.started = false
}

func (sched *StdScheduler) startExecutionLoop(ctx context.Context) {
	defer sched.wg.Done()
	const maxTimerDuration = time.Duration(1<<63 - 1)
	timer := time.NewTimer(maxTimerDuration)
	for {
		queueSize, err := sched.queue.Size()
		switch {
		case err != nil:
			sched.logger.Error("Failed to fetch queue size", "error", err)
			timer.Reset(sched.opts.RetryInterval)
		case queueSize == 0:
			sched.logger.Trace("Queue is empty")
			timer.Reset(maxTimerDuration)
		default:
			timer.Reset(sched.calculateNextTick())
		}
		select {
		case <-timer.C:
			sched.logger.Trace("Tick")
			sched.executeAndReschedule(ctx)

		case <-sched.interrupt:
			sched.logger.Trace("Interrupted waiting for next tick")
			timer.Stop()

		case <-ctx.Done():
			sched.logger.Info("Exit the execution loop")
			timer.Stop()
			return
		}
	}
}

func (sched *StdScheduler) startWorkers(ctx context.Context) {
	if sched.opts.BlockingExecution {
		return
	}
	if sched.opts.WorkerLimit > 0 {
		sched.logger.Debug("Starting scheduler workers", "n", sched.opts.WorkerLimit)
		for i := 0; i < sched.opts.WorkerLimit; i++ {
			sched.wg.Add(1)
			go func() {
				defer sched.wg.Done()
				for {
					select {
					case <-ctx.Done():
						return
					case dispatched := <-sched.dispatch:
						sched.executeWithRetries(dispatched.ctx, dispatched.jobDetail)
					}
				}
			}()
		}
		return
	}

	// Without a worker limit, a single dispatcher consumes the buffered
	// channel and launches every job in its own goroutine. The buffer still
	// decouples the main loop from job execution.
	sched.wg.Add(1)
	go func() {
		defer sched.wg.Done()
		for {
			select {
			case <-ctx.Done():
				return
			case dispatched := <-sched.dispatch:
				sched.wg.Add(1)
				go func(job dispatchedJob) {
					defer sched.wg.Done()
					sched.executeWithRetries(job.ctx, job.jobDetail)
				}(dispatched)
			}
		}
	}()
}

func (sched *StdScheduler) calculateNextTick() time.Duration {
	var nextTickDuration time.Duration
	scheduledJob, err := sched.queue.Head()
	if err != nil {
		if errors.Is(err, ErrQueueEmpty) {
			sched.logger.Debug("Queue is empty")
			return nextTickDuration
		}
		sched.logger.Error("Failed to calculate next tick", "error", err)
		return sched.opts.RetryInterval
	}

	nextRunTime := scheduledJob.NextRunTime()
	now := NowNano()
	if nextRunTime > now {
		nextTickDuration = time.Duration(nextRunTime - now)
	}
	sched.logger.Trace("Next tick", "job", scheduledJob.JobDetail().jobKey.String(),
		"after", nextTickDuration)

	return nextTickDuration
}

func (sched *StdScheduler) executeAndReschedule(ctx context.Context) {
	// fetch a job for processing
	scheduled, valid, recoverMisfired := sched.fetchAndReschedule()

	if recoverMisfired {
		// Hand the recovery run to the paced recovery queue. The queue is
		// backed by an unbounded in-memory slice and never blocks, so a
		// burst of misfires cannot stall the main loop or the regular
		// schedule. The recovery loop spreads the actual dispatches.
		sched.misfired.enqueue(misfiredJob{
			jobDetail: scheduled.JobDetail(),
			runTime:   scheduled.NextRunTime(),
		})
		return
	}

	// return if the job is not valid
	if !valid {
		return
	}

	// attach job metadata to the context
	if sched.opts.JobMetadata {
		ctx = context.WithValue(
			ctx,
			JobMetadataContextKey,
			JobMetadata{RunTime: scheduled.NextRunTime()},
		)
	}

	sched.logger.Debug("Job is about to be executed",
		"key", scheduled.JobDetail().jobKey.String())
	sched.dispatchJob(ctx, dispatchedJob{
		ctx:       ctx,
		jobDetail: scheduled.JobDetail(),
	})
}

// dispatchJob hands a due job to the configured execution path. In blocking
// mode the job is executed inline; otherwise it is sent through the buffered
// dispatch channel. A full buffer only blocks until a worker frees a slot or
// the context is canceled; jobs are never silently dropped.
func (sched *StdScheduler) dispatchJob(ctx context.Context, job dispatchedJob) {
	switch {
	case sched.opts.BlockingExecution:
		sched.executeWithRetries(ctx, job.jobDetail)
	default:
		select {
		case sched.dispatch <- job:
		case <-ctx.Done():
			return
		}
	}
}

// startMisfireRecoveryLoop drains the recovery queue at the pace configured
// by MisfireRecoveryInterval. Spreading the dispatches prevents a large
// backlog of misfired jobs, e.g. after an hour of downtime, from hitting the
// downstream systems all at once. The loop exits when the context is
// canceled.
func (sched *StdScheduler) startMisfireRecoveryLoop(ctx context.Context) {
	defer sched.wg.Done()

	for {
		select {
		case <-ctx.Done():
			sched.logger.Info("Exit the misfire recovery loop")
			return
		case <-sched.misfired.notify:
		}

		sched.drainMisfiredQueue(ctx)
	}
}

// drainMisfiredQueue dispatches every currently buffered recovery execution,
// enforcing the configured minimum interval between dispatches.
func (sched *StdScheduler) drainMisfiredQueue(ctx context.Context) {
	for {
		entry, ok := sched.misfired.dequeue()
		if !ok {
			return
		}

		if entry.jobDetail.opts.Suspended {
			sched.logger.Debug("Skipping recovery of suspended job",
				"key", entry.jobDetail.jobKey.String())
			continue
		}

		recoveryCtx := ctx
		if sched.opts.JobMetadata {
			recoveryCtx = context.WithValue(
				ctx,
				JobMetadataContextKey,
				JobMetadata{RunTime: entry.runTime},
			)
		}

		sched.logger.Debug("Dispatching misfired job recovery",
			"key", entry.jobDetail.jobKey.String(),
			"backlog", sched.misfired.size())
		sched.dispatchJob(recoveryCtx, dispatchedJob{
			ctx:       recoveryCtx,
			jobDetail: entry.jobDetail,
		})

		if sched.opts.MisfireRecoveryInterval <= 0 {
			continue
		}
		timer := time.NewTimer(sched.opts.MisfireRecoveryInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return
		}
	}
}

func (sched *StdScheduler) executeWithRetries(ctx context.Context, jobDetail *JobDetail) {
	// recover from unhandled panics that may occur during job execution
	defer func() {
		if err := recover(); err != nil {
			sched.logger.Error("Job panicked", "key", jobDetail.jobKey.String(),
				"error", err)
		}
	}()

	err := jobDetail.job.Execute(ctx)
	if err == nil {
		return
	}
retryLoop:
	for i := 1; i <= jobDetail.opts.MaxRetries; i++ {
		timer := time.NewTimer(jobDetail.opts.RetryInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			break retryLoop
		}
		sched.logger.Trace("Job retry", "key", jobDetail.jobKey.String(), "attempt", i)
		err = jobDetail.job.Execute(ctx)
		if err == nil {
			break
		}
	}
	if err != nil {
		sched.logger.Warn("Job terminated", "key", jobDetail.jobKey.String(), "error", err)
	}
}

// validationResult describes what the scheduler should do with a dequeued job.
type validationResult struct {
	// valid indicates that the job must be executed immediately on the
	// regular execution path.
	valid bool
	// recoverMisfired indicates that the job missed its scheduled time and
	// its policy requests a recovery execution through the paced recovery
	// queue.
	recoverMisfired bool
	// nextRunTime is the time at which the job is scheduled next.
	nextRunTime int64
}

func (sched *StdScheduler) validateJob(job ScheduledJob) (validationResult, error) {
	if job.JobDetail().opts.Suspended {
		return validationResult{nextRunTime: math.MaxInt64}, nil
	}

	now := NowNano()
	if job.NextRunTime() < now-sched.opts.OutdatedThreshold.Nanoseconds() {
		nextRunTime, recoverMisfired, err := sched.handleMisfire(job)
		if err != nil {
			return validationResult{}, err
		}
		return validationResult{
			valid:           false,
			recoverMisfired: recoverMisfired,
			nextRunTime:     nextRunTime,
		}, nil
	}

	if job.NextRunTime() > now {
		sched.logger.Debug("Job is not due to run yet",
			"key", job.JobDetail().jobKey.String())
		return validationResult{nextRunTime: job.NextRunTime()}, nil
	}

	// The job is due: advance the trigger from the current fire time rather
	// than from the wall clock, so a tick delayed by scheduler load does not
	// cause the next scheduled run to be skipped permanently.
	nextRunTime, err := job.Trigger().NextFireTime(job.NextRunTime())
	if err != nil {
		// An expiring trigger, such as RunOnceTrigger, signals the end of
		// its schedule through an error. The current execution still has
		// to run; the job is simply not rescheduled afterwards.
		sched.logger.Info("Trigger has expired after the current fire",
			"key", job.JobDetail().jobKey.String(), "error", err)
		return validationResult{valid: true}, nil
	}
	return validationResult{valid: true, nextRunTime: nextRunTime}, nil
}

func (sched *StdScheduler) fetchAndReschedule() (ScheduledJob, bool, bool) {
	sched.queueLocker.Lock()
	defer sched.queueLocker.Unlock()

	// fetch a job for processing
	job, err := sched.queue.Pop()
	if err != nil {
		if errors.Is(err, ErrQueueEmpty) {
			sched.logger.Debug("Queue is empty")
		} else {
			sched.logger.Error("Failed to fetch a job from the queue", "error", err)
		}
		return nil, false, false
	}

	// validate the job
	result, err := sched.validateJob(job)
	if err != nil {
		sched.logger.Info("Job exited the execution loop",
			"key", job.JobDetail().jobKey.String(), "error", err)
		return job, false, false
	}

	// reschedule the job
	if result.nextRunTime != 0 {
		toSchedule := &scheduledJob{
			job:      job.JobDetail(),
			trigger:  job.Trigger(),
			priority: result.nextRunTime,
		}
		if err := sched.queue.Push(toSchedule); err != nil {
			sched.logger.Error("Failed to reschedule job",
				"key", toSchedule.JobDetail().jobKey.String(), "error", err)
		} else {
			sched.logger.Trace("Successfully rescheduled job",
				"key", toSchedule.JobDetail().jobKey.String())
			sched.Reset()
		}
	}

	return job, result.valid, result.recoverMisfired
}

// Reset is called internally to recalculate the closest job timing when there
// is an update to the job queue by the scheduler. In cluster mode with a shared
// queue, it can be triggered manually to synchronize with remote changes if one
// of the schedulers fails.
func (sched *StdScheduler) Reset() {
	select {
	case sched.interrupt <- struct{}{}:
	default:
	}
}
