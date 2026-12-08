package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"

	"github.com/eidon-go/core/consume"
	"github.com/eidon-go/core/lifecycle"
	"github.com/eidon-go/core/retry"
)

// fetchErrorPolicy spaces out polls that return only errors (a broker that is
// down), so that the loop does not spin; reset by the next records.
var fetchErrorPolicy = retry.Policy{ //nolint:gochecknoglobals,exhaustruct_v5 // read-only; only Delay is used
	InitialDelay: fetchErrorInitialDelay,
	Multiplier:   backoffMultiplier,
	MaxDelay:     fetchErrorMaxDelay,
	Jitter:       backoffJitter,
}

// Consumer is a consumer group member that hands every message to a Handler,
// one at a time in partition order, and commits what was handled: delivery
// is at least once, so handlers must be idempotent.
//
// Every assigned partition has its own worker, so a slow partition holds up
// neither the polls nor the other partitions' fetching;
// ConsumerConfig.Concurrency bounds how many handler calls run at once (with
// the default 1, a slow handler delays the other partitions' calls).
//
// It is a Starter, Runner, Healthchecker and Namer:
//
//   - Start creates the franz-go client — the member joins the group — and
//     pings the cluster with retry.
//   - Run polls and handles messages. When it is stopped it takes no new
//     message: the one in flight finishes on a context that only Shutdown's
//     deadline cancels, the handled messages are committed, Run returns nil.
//   - Shutdown bounds that stop, then leaves the group and closes the client.
//   - Healthcheck reports whether Run is consuming.
//
// A message whose handler fails goes to the ErrorHandler given to
// NewConsumer: retry it in place (WithRedeliveryPolicy), skip it, or stop
// the consumer. Offsets are committed every few seconds,
// when partitions are revoked and when the consumer stops; a message is
// committed only once it and every earlier message of its partition are
// handled or skipped.
type Consumer struct {
	cfg     ConsumerConfig
	name    string
	logger  *slog.Logger
	connect retry.Policy
	proc    consume.Processor[record]
	tracer  *kotel.Tracer
	maxPoll int

	// revokeDuration records how long each revoke took (onRevoked).
	revokeDuration metric.Float64Histogram
	revokeAttrs    attribute.Set

	// concurrency is how many partitions are handled at once (at least 1).
	concurrency int

	// run is the state of the running loop, nil when none runs; onRevoked
	// stops its revoked partitions.
	runMu sync.Mutex
	run   *run

	// paused holds the partitions an ErrorActionPause paused, until Resume.
	pausedMu sync.Mutex
	paused   map[string][]int32

	lazy     *lazyClient
	worker   *lifecycle.Worker
	releaser *lifecycle.Releaser
}

// NewConsumer validates cfg and builds a consumer for handler; it does no
// network I/O (the group is joined in Start). onError decides what happens to
// a message whose handler failed. There is no default, because every choice
// has a cost: DeadLetter keeps the consumer going and the message in a
// dead-letter topic, StopOnFailure stops the consumer — and with app.App the
// whole service, which then fails again on the same message after a restart.
func NewConsumer(cfg ConsumerConfig, handler Handler, onError ErrorHandler, opts ...Option) (*Consumer, error) {
	if lifecycle.IsNil(handler) {
		return nil, fmt.Errorf("%w: handler is nil", ErrInvalidConfig)
	}

	if onError == nil {
		return nil, fmt.Errorf("%w: error handler is nil", ErrInvalidConfig)
	}

	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	cfg.Config = cfg.clone()
	cfg.Topics = slices.Clone(cfg.Topics)
	offset, _ := cfg.Offset.kgo() // validated

	maxPoll := cfg.MaxPollRecords
	if maxPoll == 0 {
		maxPoll = DefaultMaxPollRecords
	}

	o := newOptions(opts)
	tracer := o.tracer(cfg.ClientID, cfg.Group)

	c := &Consumer{ //nolint:exhaustruct_v5 // proc, lazy, worker and releaser are set below; run and paused start empty
		cfg:         cfg,
		name:        o.name,
		logger:      o.logger,
		connect:     o.connectPolicy(),
		tracer:      tracer,
		maxPoll:     maxPoll,
		concurrency: max(cfg.Concurrency, 1),

		revokeDuration: revokeHistogram(o.meterProvider),
		revokeAttrs:    revokeAttributes(cfg.Group),
	}
	c.proc = newProcessor(handler, onError, &o, c.observe)

	kgoOpts := o.clientOpts(cfg.Config, tracer,
		kgo.ConsumerGroup(cfg.Group),
		kgo.ConsumeTopics(cfg.Topics...),
		kgo.ConsumeResetOffset(offset),
		// Commit only what was handled, every few seconds and on revoke.
		kgo.AutoCommitMarks(),
		// Rebalances wait while the loop dispatches a poll, so that no
		// record of a revoked partition reaches a worker; the revoke then
		// waits only for the workers of the revoked partitions.
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsRevoked(c.onRevoked),
		kgo.OnPartitionsLost(c.onLost),
	)
	// A loop cut off by Shutdown's deadline may still hold a poll: the
	// rebalance is allowed so that leaving the group does not wait for it.
	c.lazy = newLazyClient(kgoOpts, (*kgo.Client).CloseAllowingRebalance)
	c.worker = lifecycle.NewWorker(lifecycle.WorkerFuncs{Run: c.loop, Logger: c.logger})
	c.releaser = c.lazy.releaser

	return c, nil
}

// Name returns the component name (WithName). Implements lifecycle.Namer.
func (c *Consumer) Name() string { return c.name }

// Start creates the client, which joins the group, and pings the cluster
// until it answers, retried with the WithConnectRetry policy; Shutdown ends
// the retries. It returns ErrClosed after Shutdown and ErrAlreadyStarted when
// called twice. Implements lifecycle.Starter.
func (c *Consumer) Start(ctx context.Context) error {
	if err := c.lazy.start(ctx, c.connect); err != nil {
		return err
	}

	if client := c.lazy.get(); client != nil {
		limit := maxRevokeTimeout(rebalanceTimeout(client))
		if c.cfg.RevokeTimeout > limit {
			c.logger.WarnContext(ctx, "kafka revoke timeout capped at three quarters of the rebalance timeout",
				slog.Duration("revoke_timeout", c.cfg.RevokeTimeout), slog.Duration("budget", limit))
		}
	}

	return nil
}

// Run consumes until the consumer is stopped — ctx cancelled or Shutdown
// called — and the message in flight is handled, then commits and returns
// nil. It returns an error wrapping ErrStopped when the ErrorHandler stops
// the consumer, an error wrapping kgo.ErrMaxDecompress when a partition
// cannot be fetched any more, ErrNotStarted without Start, ErrAlreadyStarted
// when called twice, and nil at once after Shutdown. Implements
// lifecycle.Runner.
func (c *Consumer) Run(ctx context.Context) error {
	if c.lazy.get() == nil && !c.lazy.isClosed() {
		return wrap(ErrNotStarted)
	}

	err := c.worker.Run(ctx)
	if errors.Is(err, ErrStopped) || errors.Is(err, kgo.ErrMaxDecompress) {
		return err //nolint:wrapcheck // the loop's errors carry the module prefix
	}

	return wrap(err)
}

// Shutdown stops Run, if it runs, waiting for the message in flight and the
// final commit until ctx is done; then it leaves the group and closes the
// client. When ctx is done first, the handler's context is cancelled, the
// close goes on in the background and Shutdown returns ctx.Err(). It is safe
// without Start or Run. Idempotent. Implements lifecycle.Resource.
func (c *Consumer) Shutdown(ctx context.Context) error {
	stopErr := c.worker.Shutdown(ctx)
	closeErr := c.releaser.Shutdown(ctx)

	if stopErr != nil {
		return wrap(stopErr)
	}

	return wrap(closeErr)
}

// Healthcheck returns nil while Run consumes, ErrNotRunning otherwise, and
// ErrPaused while an ErrorActionPause holds partitions paused. Implements
// lifecycle.Healthchecker.
func (c *Consumer) Healthcheck(ctx context.Context) error {
	if err := c.worker.Healthcheck(ctx); err != nil {
		return wrap(err)
	}

	c.pausedMu.Lock()
	defer c.pausedMu.Unlock()

	if len(c.paused) > 0 {
		return fmt.Errorf("%w: %v", ErrPaused, c.paused)
	}

	return nil
}

// Resume resumes the partitions an ErrorActionPause paused: they are fetched
// again from the paused messages. It is safe to call at any time, also from
// another goroutine; without paused partitions it does nothing.
func (c *Consumer) Resume() {
	c.pausedMu.Lock()
	paused := c.paused
	c.paused = nil
	c.pausedMu.Unlock()

	if client := c.lazy.get(); client != nil && len(paused) > 0 {
		client.ResumeFetchPartitions(paused)
	}
}

// onRevoked stops the workers of the partitions being revoked — their
// messages in flight finish, the other partitions go on — then commits the
// handled messages (of the other partitions too: commits are per group
// member) before another member takes them over, and resumes the revoked
// ones an ErrorActionPause paused: kgo keeps a pause across rebalances, so a
// partition assigned back later would stay paused, and Healthcheck would
// report partitions this member no longer owns.
//
// A revoked partition the group has no commit for gets its first unhandled
// offset committed (see markUnhandled), so that its next owner reads the
// records this member fetched and did not finish.
//
// Polls wait for it (BlockRebalanceOnPoll), so its duration, logged and
// recorded as kafka.consumer.revoke.duration, is how long the member polled
// none of its partitions. The revoke of leaving the group at the end, when
// no loop runs any more, is not observed.
func (c *Consumer) onRevoked(ctx context.Context, client *kgo.Client, revoked map[string][]int32) {
	start := time.Now()
	hasRun := c.currentRun() != nil
	stopped, stats := c.stopPartitions(ctx, client, revoked)
	unhandled := markUnhandled(client, stopped)

	if err := client.CommitMarkedOffsets(ctx); err != nil {
		attrs := []any{slog.Any("error", err)}
		if len(unhandled) > 0 {
			// Their next owner starts at ConsumerConfig.Offset.
			attrs = append(attrs, slog.Any("no_commit_start_at_offset", partitionsOf(unhandled)))
		}

		c.logger.WarnContext(ctx, "kafka commit on revoke failed", attrs...)
	} else {
		for topic, partitions := range unhandled {
			for partition, offset := range partitions {
				c.logger.InfoContext(ctx,
					"kafka revoke committed the first unhandled offset of a partition with no commit",
					slog.String("topic", topic), slog.Int("partition", int(partition)),
					slog.Int64("offset", offset.Offset))
			}
		}
	}

	c.resumePaused(client, revoked)

	if hasRun || stats.workers > 0 {
		c.observeRevoke(ctx, revoked, stats, time.Since(start))
	}
}

// slowRevoke is the revoke duration from which the revoke is logged at Info
// rather than Debug.
const slowRevoke = time.Second

// observeRevoke records the duration of a revoke and logs it: at Info when
// it was slow or ran out of its budget, at Debug otherwise. A revoke of no
// partitions (franz-go calls onRevoked on every cooperative rebalance) is
// left out.
func (c *Consumer) observeRevoke(
	ctx context.Context,
	revoked map[string][]int32,
	stats revokeStats,
	took time.Duration,
) {
	partitions := countPartitions(revoked)
	if partitions == 0 {
		return
	}

	c.revokeDuration.Record(ctx, took.Seconds(), metric.WithAttributeSet(c.revokeAttrs))

	level := slog.LevelDebug
	if took >= slowRevoke || stats.cancelled > 0 || stats.leftBehind > 0 {
		level = slog.LevelInfo
	}

	c.logger.Log(ctx, level, "kafka revoke done",
		slog.Duration("duration", took),
		slog.Int("partitions", partitions),
		slog.Int("workers", stats.workers),
		slog.Int("cancelled", stats.cancelled),
		slog.Int("left_behind", stats.leftBehind))
}

// countPartitions returns the number of partitions in partitions.
func countPartitions(partitions map[string][]int32) int {
	n := 0
	for _, ps := range partitions {
		n += len(ps)
	}

	return n
}

// markUnhandled marks for commit the first unhandled offsets of the revoked
// partitions the group has no commit for, and returns them. Without a commit
// the next owner would start at ConsumerConfig.Offset, and OffsetNewest
// skips the records this member fetched and did not handle. A partition with
// a commit keeps it: its next owner reads those records again from there,
// and a mark never moves backwards anyway (franz-go ignores a mark below the
// current one).
func markUnhandled(
	client *kgo.Client,
	unhandled map[string]map[int32]kgo.EpochOffset,
) map[string]map[int32]kgo.EpochOffset {
	if len(unhandled) == 0 {
		return nil
	}

	committed := client.CommittedOffsets()

	for topic, partitions := range unhandled {
		for partition := range partitions {
			if _, ok := committed[topic][partition]; ok {
				delete(partitions, partition)
			}
		}

		if len(partitions) == 0 {
			delete(unhandled, topic)
		}
	}

	client.MarkCommitOffsets(unhandled)

	return unhandled
}

// partitionsOf returns the partitions of offsets.
func partitionsOf(offsets map[string]map[int32]kgo.EpochOffset) map[string][]int32 {
	out := make(map[string][]int32, len(offsets))

	for topic, partitions := range offsets {
		for partition := range partitions {
			out[topic] = append(out[topic], partition)
		}
	}

	return out
}

// onLost handles partitions lost to a fatal group error (the member was
// kicked out of the group, its session expired): like onRevoked, without
// any commit, of the handled messages or of the first unhandled offsets —
// another member may own them already. kgo's default does
// nothing, so the workers of the lost partitions would go on. It is logged
// at Warn (not recorded in kafka.consumer.revoke.duration).
func (c *Consumer) onLost(ctx context.Context, client *kgo.Client, lost map[string][]int32) {
	start := time.Now()
	_, stats := c.stopPartitions(ctx, client, lost)
	c.resumePaused(client, lost)

	if countPartitions(lost) == 0 {
		return
	}

	c.logger.WarnContext(ctx, "kafka partitions lost",
		slog.Duration("duration", time.Since(start)),
		slog.Int("partitions", countPartitions(lost)),
		slog.Int("workers", stats.workers),
		slog.Int("cancelled", stats.cancelled),
		slog.Int("left_behind", stats.leftBehind))
}

// stopPartitions stops the workers of partitions, if a loop runs, within
// the budget of ConsumerConfig.RevokeTimeout, and returns their first
// unhandled offsets (see run.revoke).
func (c *Consumer) stopPartitions(
	ctx context.Context,
	client *kgo.Client,
	partitions map[string][]int32,
) (map[string]map[int32]kgo.EpochOffset, revokeStats) {
	if r := c.currentRun(); r != nil {
		return r.revoke(ctx, partitions, newRevokeBudget(c.cfg.RevokeTimeout, rebalanceTimeout(client)))
	}

	return nil, revokeStats{} //nolint:exhaustruct_v5 // nothing stopped
}

// resumePaused resumes the partitions among partitions that an
// ErrorActionPause paused.
func (c *Consumer) resumePaused(client *kgo.Client, partitions map[string][]int32) {
	if resume := c.unpause(partitions); len(resume) > 0 {
		client.ResumeFetchPartitions(resume)
	}
}

func (c *Consumer) currentRun() *run {
	c.runMu.Lock()
	defer c.runMu.Unlock()

	return c.run
}

func (c *Consumer) setRun(r *run) {
	c.runMu.Lock()
	c.run = r
	c.runMu.Unlock()
}

// addPaused records a partition an ErrorActionPause paused.
func (c *Consumer) addPaused(key topicPartition) {
	c.pausedMu.Lock()
	defer c.pausedMu.Unlock()

	if c.paused == nil {
		c.paused = map[string][]int32{}
	}

	c.paused[key.topic] = append(c.paused[key.topic], key.partition)
}

// unpause removes the partitions of revoked from the paused ones and returns
// those that were paused.
func (c *Consumer) unpause(revoked map[string][]int32) map[string][]int32 {
	c.pausedMu.Lock()
	defer c.pausedMu.Unlock()

	var resume map[string][]int32

	for topic, partitions := range revoked {
		paused := c.paused[topic]

		for _, p := range partitions {
			if i := slices.Index(paused, p); i >= 0 {
				paused = slices.Delete(paused, i, i+1)

				if resume == nil {
					resume = map[string][]int32{}
				}

				resume[topic] = append(resume[topic], p)
			}
		}

		if len(paused) == 0 {
			delete(c.paused, topic)
		} else {
			c.paused[topic] = paused
		}
	}

	return resume
}

// loop is the worker's loop: it polls with stop and dispatches the records
// to the partitions' workers (see run), which handle them with work. It ends
// with the stop or the first error of a worker; then every worker finishes
// its message in flight and the handled messages are committed.
func (c *Consumer) loop(stop, work context.Context) error {
	client := c.lazy.get()
	stop, cancel := context.WithCancel(stop)
	r := newRun(stop, work, cancel, c, client)
	c.setRun(r)

	errStreak := 0

	for {
		pollCtx, endPoll := r.pollContext(stop)
		fetches := client.PollRecords(pollCtx, c.maxPoll)
		woken := pollCtx.Err() != nil && stop.Err() == nil

		endPoll()

		if fetches.IsClientClosed() {
			client.AllowRebalance()

			return c.endRun(r, false)
		}

		if stop.Err() != nil {
			// Records polled together with the stop are not handled and not
			// committed: they come again after a restart from the committed
			// offset (or, with no commit yet, from the Offset of the config —
			// with OffsetNewest they are not read again). The same holds for
			// the records dispatched to a worker and not handled yet.
			client.AllowRebalance()

			return c.endRun(r, true)
		}

		if err := fatalFetchError(fetches); err != nil {
			client.AllowRebalance()
			r.fail(err)

			return c.endRun(r, true)
		}

		// A poll a worker's pause woke ends with the context's error only:
		// the dispatch applies the rewind.
		if !woken && c.logFetchErrors(stop, fetches) && fetches.NumRecords() == 0 {
			client.AllowRebalance()

			errStreak++
			if !sleep(stop, fetchErrorPolicy.Delay(errStreak)) {
				return c.endRun(r, true)
			}

			continue
		}

		errStreak = 0

		r.dispatch(fetches)
		client.AllowRebalance()
	}
}

// endRun stops every worker, waiting for their messages in flight, commits
// the handled messages unless the client is closed, and returns the run's
// first error: nil for a stop.
func (c *Consumer) endRun(r *run, commit bool) error {
	r.stopAll()
	c.setRun(nil)

	if commit {
		c.commit(r.work, r.client)
	}

	return r.failed()
}

// logFetchErrors logs the errors of a poll and reports whether there were
// any; context errors of the stop are not logged.
func (c *Consumer) logFetchErrors(ctx context.Context, fetches kgo.Fetches) bool {
	found := false

	fetches.EachError(func(topic string, partition int32, err error) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}

		found = true

		c.logger.ErrorContext(ctx, "kafka fetch failed",
			slog.String("topic", topic), slog.Int("partition", int(partition)), slog.Any("error", err))
	})

	return found
}

// fatalFetchError returns the first error after which franz-go stops
// fetching a partition for good: a batch larger than the decompression
// bound (kgo.ErrDecompressTooLarge) is never skipped, so the partition would
// stall while the consumer looks healthy.
func fatalFetchError(fetches kgo.Fetches) error {
	var fatal error

	fetches.EachError(func(topic string, partition int32, err error) {
		if fatal == nil && errors.Is(err, kgo.ErrMaxDecompress) {
			fatal = fmt.Errorf("kafka: fetch %s[%d]: %w", topic, partition, err)
		}
	})

	return fatal
}

// instrumentationName is the meter name of the module's own metrics; the
// client's come from kotel.
const instrumentationName = "github.com/eidon-go/core/contrib/kafka"

// revokeDurationMetric is the histogram of the revoke durations.
const revokeDurationMetric = "kafka.consumer.revoke.duration"

// revokeDurationBuckets are the bucket boundaries of revokeDurationMetric,
// in seconds: from a revoke with nothing in flight up to three quarters of a
// 60s rebalance timeout and beyond.
var revokeDurationBuckets = []float64{ //nolint:gochecknoglobals // read-only
	0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 20, 30, 45, 60,
}

// revokeAttributes are the attributes of revokeDurationMetric for group.
func revokeAttributes(group string) attribute.Set {
	return attribute.NewSet(semconv.MessagingSystemKafka, semconv.MessagingConsumerGroupName(group))
}

// revokeHistogram creates revokeDurationMetric, a no-op one if the meter
// fails (the error goes to otel.Handle).
func revokeHistogram(provider metric.MeterProvider) metric.Float64Histogram {
	h, err := provider.Meter(instrumentationName).Float64Histogram(revokeDurationMetric,
		metric.WithUnit("s"),
		metric.WithDescription("How long a revoke took: the stop of the revoked partitions' "+
			"workers plus the commit. The member polls no records meanwhile."),
		metric.WithExplicitBucketBoundaries(revokeDurationBuckets...),
	)
	if err != nil || h == nil {
		otel.Handle(err)

		return noop.Float64Histogram{} //nolint:exhaustruct_v5 // the embedded interface is unused
	}

	return h
}

// defaultRebalanceTimeout is franz-go's kgo.RebalanceTimeout.
const defaultRebalanceTimeout = time.Minute

// rebalanceTimeout is the group's rebalance timeout: a member that does not
// rejoin within it is kicked out of the group, so it bounds how long a
// revoke may wait for the messages in flight.
func rebalanceTimeout(client *kgo.Client) time.Duration {
	timeout, _ := client.OptValue(kgo.RebalanceTimeout).(time.Duration)
	if timeout <= 0 {
		timeout = defaultRebalanceTimeout
	}

	return timeout
}

// observe runs one attempt in the record's process span, holding a
// Concurrency slot for it; a work cancelled while it waits for the slot ends
// the attempt (the processor then abandons the message).
func (c *Consumer) observe(work context.Context, rec record, call func(context.Context) error) error {
	if !rec.lease.acquire(work) {
		return fmt.Errorf("kafka: waiting for a concurrency slot: %w", work.Err())
	}
	defer rec.lease.release()

	// kotel's ctx is the record's, with the trace context and the baggage
	// read from its headers; the handler runs in work (cancelled at the
	// Shutdown deadline) with the span and the baggage carried over.
	spanCtx, span := c.tracer.WithProcessSpan(rec.r)
	defer span.End()

	bag := baggage.FromContext(spanCtx) //nolint:contextcheck // only the record's baggage is taken from it
	ctx := baggage.ContextWithBaggage(trace.ContextWithSpan(work, span), bag)

	err := call(ctx)
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}

	return err
}

// commit commits the handled messages with the work context; a failure is
// logged — the messages come again after the restart.
func (c *Consumer) commit(ctx context.Context, client *kgo.Client) {
	if err := client.CommitMarkedOffsets(ctx); err != nil {
		c.logger.WarnContext(ctx, "kafka commit failed", slog.Any("error", err))
	}
}

// sleep waits for d unless ctx is done first; it reports whether it waited.
func sleep(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()

	select {
	case <-timer.C:
		return true
	case <-ctx.Done():
		return false
	}
}

// Compile-time checks.
var (
	_ lifecycle.Starter       = (*Consumer)(nil)
	_ lifecycle.Runner        = (*Consumer)(nil)
	_ lifecycle.Healthchecker = (*Consumer)(nil)
	_ lifecycle.Namer         = (*Consumer)(nil)
)
