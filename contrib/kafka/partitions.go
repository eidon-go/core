package kafka

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/eidon-go/core/consume"
)

// Backpressure: a partition whose worker has MaxPollRecords records waiting
// is paused, and resumed once fewer than half of them (rounded up) wait, so
// that the worker still has records to handle while the next fetch is under
// way (franz-go adds a resumed partition only to the next fetch request,
// which may follow an in-flight one that waits up to kgo.FetchMaxWait).
const resumeDivisor = 2

type topicPartition struct {
	topic     string
	partition int32
}

func (tp topicPartition) kgo() map[string][]int32 {
	return map[string][]int32{tp.topic: {tp.partition}}
}

// run is the state of one Run: a worker per partition, each handling its
// partition's records in order, independent of the others. The poll loop
// only dispatches the polled records to them, so a slow partition holds up
// neither the polls nor the other partitions' fetching; their handler calls
// wait only for a Concurrency slot.
type run struct {
	c      *Consumer
	client *kgo.Client

	// stop ends the polls and every worker: cancelled by Run's stop or by
	// the first worker error. work is the handlers' context.
	stop   context.Context //nolint:containedctx // the run's stop, shared by the loop and the workers
	work   context.Context //nolint:containedctx // the handlers' context, shared by the workers
	cancel context.CancelFunc

	errMu sync.Mutex
	err   error

	// slots bounds the partitions handled at once (Concurrency).
	slots chan struct{}

	wg sync.WaitGroup

	// mu guards parts and rewinds. The loop holds it while it applies the
	// rewinds and dispatches a poll, a worker while it registers a rewind
	// and drops its queue: so no slice polled before a rewind reaches a
	// worker after it.
	mu      sync.Mutex
	parts   map[topicPartition]*partition
	rewinds map[topicPartition]kgo.EpochOffset
	// wakePoll ends the poll under way, so that the loop applies a new
	// rewind at once instead of after the next records.
	wakePoll context.CancelFunc
}

// newRun builds the run's state; stop is the run's own, cancel cancels it.
func newRun(stop, work context.Context, cancel context.CancelFunc, c *Consumer, client *kgo.Client) *run {
	return &run{ //nolint:exhaustruct_v5 // errMu, err, wg, mu and wakePoll start empty
		c:       c,
		client:  client,
		stop:    stop,
		work:    work,
		cancel:  cancel,
		slots:   make(chan struct{}, c.concurrency),
		parts:   map[topicPartition]*partition{},
		rewinds: map[topicPartition]kgo.EpochOffset{},
	}
}

// fail keeps the first error and stops the run.
func (r *run) fail(err error) {
	r.errMu.Lock()
	if r.err == nil {
		r.err = err
	}
	r.errMu.Unlock()

	r.cancel()
}

// failed returns the first error, nil if there was none.
func (r *run) failed() error {
	r.errMu.Lock()
	defer r.errMu.Unlock()

	return r.err
}

// pollContext returns the context of the next poll, derived from stop, and
// its cancel: a worker that registers a rewind cancels it, and so does a
// rewind registered already.
func (r *run) pollContext(stop context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(stop)

	r.mu.Lock()
	r.wakePoll = cancel
	pending := len(r.rewinds) > 0
	r.mu.Unlock()

	if pending {
		cancel()
	}

	return ctx, cancel
}

// dispatch applies the rewinds of the partitions paused since the last poll
// and hands each partition's records to its worker, starting it on its
// first records. The records polled for a rewound partition are dropped:
// they were fetched before the rewind and come again from the paused record.
// It runs on the loop's goroutine before AllowRebalance, so no revoke runs
// meanwhile (SetOffsets needs that).
func (r *run) dispatch(fetches kgo.Fetches) {
	r.mu.Lock()
	defer r.mu.Unlock()

	var rewound map[topicPartition]bool

	if len(r.rewinds) > 0 {
		offsets := map[string]map[int32]kgo.EpochOffset{}
		rewound = make(map[topicPartition]bool, len(r.rewinds))

		for key, offset := range r.rewinds {
			if offsets[key.topic] == nil {
				offsets[key.topic] = map[int32]kgo.EpochOffset{}
			}

			offsets[key.topic][key.partition] = offset
			rewound[key] = true
		}

		r.client.SetOffsets(offsets)
		clear(r.rewinds)
	}

	fetches.EachPartition(func(fetched kgo.FetchTopicPartition) {
		key := topicPartition{topic: fetched.Topic, partition: fetched.Partition}
		if len(fetched.Records) == 0 || rewound[key] {
			return
		}

		p := r.parts[key]
		if p == nil {
			p = r.startPartition(key)
		}

		p.push(r.client, fetched.Records)
	})
}

// startPartition starts the worker of key; r.mu is held.
func (r *run) startPartition(key topicPartition) *partition {
	stop, stopFn := context.WithCancel(r.stop)
	work, cancelWork := context.WithCancel(r.work)

	p := &partition{ //nolint:exhaustruct_v5 // mu, queue, queued, throttled, fenced and the unhandled offset start empty
		tp:         key,
		stop:       stop,
		stopFn:     stopFn,
		work:       work,
		cancelWork: cancelWork,
		lease:      lease{slots: r.slots, mu: sync.Mutex{}, held: false, forfeited: false},
		pauseAt:    r.c.maxPoll,
		resumeAt:   (r.c.maxPoll + resumeDivisor - 1) / resumeDivisor,
		wake:       make(chan struct{}, 1),
		done:       make(chan struct{}),
	}
	r.parts[key] = p

	r.wg.Go(func() {
		defer close(p.done)
		defer cancelWork()

		r.handlePartition(p)
	})

	return p
}

// handlePartition is the worker of p: it handles p's records in order until
// p is stopped.
func (r *run) handlePartition(p *partition) {
	for {
		records, ok := p.take(r.client)
		if !ok {
			return
		}

		for _, rec := range records {
			if !r.handleRecord(p, rec) {
				break
			}
		}
	}
}

// handleRecord handles one record, with the attempts the ErrorHandler and
// the redelivery policy allow (see consume.Processor), and marks it for
// commit once it is handled or skipped. It reports whether the worker goes
// on with the next record of the slice: not after a pause (the queue is
// dropped and the partition fetched again from the record), a stop (the
// record stays unmarked and comes again) or an error that stops the
// consumer.
func (r *run) handleRecord(p *partition, rec *kgo.Record) bool {
	// The slot and the stop may be ready together: the stop wins, so that a
	// stopped worker starts no message.
	if p.stop.Err() != nil || !p.lease.acquire(p.stop) || p.stop.Err() != nil {
		p.lease.release()

		return false
	}

	msg := record{r: rec, msg: messageFromRecord(rec), lease: &p.lease}
	res := r.c.proc.Process(p.stop, p.work, msg, consume.Delivery{
		Attrs: []slog.Attr{
			slog.String("topic", rec.Topic), slog.Int("partition", int(rec.Partition)),
			slog.Int64("offset", rec.Offset),
		},
		Attempts: 0,
		Deadline: time.Time{},
	})

	p.lease.release()

	switch res.Outcome {
	case consume.Handled, consume.Rejected:
		return p.mark(r.client, rec)
	case consume.Paused:
		r.pause(p, rec, res.Err)
	case consume.Abandoned, consume.Yielded: // the stop (no Deadline: no yield): unmarked, it comes again
	case consume.Stopped, consume.Requeued: // kafka has no requeue
		p.unlessFenced(func() {
			r.fail(fmt.Errorf("%w: %s[%d] offset %d: %w", ErrStopped, rec.Topic, rec.Partition, rec.Offset, res.Err))
		})
	}

	return false
}

// pause pauses the fetching of p and registers a rewind to rec, which the
// loop applies before its next dispatch, so that Resume fetches p again from
// rec; the slices p's worker has not handled yet are dropped. A fenced
// worker pauses nothing: its partition is gone.
func (r *run) pause(p *partition, rec *kgo.Record, cause error) {
	r.mu.Lock()
	p.mu.Lock()

	if p.fenced {
		p.mu.Unlock()
		r.mu.Unlock()

		return
	}

	rewind := kgo.EpochOffset{Epoch: rec.LeaderEpoch, Offset: rec.Offset}
	r.rewinds[p.tp] = rewind
	p.unhandled, p.fromMark = rewind, false
	r.client.PauseFetchPartitions(p.tp.kgo())
	r.c.addPaused(p.tp)

	// The pause by ErrorActionPause now holds the fetching instead of the
	// backpressure; the queued slices come again from rec.
	p.queue = nil
	p.queued = 0
	p.throttled = false
	p.mu.Unlock()

	if r.wakePoll != nil {
		r.wakePoll()
	}
	r.mu.Unlock()

	r.c.logger.ErrorContext(p.work, "kafka partition paused, waiting for Resume",
		slog.String("topic", rec.Topic), slog.Int("partition", int(rec.Partition)),
		slog.Int64("offset", rec.Offset), slog.Any("error", cause))
}

// revoke stops the workers of the revoked partitions and waits for them (see
// stopPartitions); the other partitions go on.
// The rewinds of the revoked partitions are dropped once their workers are
// done (a worker may still pause one): the next owner starts from the
// committed offset.
// It returns the first unhandled offset of every stopped partition that
// fetched records and whose marks do not cover it already (see
// partition.firstUnhandled), and none when the run was stopping before the
// revoke began: a stop commits only the handled messages. A stop that comes
// while the revoke waits for the workers does not change that: the
// partitions go to another member all the same.
// It also returns how many workers it stopped and how many of them ran out
// of the budget.
func (r *run) revoke(
	ctx context.Context,
	revoked map[string][]int32,
	budget revokeBudget,
) (map[string]map[int32]kgo.EpochOffset, revokeStats) {
	runStopping := r.stop.Err() != nil

	r.mu.Lock()

	var stopping []*partition

	for topic, partitions := range revoked {
		for _, partition := range partitions {
			key := topicPartition{topic: topic, partition: partition}
			if p := r.parts[key]; p != nil {
				delete(r.parts, key)

				stopping = append(stopping, p)
			}
		}
	}

	r.mu.Unlock()

	stats := r.stopPartitions(ctx, stopping, budget)

	r.mu.Lock()

	for topic, partitions := range revoked {
		for _, partition := range partitions {
			delete(r.rewinds, topicPartition{topic: topic, partition: partition})
		}
	}

	r.mu.Unlock()

	if runStopping {
		return nil, stats
	}

	return firstUnhandled(stopping), stats
}

// revokeBudget is how long a revoke waits for the workers it stops: their
// handlers' context is cancelled after cancelAfter, and the workers still
// running after abandonAfter are fenced and left behind.
type revokeBudget struct {
	cancelAfter, abandonAfter time.Duration
}

// newRevokeBudget returns the budget for ConsumerConfig.RevokeTimeout: the
// workers are left behind after revokeTimeout, capped at maxRevokeTimeout
// (also the default, for zero), and their handlers are cancelled at two
// thirds of it — by default at half and three quarters of the rebalance
// timeout.
func newRevokeBudget(revokeTimeout, rebalanceTimeout time.Duration) revokeBudget {
	abandonAfter := maxRevokeTimeout(rebalanceTimeout)
	if revokeTimeout > 0 {
		abandonAfter = min(revokeTimeout, abandonAfter)
	}

	return revokeBudget{
		cancelAfter:  abandonAfter * 2 / 3, //nolint:mnd // two thirds
		abandonAfter: abandonAfter,
	}
}

// maxRevokeTimeout is the cap of ConsumerConfig.RevokeTimeout: three
// quarters of the rebalance timeout, so that the member rejoins in time.
func maxRevokeTimeout(rebalanceTimeout time.Duration) time.Duration {
	return rebalanceTimeout * 3 / 4 //nolint:mnd // three quarters
}

// revokeStats counts the workers a revoke stopped, those whose handlers'
// context it cancelled and those it left behind.
type revokeStats struct {
	workers, cancelled, leftBehind int
}

// firstUnhandled returns the first unhandled offsets of the parts that
// fetched records, nil if none did.
func firstUnhandled(parts []*partition) map[string]map[int32]kgo.EpochOffset {
	var unhandled map[string]map[int32]kgo.EpochOffset

	for _, p := range parts {
		offset, ok := p.firstUnhandled()
		if !ok {
			continue
		}

		if unhandled == nil {
			unhandled = map[string]map[int32]kgo.EpochOffset{}
		}

		if unhandled[p.tp.topic] == nil {
			unhandled[p.tp.topic] = map[int32]kgo.EpochOffset{}
		}

		unhandled[p.tp.topic][p.tp.partition] = offset
	}

	return unhandled
}

// stopAll stops every worker and waits for them; the run is over.
func (r *run) stopAll() {
	r.cancel()
	r.wg.Wait()
}

// stopPartitions stops parts and waits for them: their waits end at once, a
// message in flight finishes. So that the rebalance does not stall the
// member's other partitions, nor wait long enough to kick the member out of
// the group, the handlers' context is cancelled after budget.cancelAfter
// (by default half the rebalance timeout), and after budget.abandonAfter
// (three quarters) the workers still running — handlers that ignore their
// context — are fenced and left behind: whatever they finish is neither
// committed nor paused, and the message comes again at the next owner,
// possibly while the handler left behind still runs. It
// resumes the partitions the backpressure paused, since franz-go keeps a
// pause across rebalances.
func (r *run) stopPartitions(ctx context.Context, parts []*partition, budget revokeBudget) revokeStats {
	if len(parts) == 0 {
		return revokeStats{} //nolint:exhaustruct_v5 // nothing stopped
	}

	for _, p := range parts {
		p.stopFn()
	}

	stats := r.awaitStopped(ctx, parts, budget)

	for _, p := range parts {
		p.unthrottle(r.client)
	}

	return stats
}

// running counts the parts whose worker has not returned yet.
func running(parts []*partition) int {
	n := 0

	for _, p := range parts {
		select {
		case <-p.done:
		default:
			n++
		}
	}

	return n
}

// awaitStopped waits for the stopped parts, cancelling their handlers'
// context and then fencing them as stopPartitions describes.
func (r *run) awaitStopped(ctx context.Context, parts []*partition, budget revokeBudget) revokeStats {
	stats := revokeStats{workers: len(parts)} //nolint:exhaustruct_v5 // counted below
	done := make(chan struct{})
	quit := make(chan struct{})

	defer close(quit) // a handler left behind may never return

	go func() {
		for _, p := range parts {
			select {
			case <-p.done:
			case <-quit:
				return
			}
		}

		close(done)
	}()

	cancelAt := time.NewTimer(budget.cancelAfter)
	defer cancelAt.Stop()

	abandonAt := time.NewTimer(budget.abandonAfter)
	defer abandonAt.Stop()

	select {
	case <-done:
	case <-cancelAt.C:
		stats.cancelled = running(parts)
		r.c.logger.WarnContext(ctx, "kafka revoke ran out of its budget, cancelling the handlers",
			slog.Duration("budget", budget.cancelAfter),
			slog.Duration("revoke_timeout", r.c.cfg.RevokeTimeout),
			slog.Int("workers", stats.cancelled))

		for _, p := range parts {
			p.cancelWork()
		}

		select {
		case <-done:
		case <-abandonAt.C:
			for _, p := range parts {
				p.fence()
			}

			// Counted after the fence: a worker that returned before it is
			// not left behind.
			stats.leftBehind = running(parts)
			r.c.logger.ErrorContext(
				ctx,
				"kafka revoke left behind handlers that did not return within the revoke budget",
				slog.Duration("budget", budget.abandonAfter),
				slog.Duration("revoke_timeout", r.c.cfg.RevokeTimeout),
				slog.Int("workers", stats.leftBehind),
			)
		}
	}

	return stats
}

// partition is the worker state of one partition. Its queue holds the
// polled slices not handled yet; it is fed by the loop and drained by the
// worker.
type partition struct {
	tp topicPartition

	// stop ends the worker's waits and the worker; work is its handlers'
	// context, cancelled only when a revoke runs out of its budget or at
	// Shutdown's deadline.
	stop       context.Context //nolint:containedctx // the worker's stop
	stopFn     context.CancelFunc
	work       context.Context //nolint:containedctx // the worker's handler context
	cancelWork context.CancelFunc

	// lease is the worker's hold on a Concurrency slot.
	lease lease

	// pauseAt and resumeAt are the queued records at which the
	// backpressure pauses the partition's fetching and resumes it (below).
	pauseAt, resumeAt int

	wake chan struct{}
	done chan struct{}

	mu     sync.Mutex
	queue  [][]*kgo.Record
	queued int // records in queue
	// throttled is set while the backpressure pauses the partition's
	// fetching (a full queue); distinct from a pause by ErrorActionPause.
	throttled bool
	// fenced is set when a revoke left the worker behind: it marks and
	// pauses nothing any more.
	fenced bool
	// unhandled is the first offset fetched and not marked, set once
	// fetched is: the first record pushed, then the offset after the last
	// marked record, or the record a pause rewinds to. The next owner of the
	// partition must start there; a revoke commits it for a partition the
	// group has no commit for (see Consumer.onRevoked).
	unhandled kgo.EpochOffset
	fetched   bool
	// fromMark is set while unhandled follows the last mark: the marks
	// commit it already.
	fromMark bool
}

// mark marks rec for commit unless the worker is fenced; it reports whether
// it did.
func (p *partition) mark(client *kgo.Client, rec *kgo.Record) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.fenced {
		return false
	}

	client.MarkCommitRecords(rec)

	p.unhandled = kgo.EpochOffset{Epoch: rec.LeaderEpoch, Offset: rec.Offset + 1}
	p.fromMark = true

	return true
}

// firstUnhandled returns the first offset fetched and not marked (see
// unhandled); false when nothing was fetched or when it follows the last
// mark, which the marks commit already.
func (p *partition) firstUnhandled() (kgo.EpochOffset, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.unhandled, p.fetched && !p.fromMark
}

func (p *partition) fence() {
	p.mu.Lock()
	p.fenced = true
	p.mu.Unlock()

	p.lease.forfeit()
}

// unlessFenced runs fn unless the worker is fenced, holding off the fence
// meanwhile.
func (p *partition) unlessFenced(fn func()) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if !p.fenced {
		fn()
	}
}

// push queues records, which must not be empty, for the worker and pauses
// the fetching of the partition once pauseAt records wait.
func (p *partition) push(client *kgo.Client, records []*kgo.Record) {
	p.mu.Lock()
	if !p.fetched {
		p.fetched = true
		p.unhandled = kgo.EpochOffset{Epoch: records[0].LeaderEpoch, Offset: records[0].Offset}
	}

	p.queue = append(p.queue, records)
	p.queued += len(records)

	if p.queued >= p.pauseAt && !p.throttled {
		p.throttled = true

		client.PauseFetchPartitions(p.tp.kgo())
	}
	p.mu.Unlock()

	select {
	case p.wake <- struct{}{}:
	default:
	}
}

// take returns the next slice, waiting for one, and resumes the fetching of
// the partition once fewer than resumeAt records wait; false once the
// worker is stopped.
func (p *partition) take(client *kgo.Client) ([]*kgo.Record, bool) {
	for {
		if p.stop.Err() != nil {
			return nil, false
		}

		p.mu.Lock()
		if len(p.queue) > 0 {
			records := p.queue[0]
			p.queue[0] = nil
			p.queue = p.queue[1:]
			p.queued -= len(records)

			if p.throttled && p.queued < p.resumeAt {
				p.throttled = false

				client.ResumeFetchPartitions(p.tp.kgo())
			}
			p.mu.Unlock()

			return records, true
		}
		p.mu.Unlock()

		select {
		case <-p.wake:
		case <-p.stop.Done():
			return nil, false
		}
	}
}

// unthrottle resumes the fetching the backpressure paused, once the worker
// has stopped.
func (p *partition) unthrottle(client *kgo.Client) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.throttled {
		p.throttled = false

		client.ResumeFetchPartitions(p.tp.kgo())
	}
}

// lease is a worker's hold on one of the Concurrency slots. The worker takes
// it for every attempt of a message and releases it while the message waits
// between attempts, so that a redelivery or transient wait holds up no other
// partition. A fenced worker forfeits it: its handler, left behind by a
// revoke, no longer counts against Concurrency, so that it cannot block the
// workers that follow it.
type lease struct {
	slots chan struct{}

	mu        sync.Mutex
	held      bool
	forfeited bool
}

// acquire takes a slot unless ctx is done first; it reports whether it holds
// one. A forfeited lease takes none.
func (l *lease) acquire(ctx context.Context) bool {
	l.mu.Lock()
	held, forfeited := l.held, l.forfeited
	l.mu.Unlock()

	switch {
	case forfeited:
		return false
	case held:
		return true
	}

	select {
	case l.slots <- struct{}{}:
	case <-ctx.Done():
		return false
	}

	l.mu.Lock()
	defer l.mu.Unlock()

	if l.forfeited {
		<-l.slots

		return false
	}

	l.held = true

	return true
}

func (l *lease) release() {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.held {
		<-l.slots

		l.held = false
	}
}

// forfeit gives the slot back for good.
func (l *lease) forfeit() {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.forfeited = true

	if l.held {
		<-l.slots

		l.held = false
	}
}
