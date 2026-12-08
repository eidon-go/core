package kafka_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.opentelemetry.io/otel/baggage"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/metric/noop"
	"go.opentelemetry.io/otel/propagation"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/eidon-go/core/consume"
	"github.com/eidon-go/core/contrib/kafka"
	"github.com/eidon-go/core/lifecycle"
	"github.com/eidon-go/core/lifecycle/lifecycletest"
	"github.com/eidon-go/core/retry"
)

func TestConsumer_Contract(t *testing.T) {
	t.Parallel()

	lifecycletest.Runner(t, func(t *testing.T) lifecycle.Runner {
		t.Helper()

		c, err := kafka.NewConsumer(consumerConfig(newCluster(t, testTopic)), newRecorder(), kafka.StopOnFailure,
			testOptions()...)
		require.NoError(t, err)

		return c
	}, lifecycletest.WithTimeout(30*time.Second))
}

func TestNewConsumer_Errors(t *testing.T) {
	t.Parallel()

	cfg := consumerConfig([]string{"localhost:9092"})

	_, err := kafka.NewConsumer(cfg, nil, kafka.StopOnFailure)
	require.ErrorIs(t, err, kafka.ErrInvalidConfig)

	var nilHandler *recorder

	_, err = kafka.NewConsumer(cfg, nilHandler, kafka.StopOnFailure)
	require.ErrorIs(t, err, kafka.ErrInvalidConfig)

	_, err = kafka.NewConsumer(cfg, newRecorder(), nil)
	require.ErrorIs(t, err, kafka.ErrInvalidConfig, "the error strategy is required")

	cfg.Group = ""
	_, err = kafka.NewConsumer(cfg, newRecorder(), kafka.StopOnFailure)
	require.ErrorIs(t, err, kafka.ErrInvalidConfig)
}

func TestConsumer_StateErrors(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)

	t.Run("Run without Start", func(t *testing.T) {
		t.Parallel()

		c, err := kafka.NewConsumer(consumerConfig(brokers), newRecorder(), kafka.StopOnFailure, testOptions()...)
		require.NoError(t, err)
		require.ErrorIs(t, c.Run(t.Context()), kafka.ErrNotStarted)
		require.NoError(t, c.Shutdown(t.Context()))
	})

	t.Run("Start twice, Start after Shutdown", func(t *testing.T) {
		t.Parallel()

		c, err := kafka.NewConsumer(consumerConfig(brokers), newRecorder(), kafka.StopOnFailure, testOptions()...)
		require.NoError(t, err)
		require.NoError(t, c.Start(t.Context()))
		require.ErrorIs(t, c.Start(t.Context()), kafka.ErrAlreadyStarted)
		require.NoError(t, c.Shutdown(t.Context()))
		require.ErrorIs(t, c.Start(t.Context()), kafka.ErrClosed)
		require.NoError(t, c.Run(t.Context()), "Run after Shutdown returns nil")
	})

	t.Run("Start fails when the cluster does not answer", func(t *testing.T) {
		t.Parallel()

		cfg := consumerConfig([]string{"127.0.0.1:1"})
		c, err := kafka.NewConsumer(cfg, newRecorder(), kafka.StopOnFailure, testOptions()...)
		require.NoError(t, err)
		require.Error(t, c.Start(t.Context()))
		require.NoError(t, c.Shutdown(t.Context()))
	})
}

func TestConsumer_HandlesInOrderAndCommits(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a", "b", "c")

	rec := newRecorder()
	c, stop := startConsumer(t, consumerConfig(brokers), rec)
	rec.waitSeen(t, "a", "b", "c")
	require.NoError(t, c.Healthcheck(t.Context()))
	require.NoError(t, stop())
	assert.Equal(t, []string{"a", "b", "c"}, rec.values())
	require.ErrorIs(t, c.Healthcheck(t.Context()), kafka.ErrNotRunning)

	// The same group goes on after the committed messages.
	produce(t, brokers, testTopic, "d")

	next := newRecorder()
	_, stopNext := startConsumer(t, consumerConfig(brokers), next)
	next.waitSeen(t, "d")
	require.NoError(t, stopNext())
	assert.Equal(t, []string{"d"}, next.values())
}

func TestConsumer_MessageFields(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)

	p := newProducer(t, brokers)

	ts := time.UnixMilli(1_700_000_000_000)
	require.NoError(t, p.Publish(t.Context(), &kafka.Message{
		Topic: testTopic, Key: []byte("k"), Value: []byte("v"), Timestamp: ts,
		Headers: []kafka.Header{{Key: "h", Value: []byte("1")}},
	}))

	got := make(chan *kafka.Message, 1)
	_, stop := startConsumer(
		t,
		consumerConfig(brokers),
		kafka.HandlerFunc(func(_ context.Context, m *kafka.Message) error {
			got <- m

			return nil
		}),
	)

	m := receive(t, got)

	require.NoError(t, stop())
	assert.Equal(t, testTopic, m.Topic)
	assert.Equal(t, int32(0), m.Partition)
	assert.Equal(t, int64(0), m.Offset)
	assert.Equal(t, []byte("k"), m.Key)
	assert.Equal(t, []byte("v"), m.Value)
	assert.Equal(t, []kafka.Header{{Key: "h", Value: []byte("1")}}, m.Headers)
	assert.True(t, ts.Equal(m.Timestamp))
}

// Stopping lets the message in flight finish on its context, commits it and
// takes no other message.
func TestConsumer_StopFinishesTheMessageInFlight(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a", "b")

	entered := make(chan struct{})
	release := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(ctx context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "a" {
			close(entered)
			<-release

			return ctx.Err() // nil: not cancelled by the stop
		}

		return nil
	}

	c, err := kafka.NewConsumer(consumerConfig(brokers), rec, kafka.StopOnFailure, testOptions()...)
	require.NoError(t, err)
	shutdownOnCleanup(t, c)
	require.NoError(t, c.Start(t.Context()))

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)

	go func() { done <- c.Run(ctx) }()

	receive(t, entered)
	cancel() // as app.App does on a signal

	close(release)
	require.NoError(t, receive(t, done))
	require.NoError(t, c.Shutdown(t.Context()))
	assert.Equal(t, []string{"a"}, rec.values())

	next := newRecorder()
	_, stop := startConsumer(t, consumerConfig(brokers), next)
	next.waitSeen(t, "b")
	require.NoError(t, stop())
	assert.Equal(t, []string{"b"}, next.values(), "a was committed")
}

// Shutdown's deadline cancels the handler's context and Run returns.
func TestConsumer_ShutdownDeadlineCancelsTheHandler(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	entered := make(chan struct{})
	handlerErr := make(chan error, 1)
	h := kafka.HandlerFunc(func(ctx context.Context, _ *kafka.Message) error {
		close(entered)
		<-ctx.Done()

		handlerErr <- ctx.Err()

		return ctx.Err()
	})

	c, err := kafka.NewConsumer(consumerConfig(brokers), h,
		func(context.Context, *kafka.Message, error) kafka.ErrorAction {
			return kafka.ErrorActionRetry
		}, testOptions()...)
	require.NoError(t, err)
	shutdownOnCleanup(t, c)
	require.NoError(t, c.Start(t.Context()))

	done := make(chan error, 1)

	go func() { done <- c.Run(t.Context()) }()

	receive(t, entered)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()

	require.ErrorIs(t, c.Shutdown(ctx), context.DeadlineExceeded)
	require.ErrorIs(t, receive(t, handlerErr), context.Canceled)
	require.NoError(t, receive(t, done))
}

func TestConsumer_RetryThenSuccess(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a", "b")

	var attempts []int

	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, call int) error {
		if string(msg.Value) == "a" && call < 3 {
			return errors.New("db is down")
		}

		return nil
	}

	policy := retry.Policy{
		MaxAttempts:  3,
		InitialDelay: time.Millisecond,
		OnRetry: func(_ context.Context, a retry.Attempt) {
			attempts = append(attempts, a.Number)
		},
	}

	_, stop := startConsumer(t, consumerConfig(brokers), rec, kafka.WithRedeliveryPolicy(policy))
	rec.waitSeen(t, "a", "b")
	require.NoError(t, stop())
	assert.Equal(t, []string{"a", "b"}, rec.values(), "order kept")
	assert.Equal(t, 3, rec.callsOf("a"))
	assert.Equal(t, []int{1, 2}, attempts)
}

// Without an ErrorHandler, a message that keeps failing stops the consumer
// once the attempts are exhausted, and is not committed.
func TestConsumer_DefaultStopsWhenRetriesAreExhausted(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a", "b", "c")

	errDown := errors.New("db is down")
	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "b" {
			return errDown
		}

		return nil
	}

	c, err := kafka.NewConsumer(consumerConfig(brokers), rec, kafka.StopOnFailure, testOptions()...)
	require.NoError(t, err)
	shutdownOnCleanup(t, c)
	require.NoError(t, c.Start(t.Context()))

	err = runToEnd(t, c)
	require.ErrorIs(t, err, kafka.ErrStopped)
	require.ErrorIs(t, err, kafka.ErrRetriesExhausted)
	require.ErrorIs(t, err, errDown)
	assert.Equal(t, 3, rec.callsOf("b"))
	assert.Equal(t, 0, rec.callsOf("c"))
	require.NoError(t, c.Shutdown(t.Context()))

	next := newRecorder()
	_, stop := startConsumer(t, consumerConfig(brokers), next)
	next.waitSeen(t, "b", "c")
	require.NoError(t, stop())
	assert.Equal(t, []string{"b", "c"}, next.values(), "a was committed, b was not")
}

func TestConsumer_PermanentErrorStopsAtOnce(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "bad")

	rec := newRecorder()
	rec.handle = func(context.Context, *kafka.Message, int) error {
		return retry.Permanent(errors.New("cannot decode"))
	}

	c, err := kafka.NewConsumer(consumerConfig(brokers), rec, kafka.StopOnFailure, testOptions()...)
	require.NoError(t, err)
	shutdownOnCleanup(t, c)
	require.NoError(t, c.Start(t.Context()))
	require.ErrorIs(t, runToEnd(t, c), kafka.ErrStopped)
	assert.Equal(t, 1, rec.callsOf("bad"))
	require.NoError(t, c.Shutdown(t.Context()))
}

// A batch franz-go will never decompress stalls its partition for good: Run
// fails instead of looking healthy.
func TestConsumer_UndecompressableBatchFailsRun(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	gzip := kafka.WithKgoOpts(kgo.ProducerBatchCompression(kgo.GzipCompression()))
	require.NoError(t, newProducer(t, brokers, gzip).Produce(t.Context(), testTopic, nil, make([]byte, 4096)))

	c, err := kafka.NewConsumer(consumerConfig(brokers), newRecorder(), kafka.StopOnFailure,
		testOptions(kafka.WithKgoOpts(kgo.MaxDecompressBatchBytes(64)))...)
	require.NoError(t, err)
	shutdownOnCleanup(t, c)
	require.NoError(t, c.Start(t.Context()))

	err = runToEnd(t, c)
	require.ErrorIs(t, err, kgo.ErrMaxDecompress)
	require.ErrorContains(t, err, "kafka: fetch "+testTopic+"[0]")
}

func TestConsumer_SkipCommits(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "bad", "good")

	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "bad" {
			return errors.New("invalid")
		}

		return nil
	}

	skip := func(context.Context, *kafka.Message, error) kafka.ErrorAction {
		return kafka.ErrorActionSkip
	}

	_, stop := startConsumerOnError(t, consumerConfig(brokers), rec, skip)
	rec.waitSeen(t, "good")
	require.NoError(t, stop())
	assert.Equal(t, 1, rec.callsOf("bad"))

	produce(t, brokers, testTopic, "next")

	next := newRecorder()
	_, stopNext := startConsumer(t, consumerConfig(brokers), next)
	next.waitSeen(t, "next")
	require.NoError(t, stopNext())
	assert.Equal(t, []string{"next"}, next.values())
}

func TestConsumer_PauseAndResume(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a", "bad", "c")

	var fixed atomic.Bool

	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "bad" && !fixed.Load() {
			return errors.New("invalid")
		}

		return nil
	}

	pause := func(context.Context, *kafka.Message, error) kafka.ErrorAction { return kafka.ErrorActionPause }

	c, stop := startConsumerOnError(t, consumerConfig(brokers), rec, pause)

	require.Eventually(t, func() bool { return errors.Is(c.Healthcheck(t.Context()), kafka.ErrPaused) },
		waitFor, 10*time.Millisecond)
	assert.Equal(t, []string{"a"}, rec.values(), "the partition stops at the paused message")
	assert.Zero(t, rec.callsOf("c"))

	fixed.Store(true)
	c.Resume()

	rec.waitSeen(t, "c")
	require.NoError(t, c.Healthcheck(t.Context()))
	require.NoError(t, stop())
	assert.Equal(t, []string{"a", "bad", "c"}, rec.values(), "fetched again from the paused message")
	assert.Equal(t, 2, rec.callsOf("bad"))
}

// A rebalance resumes the revoked partitions a pause held: with an eager
// balancer every partition is revoked when a second member joins, so the
// first one reports no pause afterwards and the paused message is handled
// again by whichever member gets the partition.
func TestConsumer_RevokeResumesPausedPartitions(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a", "bad", "c")

	var fixed atomic.Bool

	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "bad" && !fixed.Load() {
			return errors.New("invalid")
		}

		return nil
	}

	pause := func(context.Context, *kafka.Message, error) kafka.ErrorAction { return kafka.ErrorActionPause }
	eager := kafka.WithKgoOpts(kgo.Balancers(kgo.RangeBalancer()))

	first, stopFirst := startConsumerOnError(t, consumerConfig(brokers), rec, pause, eager)

	require.Eventually(t, func() bool { return errors.Is(first.Healthcheck(t.Context()), kafka.ErrPaused) },
		waitFor, 10*time.Millisecond)

	fixed.Store(true)

	_, stopSecond := startConsumerOnError(t, consumerConfig(brokers), rec, pause, eager)

	rec.waitSeen(t, "c")
	require.Eventually(t, func() bool { return !errors.Is(first.Healthcheck(t.Context()), kafka.ErrPaused) },
		waitFor, 10*time.Millisecond)

	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())
}

// With Concurrency 2, a partition whose handler waits does not hold up the
// other one.
func TestConsumer_ConcurrentPartitions(t *testing.T) {
	t.Parallel()

	brokers := newPartitionedCluster(t, 2)
	produceTo(t, brokers, 0, "slow")
	produceTo(t, brokers, 1, "fast")

	fastDone := make(chan struct{})
	handled := make(chan string, 2)

	cfg := consumerConfig(brokers)
	cfg.Concurrency = 2

	_, stop := startConsumer(t, cfg, kafka.HandlerFunc(func(ctx context.Context, msg *kafka.Message) error {
		if string(msg.Value) == "slow" {
			select {
			case <-fastDone: // only reachable while the other partition is handled meanwhile
			case <-ctx.Done():
				return ctx.Err()
			}
		} else {
			close(fastDone)
		}

		handled <- string(msg.Value)

		return nil
	}))

	assert.ElementsMatch(t, []string{"fast", "slow"}, []string{receive(t, handled), receive(t, handled)})
	require.NoError(t, stop())
}

func TestConsumer_HandlerPanicGoesToTheErrorHandler(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	got := make(chan error, 1)
	h := kafka.HandlerFunc(func(context.Context, *kafka.Message) error { panic("boom") })

	_, stop := startConsumerOnError(t, consumerConfig(brokers), h,
		func(_ context.Context, _ *kafka.Message, err error) kafka.ErrorAction {
			got <- err

			return kafka.ErrorActionSkip
		})

	require.ErrorContains(t, receive(t, got), "kafka: handler panicked: boom")
	require.NoError(t, stop())
}

func TestConsumer_ErrorHandlerPanicStops(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	h := kafka.HandlerFunc(func(context.Context, *kafka.Message) error { return errors.New("failed") })
	c, err := kafka.NewConsumer(consumerConfig(brokers), h,
		func(context.Context, *kafka.Message, error) kafka.ErrorAction { panic("boom") }, testOptions()...)
	require.NoError(t, err)
	shutdownOnCleanup(t, c)
	require.NoError(t, c.Start(t.Context()))
	require.ErrorIs(t, runToEnd(t, c), kafka.ErrStopped)
	require.NoError(t, c.Shutdown(t.Context()))
}

// A stop during a redelivery delay ends the wait at once; the message is not
// committed.
func TestConsumer_StopDuringRedeliveryDelay(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	failed := make(chan struct{}, 10)
	rec := newRecorder()
	rec.handle = func(_ context.Context, _ *kafka.Message, call int) error {
		if call == 1 {
			failed <- struct{}{}

			return errors.New("transient")
		}

		return nil
	}

	slow := kafka.WithRedeliveryPolicy(
		retry.Policy{MaxAttempts: retry.Forever, InitialDelay: time.Hour},
	)
	_, stop := startConsumer(t, consumerConfig(brokers), rec, slow)

	receive(t, failed)

	start := time.Now()

	require.NoError(t, stop())
	assert.Less(t, time.Since(start), 5*time.Second)

	next := newRecorder()
	_, stopNext := startConsumer(t, consumerConfig(brokers), next)
	next.waitSeen(t, "a")
	require.NoError(t, stopNext())
}

func TestConsumer_DeadLetter(t *testing.T) {
	t.Parallel()

	const dlt = "orders.dlt"

	brokers := newCluster(t, testTopic, dlt)
	produce(t, brokers, testTopic, "bad", "good")

	p := newProducer(t, brokers)

	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "bad" {
			return errors.New("invalid order")
		}

		return nil
	}

	_, stop := startConsumerOnError(t, consumerConfig(brokers), rec, kafka.DeadLetter(p, dlt))
	rec.waitSeen(t, "good")
	require.NoError(t, stop())
	assert.Equal(t, 3, rec.callsOf("bad"), "retried before dead-lettering")

	records := readAll(t, brokers, dlt, 1)
	require.Len(t, records, 1)
	assert.Equal(t, []byte("bad"), records[0].Value)

	headers := map[string]string{}
	for _, h := range records[0].Headers {
		headers[h.Key] = string(h.Value)
	}

	assert.Equal(t, testTopic, headers[kafka.HeaderDLTOriginalTopic])
	assert.Equal(t, "0", headers[kafka.HeaderDLTOriginalPartition])
	assert.Equal(t, "0", headers[kafka.HeaderDLTOriginalOffset])
	assert.Contains(t, headers[kafka.HeaderDLTError], "invalid order")
	assert.Contains(t, headers[kafka.HeaderDLTError], kafka.ErrRetriesExhausted.Error())
}

// The handler runs in a process span, child of the publisher's trace.
func TestConsumer_ProcessSpan(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	exporter := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	tracing := []kafka.Option{kafka.WithTracerProvider(tp), kafka.WithPropagators(propagation.TraceContext{})}

	// The producer gets its providers from WithTelemetry, the consumer one by one.
	p := newProducer(t, brokers, kafka.WithTelemetry(nil), kafka.WithTelemetry(telemetry{tp: tp}))

	ctx, parent := tp.Tracer("test").Start(t.Context(), "request")
	require.NoError(t, p.Produce(ctx, testTopic, nil, []byte("a")))
	parent.End()

	got := make(chan trace.SpanContext, 1)
	_, stop := startConsumer(
		t,
		consumerConfig(brokers),
		kafka.HandlerFunc(func(ctx context.Context, _ *kafka.Message) error {
			got <- trace.SpanContextFromContext(ctx)

			return nil
		}),
		tracing...)

	sc := receive(t, got)

	require.NoError(t, stop())
	assert.Equal(t, parent.SpanContext().TraceID(), sc.TraceID(), "trace continues from the publisher")

	spans := exporter.GetSpans()
	names := make([]string, 0, len(spans))

	for _, s := range spans {
		names = append(names, s.Name)
	}

	assert.Contains(t, names, testTopic+" publish")
	assert.Contains(t, names, testTopic+" process")
}

// The baggage of the publisher reaches the handler.
func TestConsumer_HandlerGetsBaggage(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	props := kafka.WithPropagators(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{}, propagation.Baggage{}))

	p := newProducer(t, brokers, props)

	tenant, err := baggage.NewMember("tenant", "acme")
	require.NoError(t, err)

	bag, err := baggage.New(tenant)
	require.NoError(t, err)

	require.NoError(t, p.Produce(baggage.ContextWithBaggage(t.Context(), bag), testTopic, nil, []byte("a")))

	got := make(chan string, 1)
	_, stop := startConsumer(t, consumerConfig(brokers),
		kafka.HandlerFunc(func(ctx context.Context, _ *kafka.Message) error {
			got <- baggage.FromContext(ctx).Member("tenant").Value()

			return nil
		}),
		props)

	assert.Equal(t, "acme", receive(t, got))
	require.NoError(t, stop())
}

// telemetry stands in for the Provider of the otel module.
type telemetry struct{ tp trace.TracerProvider }

func (t telemetry) TracerProvider() trace.TracerProvider { return t.tp }

func (telemetry) MeterProvider() metric.MeterProvider { return noop.NewMeterProvider() }

func (telemetry) Propagators() propagation.TextMapPropagator { return propagation.TraceContext{} }

// countingOnError skips and counts the messages it is asked about.
func countingOnError(asked *atomic.Int32) kafka.ErrorHandler {
	return func(context.Context, *kafka.Message, error) kafka.ErrorAction {
		asked.Add(1)

		return kafka.ErrorActionSkip
	}
}

// A transient error of a dependency is waited out: the ErrorHandler is not
// asked and the message is handled once the dependency is back.
func TestConsumer_TransientErrorIsWaitedOut(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	rec := newRecorder()
	rec.handle = func(_ context.Context, _ *kafka.Message, call int) error {
		if call <= 3 {
			return consume.Transient(errors.New("db down"))
		}

		return nil
	}

	var asked atomic.Int32

	_, stop := startConsumerOnError(t, consumerConfig(brokers), rec, countingOnError(&asked),
		kafka.WithTransientPolicy(retry.Policy{MaxAttempts: retry.Forever, InitialDelay: time.Millisecond}))
	rec.waitSeen(t, "a")
	require.NoError(t, stop())

	assert.Equal(t, 4, rec.callsOf("a"))
	assert.Zero(t, asked.Load(), "a transient error is not the message's fault")
}

// shortFetchWait is for tests whose one-record polls pause partitions for
// backpressure all the time: franz-go adds a resumed partition only to the
// next fetch request, after the in-flight one, which waits up to
// FetchMaxWait (5s) when the other partitions have no data.
func shortFetchWait() kafka.Option {
	return kafka.WithKgoOpts(kgo.FetchMaxWait(50 * time.Millisecond))
}

// A partition whose handler waits holds up neither the polls nor the other
// partition: one record per poll, the fast partition is handled to its end
// while the slow one still waits for it.
func TestConsumer_SlowPartitionDoesNotHoldUpTheOthers(t *testing.T) {
	t.Parallel()

	brokers := newPartitionedCluster(t, 2)
	produceTo(t, brokers, 0, "slow")
	produceTo(t, brokers, 1, "f1", "f2", "f3", "f4", "f5")

	// The fast partition starts only once "slow" waits, and "slow" waits
	// until the fast partition is done: so all of it ran meanwhile.
	slowWaits := make(chan struct{})
	fastDone := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(ctx context.Context, msg *kafka.Message, _ int) error {
		switch string(msg.Value) {
		case "slow":
			close(slowWaits)

			select {
			case <-fastDone:
			case <-ctx.Done():
				return ctx.Err()
			}
		case "f1":
			select {
			case <-slowWaits:
			case <-ctx.Done():
				return ctx.Err()
			}
		case "f5":
			close(fastDone)
		}

		return nil
	}

	cfg := consumerConfig(brokers)
	cfg.Concurrency = 2
	cfg.MaxPollRecords = 1

	// "slow" returns only once f5 was handled, so seeing it proves that the
	// fast partition went on meanwhile.
	_, stop := startConsumer(t, cfg, rec, shortFetchWait())
	rec.waitSeen(t, "slow", "f1", "f2", "f3", "f4", "f5")
	require.NoError(t, stop())

	assert.Equal(t, []string{"f1", "f2", "f3", "f4", "f5"}, withPrefix(rec.values(), "f"), "in partition order")
}

// withPrefix returns the values with the given prefix, in order.
func withPrefix(values []string, prefix string) []string {
	var out []string

	for _, v := range values {
		if strings.HasPrefix(v, prefix) {
			out = append(out, v)
		}
	}

	return out
}

// Concurrency bounds the partitions handled at once, while each keeps its
// order.
func TestConsumer_ConcurrencyBoundsThePartitions(t *testing.T) {
	t.Parallel()

	brokers := newPartitionedCluster(t, 3)
	for p := range int32(3) {
		produceTo(t, brokers, p, fmt.Sprintf("p%d-1", p), fmt.Sprintf("p%d-2", p), fmt.Sprintf("p%d-3", p))
	}

	var running, most atomic.Int32

	rec := newRecorder()
	rec.handle = func(context.Context, *kafka.Message, int) error {
		n := running.Add(1)
		defer running.Add(-1)

		for {
			m := most.Load()
			if n <= m || most.CompareAndSwap(m, n) {
				break
			}
		}

		runtime.Gosched()

		return nil
	}

	cfg := consumerConfig(brokers)
	cfg.Concurrency = 1

	_, stop := startConsumer(t, cfg, rec)
	rec.waitSeen(t, "p0-1", "p0-2", "p0-3", "p1-1", "p1-2", "p1-3", "p2-1", "p2-2", "p2-3")
	require.NoError(t, stop())

	assert.Equal(t, int32(1), most.Load(), "one partition at a time")

	for p := range 3 {
		assert.Equal(t, []string{fmt.Sprintf("p%d-1", p), fmt.Sprintf("p%d-2", p), fmt.Sprintf("p%d-3", p)},
			withPrefix(rec.values(), fmt.Sprintf("p%d-", p)))
	}
}

// With Concurrency 1, a message waiting between its attempts (here for a
// transient error) holds no slot: the other partition is handled meanwhile.
func TestConsumer_WaitsBetweenAttemptsHoldNoSlot(t *testing.T) {
	t.Parallel()

	brokers := newPartitionedCluster(t, 2)
	produceTo(t, brokers, 0, "down")
	produceTo(t, brokers, 1, "other")

	// "other" is handled only after the first transient failure of "down",
	// and "down" recovers only after "other": so "other" ran while "down"
	// waited between its attempts.
	downFailed := make(chan struct{})
	otherDone := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, call int) error {
		switch string(msg.Value) {
		case "down":
			if call == 1 {
				close(downFailed)
			}

			select {
			case <-otherDone:
				return nil
			default:
				return consume.Transient(errors.New("db down"))
			}
		case "other": // waits between attempts too, holding no slot meanwhile
			select {
			case <-downFailed:
				close(otherDone)
			default:
				return consume.Transient(errors.New("not yet"))
			}
		}

		return nil
	}

	cfg := consumerConfig(brokers)
	cfg.Concurrency = 1

	_, stop := startConsumer(t, cfg, rec,
		kafka.WithTransientPolicy(retry.Policy{MaxAttempts: retry.Forever, InitialDelay: 10 * time.Millisecond}))
	rec.waitSeen(t, "down", "other")
	require.NoError(t, stop())
}

// Polls that outrun the handler pause the partition's fetching until its
// worker catches up: every record is handled once, in order, and committed.
func TestConsumer_BackpressureKeepsOrder(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)

	values := make([]string, 30)
	for i := range values {
		values[i] = strconv.Itoa(i)
	}

	produce(t, brokers, testTopic, values...)

	first := make(chan struct{})
	release := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(ctx context.Context, msg *kafka.Message, _ int) error {
		if string(msg.Value) == "0" {
			close(first)

			select {
			case <-release: // the polls go on and fill the queue meanwhile
			case <-ctx.Done():
				return ctx.Err()
			}
		}

		return nil
	}

	cfg := consumerConfig(brokers)
	cfg.MaxPollRecords = 1

	_, stop := startConsumer(t, cfg, rec, shortFetchWait())

	receive(t, first)
	close(release)
	rec.waitSeen(t, values...)
	require.NoError(t, stop())
	assert.Equal(t, values, rec.values(), "each once, in order")

	produce(t, brokers, testTopic, "next")

	next := newRecorder()
	_, stopNext := startConsumer(t, consumerConfig(brokers), next)
	next.waitSeen(t, "next")
	require.NoError(t, stopNext())
	assert.Equal(t, []string{"next"}, next.values(), "all were committed")
}

// When a member loses its partition, it waits for the message in flight
// only within a budget (half the rebalance timeout): then the
// handler's context is cancelled, the message stays uncommitted and is
// handled again by the partition's next owner. A second member joining with
// an eager balancer revokes the partition; with a heartbeat slower than the
// rebalance timeout the first member is kicked out instead and loses it.
func TestConsumer_PartitionLeavesCancelTheHandlerPastTheBudget(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts []kgo.Opt
	}{
		{
			name: "revoked",
			opts: []kgo.Opt{kgo.RebalanceTimeout(4 * time.Second), kgo.HeartbeatInterval(100 * time.Millisecond)},
		},
		{
			name: "lost",
			opts: []kgo.Opt{kgo.RebalanceTimeout(400 * time.Millisecond), kgo.HeartbeatInterval(3 * time.Second)},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			brokers := newCluster(t, testTopic)
			produce(t, brokers, testTopic, "a")

			entered := make(chan struct{})
			cancelled := make(chan struct{})
			rec := newRecorder()
			rec.handle = func(ctx context.Context, _ *kafka.Message, call int) error {
				if call == 1 {
					close(entered)
					<-ctx.Done() // a handler that only the cancel ends
					close(cancelled)

					return ctx.Err()
				}

				return nil
			}

			opts := []kafka.Option{kafka.WithKgoOpts(append(tt.opts, kgo.Balancers(kgo.RangeBalancer()))...)}
			logs := &logRecorder{}

			_, stopFirst := startConsumer(t, consumerConfig(brokers), rec,
				append(opts, kafka.WithLogger(slog.New(logs)))...)
			receive(t, entered)

			_, stopSecond := startConsumer(t, consumerConfig(brokers), rec, opts...)

			receive(t, cancelled)
			rec.waitSeen(t, "a")
			require.NoError(t, stopSecond())
			require.NoError(t, stopFirst())

			assert.Equal(t, 2, rec.callsOf("a"), "handled again by the next owner")
			assert.Positive(t, logs.count("kafka revoke ran out of its budget, cancelling the handlers"))
		})
	}
}

// A handler that ignores its context does not hold a revoke past three
// quarters of the rebalance timeout: the revoke leaves it behind, and the
// partition's next owner handles the message meanwhile.
func TestConsumer_RevokeLeavesBehindAHandlerThatIgnoresItsContext(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	testCtx := t.Context()
	entered := make(chan struct{})
	release := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(_ context.Context, _ *kafka.Message, call int) error {
		if call == 1 {
			close(entered)

			select { // not the handler's ctx
			case <-release:
			case <-testCtx.Done():
			}
		}

		return nil
	}

	opts := []kafka.Option{kafka.WithKgoOpts(kgo.Balancers(kgo.RangeBalancer()),
		kgo.RebalanceTimeout(4*time.Second), kgo.HeartbeatInterval(100*time.Millisecond))}
	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, consumerConfig(brokers), rec, append(opts, kafka.WithLogger(slog.New(logs)))...)
	receive(t, entered)

	_, stopSecond := startConsumer(t, consumerConfig(brokers), rec, opts...)

	rec.waitSeen(t, "a") // the second call: the first one still blocks
	close(release)
	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Positive(t, logs.count(leftBehindLog))
}

const leftBehindLog = "kafka revoke left behind handlers that did not return within the revoke budget"

// logRecorder is a slog.Handler that keeps the records logged.
type logRecorder struct {
	mu   sync.Mutex
	msgs []string
	recs []slog.Record
}

func (*logRecorder) Enabled(context.Context, slog.Level) bool { return true }

func (l *logRecorder) Handle(_ context.Context, r slog.Record) error {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.msgs = append(l.msgs, r.Message)
	l.recs = append(l.recs, r.Clone())

	return nil
}

func (l *logRecorder) WithAttrs([]slog.Attr) slog.Handler { return l }

func (l *logRecorder) WithGroup(string) slog.Handler { return l }

func (l *logRecorder) count(msg string) int {
	l.mu.Lock()
	defer l.mu.Unlock()

	n := 0

	for _, m := range l.msgs {
		if m == msg {
			n++
		}
	}

	return n
}

// last returns the last record logged with msg and its attributes.
func (l *logRecorder) last(msg string) (slog.Record, map[string]slog.Value, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	for _, r := range slices.Backward(l.recs) {
		if r.Message != msg {
			continue
		}

		attrs := map[string]slog.Value{}

		r.Attrs(func(a slog.Attr) bool {
			attrs[a.Key] = a.Value

			return true
		})

		return r, attrs, true
	}

	return slog.Record{}, nil, false
}

const unhandledCommitLog = "kafka revoke committed the first unhandled offset of a partition with no commit"

// groupOpts are a fast heartbeat, so that the first member learns of a
// rebalance at once, and no autocommit tick, so that only the revoke
// commits (a tick could commit the SetOffsets of a pause meanwhile).
func groupOpts(extra ...kgo.Opt) kafka.Option {
	return kafka.WithKgoOpts(append([]kgo.Opt{
		kgo.HeartbeatInterval(100 * time.Millisecond), kgo.AutoCommitInterval(time.Hour),
	}, extra...)...)
}

// rebalanceOpts are groupOpts with an eager balancer, so that a second
// member joining revokes every partition.
func rebalanceOpts() kafka.Option {
	return groupOpts(kgo.Balancers(kgo.RangeBalancer()))
}

// waitForever is a transient policy whose wait only a stop or a revoke ends.
func waitForever() kafka.Option {
	return kafka.WithTransientPolicy(retry.Policy{MaxAttempts: retry.Forever, InitialDelay: time.Hour})
}

// With OffsetNewest, a record the first member fetched and did not finish —
// paused, or waiting on a transient error — is handled by the partition's
// next owner after a revoke, although the partition had no commit: the
// revoke commits its offset. Whichever member the partition goes to, it
// starts from that record and not at the end of the log.
func TestConsumer_RevokeCommitsTheFirstUnhandledOffsetWithoutACommit(t *testing.T) {
	t.Parallel()

	pause := func(context.Context, *kafka.Message, error) kafka.ErrorAction { return kafka.ErrorActionPause }

	tests := []struct {
		name    string
		onError kafka.ErrorHandler
		fail    error
		opts    []kafka.Option
	}{
		{name: "paused", onError: pause, fail: errors.New("invalid")},
		{
			name:    "transient wait",
			onError: kafka.StopOnFailure,
			fail:    consume.Transient(errors.New("db down")),
			opts:    []kafka.Option{waitForever()},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			brokers := newCluster(t, testTopic)
			cfg := consumerConfig(brokers)
			cfg.Offset = kafka.OffsetNewest

			var (
				first atomic.Pointer[string]
				fixed atomic.Bool
			)

			entered := make(chan struct{})
			rec := newRecorder()
			rec.seen = make(chan string, 1000) // every record produced below is handled in the end
			rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
				v := string(msg.Value)
				if first.CompareAndSwap(nil, &v) {
					close(entered)
				}

				if v == *first.Load() && !fixed.Load() {
					return tt.fail
				}

				return nil
			}

			opts := append([]kafka.Option{rebalanceOpts()}, tt.opts...)
			logs := &logRecorder{}

			_, stopFirst := startConsumerOnError(t, cfg, rec, tt.onError,
				append(opts, kafka.WithLogger(slog.New(logs)))...)
			produceUntil(t, brokers, 0, "a", entered)

			fixed.Store(true)

			_, stopSecond := startConsumerOnError(t, cfg, rec, tt.onError, opts...)

			rec.waitSeen(t, *first.Load())
			require.NoError(t, stopSecond())
			require.NoError(t, stopFirst())

			assert.Equal(t, 2, rec.callsOf(*first.Load()), "handled again by the next owner")
			assert.Positive(t, logs.count(unhandledCommitLog))
		})
	}
}

// A partition with a commit keeps it: the revoke commits no unhandled
// offset, and the next owner reads the unfinished record again from the
// commit.
func TestConsumer_RevokeKeepsAnEarlierCommit(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	setup := newRecorder()
	_, stopSetup := startConsumer(t, consumerConfig(brokers), setup)
	setup.waitSeen(t, "a")
	require.NoError(t, stopSetup()) // commits after "a"

	produce(t, brokers, testTopic, "b")

	cfg := consumerConfig(brokers)
	cfg.Offset = kafka.OffsetNewest

	var fixed atomic.Bool

	entered := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(_ context.Context, msg *kafka.Message, call int) error {
		if string(msg.Value) == "b" && call == 1 {
			close(entered)
		}

		if string(msg.Value) == "b" && !fixed.Load() {
			return consume.Transient(errors.New("db down"))
		}

		return nil
	}

	opts := []kafka.Option{rebalanceOpts(), waitForever()}
	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, rec, append(opts, kafka.WithLogger(slog.New(logs)))...)
	receive(t, entered)

	fixed.Store(true)

	_, stopSecond := startConsumer(t, cfg, rec, opts...)

	rec.waitSeen(t, "b")
	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Zero(t, rec.callsOf("a"), "started from the commit")
	assert.Equal(t, 2, rec.callsOf("b"), "handled again by the next owner")
	assert.Zero(t, logs.count(unhandledCommitLog))
}

// A lost partition commits nothing, also no unhandled offset: another member
// may own it already. With OffsetNewest and no commit, the next owner starts
// at the end of the log.
//
// The commit of a member kicked out of the group fails anyway, so the record
// would not be read again either way: what this test guards is the log
// assertion, that onLost does not try to commit the unhandled offset.
func TestConsumer_LostPartitionCommitsNoUnhandledOffset(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	cfg := consumerConfig(brokers)
	cfg.Offset = kafka.OffsetNewest

	var (
		first   atomic.Pointer[string]
		zSeen   atomic.Bool
		entered = make(chan struct{})
		gotZ    = make(chan struct{})
	)

	cancelled := make(chan struct{})
	rec := newRecorder()
	rec.seen = make(chan string, 1000)
	rec.handle = func(ctx context.Context, msg *kafka.Message, _ int) error {
		v := string(msg.Value)

		switch {
		case first.CompareAndSwap(nil, &v):
			close(entered)
			<-ctx.Done() // a handler that only the cancel of the lost partition ends
			close(cancelled)

			return ctx.Err()
		case strings.HasPrefix(v, "z") && zSeen.CompareAndSwap(false, true):
			close(gotZ)
		}

		return nil
	}

	// A heartbeat slower than the rebalance timeout: the first member is
	// kicked out of the group and loses the partition.
	opts := []kafka.Option{kafka.WithKgoOpts(kgo.Balancers(kgo.RangeBalancer()),
		kgo.RebalanceTimeout(400*time.Millisecond), kgo.HeartbeatInterval(3*time.Second))}
	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, rec, append(opts, kafka.WithLogger(slog.New(logs)))...)
	produceUntil(t, brokers, 0, "a", entered)

	_, stopSecond := startConsumer(t, cfg, rec, opts...)

	receive(t, cancelled)
	produceUntil(t, brokers, 0, "z", gotZ)
	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Equal(t, 1, rec.callsOf(*first.Load()), "not read again: nothing was committed")
	assert.Zero(t, logs.count(unhandledCommitLog))
}

// twoPartitionGroup returns a cluster whose testTopic has two partitions:
// testGroup has a commit for partition 0 (after "c0") and none for
// partition 1.
func twoPartitionGroup(t *testing.T) []string {
	t.Helper()

	brokers := newPartitionedCluster(t, 2)
	produceTo(t, brokers, 0, "c0")

	setup := newRecorder()
	_, stop := startConsumer(t, consumerConfig(brokers), setup)
	setup.waitSeen(t, "c0")
	require.NoError(t, stop())

	return brokers
}

// firsts remembers the first record each of two partitions handed a handler.
type firsts struct {
	values  [2]atomic.Pointer[string]
	entered [2]chan struct{}
}

func newFirsts() *firsts {
	return &firsts{entered: [2]chan struct{}{make(chan struct{}), make(chan struct{})}}
}

// isFirst reports whether msg is the first record of its partition,
// remembering it if none was seen yet.
func (f *firsts) isFirst(msg *kafka.Message) bool {
	v := string(msg.Value)
	if f.values[msg.Partition].CompareAndSwap(nil, &v) {
		close(f.entered[msg.Partition])
	}

	return *f.values[msg.Partition].Load() == v
}

func (f *firsts) of(partition int32) string { return *f.values[partition].Load() }

// With the default cooperative balancer a second member joining takes one
// of the first member's two partitions. Its first record, on which the first
// member waits, is handled by the second member: partition 1, which had no
// commit, gets the first unhandled offset committed; partition 0 keeps its
// commit, which is that record's offset already.
func TestConsumer_CooperativeRevokeCommitsTheFirstUnhandledOffset(t *testing.T) {
	t.Parallel()

	brokers := twoPartitionGroup(t)
	cfg := consumerConfig(brokers)
	cfg.Offset = kafka.OffsetNewest

	f := newFirsts()
	first := newRecorder() // waits on the first record of each partition until its revoke
	first.seen = make(chan string, 1000)
	first.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if f.isFirst(msg) {
			return consume.Transient(errors.New("db down"))
		}

		return nil
	}

	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, first, groupOpts(), waitForever(), kafka.WithLogger(slog.New(logs)))
	produceUntil(t, brokers, 0, "p0-", f.entered[0])
	produceUntil(t, brokers, 1, "p1-", f.entered[1])

	second := newRecorder()
	second.seen = make(chan string, 1000)
	_, stopSecond := startConsumer(t, cfg, second, groupOpts())

	moved := receive(t, second.seen)
	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	partition := int32(0)
	if strings.HasPrefix(moved, "p1-") {
		partition = 1
	}

	assert.Equal(t, f.of(partition), moved, "the next owner starts at the first unhandled record")
	assert.Equal(
		t,
		int(partition),
		logs.count(unhandledCommitLog),
		"committed only for partition 1, which had no commit",
	)
}

// An eager revoke of two partitions, one with a commit and one without,
// commits the first unhandled offset of the one without only; the first
// records of both are handled again by their next owners.
func TestConsumer_RevokeCommitsOnlyThePartitionsWithoutACommit(t *testing.T) {
	t.Parallel()

	brokers := twoPartitionGroup(t)
	cfg := consumerConfig(brokers)
	cfg.Offset = kafka.OffsetNewest

	var fixed atomic.Bool

	f := newFirsts()
	rec := newRecorder()
	rec.seen = make(chan string, 1000)
	rec.handle = func(_ context.Context, msg *kafka.Message, _ int) error {
		if f.isFirst(msg) && !fixed.Load() {
			return consume.Transient(errors.New("db down"))
		}

		return nil
	}

	opts := []kafka.Option{rebalanceOpts(), waitForever()}
	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, rec, append(opts, kafka.WithLogger(slog.New(logs)))...)
	produceUntil(t, brokers, 0, "p0-", f.entered[0])
	produceUntil(t, brokers, 1, "p1-", f.entered[1])

	fixed.Store(true)

	_, stopSecond := startConsumer(t, cfg, rec, opts...)

	rec.waitSeen(t, f.of(0), f.of(1))
	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Equal(t, 2, rec.callsOf(f.of(0)), "handled again from the commit")
	assert.Equal(t, 2, rec.callsOf(f.of(1)), "handled again from the committed first unhandled offset")
	assert.Equal(t, 1, logs.count(unhandledCommitLog), "partition 0 keeps its commit")
}

const revokeDoneLog = "kafka revoke done"

// With a short RevokeTimeout, a cooperative revoke whose handler waits for
// its context ends within RevokeTimeout (the cancel comes at two thirds of
// it), not at half the rebalance timeout (30s by default, beyond waitFor):
// the partition the member keeps is polled again, and a record produced to
// it after the cancel is handled by the member. The message in flight on the
// revoked partition comes again at its next owner, and the revoke is logged
// at Info.
func TestConsumer_RevokeTimeoutShortensTheStall(t *testing.T) {
	t.Parallel()

	// Cancel at 1s; the handler has 500ms more before it would be left behind.
	const revokeTimeout = 1500 * time.Millisecond

	brokers := twoPartitionGroup(t)
	cfg := consumerConfig(brokers)
	cfg.Concurrency = 2 // the first records of both partitions are in flight at once
	cfg.RevokeTimeout = revokeTimeout

	f := newFirsts()
	cancelled := [2]chan struct{}{make(chan struct{}), make(chan struct{})}
	released := make(chan struct{})
	first := newRecorder()
	first.seen = make(chan string, 1000)
	first.handle = func(ctx context.Context, msg *kafka.Message, call int) error {
		if !f.isFirst(msg) || call > 1 {
			return nil
		}

		select {
		case <-ctx.Done(): // the revoked partition: only the cancel ends it
			close(cancelled[msg.Partition])

			return ctx.Err()
		case <-released: // the retained one, once the other was cancelled
			return nil
		}
	}

	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, first, groupOpts(), kafka.WithLogger(slog.New(logs)))
	produceUntil(t, brokers, 0, "p0-", f.entered[0])
	produceUntil(t, brokers, 1, "p1-", f.entered[1])

	second := newRecorder()
	second.seen = make(chan string, 1000)
	_, stopSecond := startConsumer(t, cfg, second, groupOpts())

	var revoked int32

	select {
	case <-cancelled[0]:
	case <-cancelled[1]:
		revoked = 1
	case <-time.After(waitFor):
		require.FailNow(t, "no handler cancelled")
	}

	close(released)

	retained := 1 - revoked
	produceTo(t, brokers, retained, "fresh")
	first.waitSeen(t, "fresh") // polled after the revoke
	second.waitSeen(t, f.of(revoked))

	rec, attrs, ok := logs.last(revokeDoneLog)
	require.True(t, ok)

	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Equal(t, slog.LevelInfo, rec.Level, "a handler was cancelled")
	assert.GreaterOrEqual(t, attrs["duration"].Duration(), revokeTimeout*2/3, "waited until the cancel")
	assert.Less(t, attrs["duration"].Duration(), 5*time.Second, "RevokeTimeout plus the commit")
	assert.Equal(t, int64(1), attrs["partitions"].Int64())
	assert.Equal(t, int64(1), attrs["cancelled"].Int64())
	assert.Equal(t, int64(0), attrs["left_behind"].Int64())
}

// With a short RevokeTimeout a handler that ignores its context is left
// behind at RevokeTimeout, not at three quarters of the rebalance timeout
// (45s by default): the message is handled again meanwhile, by whichever
// member the eager rebalance gives the partition to — maybe the first one
// again, with a new worker — while the first call still blocks.
func TestConsumer_RevokeTimeoutLeavesBehindAHandlerThatIgnoresItsContext(t *testing.T) {
	t.Parallel()

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	testCtx := t.Context()
	entered := make(chan struct{})
	release := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(_ context.Context, _ *kafka.Message, call int) error {
		if call == 1 {
			close(entered)

			select { // not the handler's ctx
			case <-release:
			case <-testCtx.Done():
			}
		}

		return nil
	}

	cfg := consumerConfig(brokers)
	cfg.RevokeTimeout = 150 * time.Millisecond
	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, rec, rebalanceOpts(), kafka.WithLogger(slog.New(logs)))
	receive(t, entered)

	_, stopSecond := startConsumer(t, cfg, rec, rebalanceOpts())

	rec.waitSeen(t, "a") // the second call: the first one still blocks

	logged, attrs, ok := logs.last(revokeDoneLog)
	require.True(t, ok)

	close(release)
	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Equal(t, slog.LevelInfo, logged.Level)
	assert.Equal(t, int64(1), attrs["left_behind"].Int64())
	assert.Positive(t, logs.count(leftBehindLog))
}

// A RevokeTimeout longer than three quarters of the rebalance timeout is
// capped there, with a warning at Start: the revoke cancels a handler that
// waits for its context at half the rebalance timeout, not after an hour.
func TestConsumer_RevokeTimeoutIsCappedByTheRebalanceTimeout(t *testing.T) {
	t.Parallel()

	const rebalanceTimeout = 2 * time.Second // cap 1.5s, cancel at 1s

	brokers := newCluster(t, testTopic)
	produce(t, brokers, testTopic, "a")

	entered := make(chan struct{})
	cancelled := make(chan struct{})
	rec := newRecorder()
	rec.handle = func(ctx context.Context, _ *kafka.Message, call int) error {
		if call == 1 {
			close(entered)
			<-ctx.Done() // a handler that only the cancel ends
			close(cancelled)

			return ctx.Err()
		}

		return nil
	}

	cfg := consumerConfig(brokers)
	cfg.RevokeTimeout = time.Hour
	opts := []kafka.Option{groupOpts(kgo.Balancers(kgo.RangeBalancer()), kgo.RebalanceTimeout(rebalanceTimeout))}
	logs := &logRecorder{}

	_, stopFirst := startConsumer(t, cfg, rec, append(opts, kafka.WithLogger(slog.New(logs)))...)
	receive(t, entered)

	_, stopSecond := startConsumer(t, cfg, rec, opts...)

	receive(t, cancelled)
	rec.waitSeen(t, "a")

	logged, attrs, ok := logs.last(revokeDoneLog)
	require.True(t, ok)

	require.NoError(t, stopSecond())
	require.NoError(t, stopFirst())

	assert.Equal(t, 1, logs.count("kafka revoke timeout capped at three quarters of the rebalance timeout"))
	assert.Equal(t, slog.LevelInfo, logged.Level)
	assert.Equal(t, int64(1), attrs["cancelled"].Int64())
	assert.GreaterOrEqual(t, attrs["duration"].Duration(), rebalanceTimeout/2)
	assert.Less(t, attrs["duration"].Duration(), rebalanceTimeout*3/4+2*time.Second)
}
