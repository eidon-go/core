# kafka

[![Go Reference](https://pkg.go.dev/badge/github.com/eidon-go/core/contrib/kafka.svg)](https://pkg.go.dev/github.com/eidon-go/core/contrib/kafka)
[![Release](https://img.shields.io/github/v/tag/eidon-go/core?filter=contrib%2Fkafka%2Fv*&sort=semver&label=release)](https://github.com/eidon-go/core/releases)
[![Go Version](https://img.shields.io/github/go-mod/go-version/eidon-go/core?filename=contrib%2Fkafka%2Fgo.mod)](./go.mod)
[![codecov](https://codecov.io/gh/eidon-go/core/graph/badge.svg?flag=contrib-kafka)](https://codecov.io/gh/eidon-go/core?flags%5B0%5D=contrib-kafka)

Kafka on [franz-go](https://github.com/twmb/franz-go) as [`lifecycle`](../../lifecycle/README.md)
components:

- `Consumer` — a consumer group member that hands every message to a `Handler`, one at a time in
  partition order, and commits only what was handled. On stop it takes no new message, lets the one
  in flight finish and commits it. A failed message is retried in place, skipped (after a
  dead-letter topic, say) or stops the consumer — never dropped silently by default.
- `Producer` — synchronous publishing, flushed on shutdown; `JSONProducer[T]` on top of it.
- `Client` — a plain franz-go client with the same lifecycle, for admin requests and the rest.

OpenTelemetry (publish, receive and process spans with context propagation through record
headers, client metrics) is on by default through [kotel](https://pkg.go.dev/github.com/twmb/franz-go/plugin/kotel).

```sh
go get github.com/eidon-go/core/contrib/kafka
```

```go
cfg := kafka.Config{Brokers: []string{"kafka-1:9092", "kafka-2:9092"}}

producer, err := kafka.NewProducer(cfg)
if err != nil {
    return err
}

consumer, err := kafka.NewConsumer(kafka.ConsumerConfig{
    Config: cfg,
    Group:  "billing",
    Topics: []string{"orders"},
}, kafka.HandlerFunc(func(ctx context.Context, msg *kafka.Message) error {
    var o Order
    if err := json.Unmarshal(msg.Value, &o); err != nil {
        return retry.Permanent(err) // not worth retrying
    }

    return billing.Charge(ctx, o) // idempotent: delivery is at least once
}), kafka.DeadLetter(producer, "orders.dlt")) // the error strategy is required: see Errors
if err != nil {
    return err
}

a := app.New()
a.Add(producer) // a Resource: shut down after the consumer has drained
a.Add(consumer) // a Runner
return a.Run(ctx)
```

## Configuration

`Config` (Client, Producer) and `ConsumerConfig` (Consumer, embeds `Config`) are plain structs;
`Validate` reports every problem at once, each wrapping `ErrInvalidConfig`.

| Field | Meaning | Default |
|---|---|---|
| `Brokers` | seed brokers, `host:port` | required |
| `ClientID` | client ID sent to the brokers | franz-go's `kgo` |
| `Group` | consumer group | required (consumer) |
| `Topics` | topics to consume | required (consumer) |
| `Offset` | where a partition without a committed offset starts: `OffsetNewest` or `OffsetOldest` | `OffsetNewest` |
| `MaxPollRecords` | records taken per poll; a partition with this many records waiting for its worker is not fetched until fewer than half wait | `DefaultMaxPollRecords` (500) |
| `Concurrency` | handler calls at once, one slot per attempt (waits between attempts hold none); every partition has its own worker and its records stay in order | `1` |
| `RevokeTimeout` | the longest a rebalance waits for the messages in flight of the partitions it takes away: their handlers' ctx is cancelled at two thirds of it, handlers still running at the end are left behind (see "Rebalances"); capped at three quarters of `kgo.RebalanceTimeout` | the cap (45s) |

TLS goes through `WithTLSConfig`; SASL, compression, partitioners, timeouts and every other
franz-go setting through `WithKgoOpts`.

## Options

| Option | Applies to | Default |
|---|---|---|
| `WithName(string)` | all | `DefaultName` (`"kafka"`) |
| `WithLogger(*slog.Logger)` | all | `slog.Default()` |
| `WithConnectRetry(retry.Policy)` | all: the ping in `Start` | `retry.ConnectPolicy()`, logged |
| `WithTLSConfig(*tls.Config)` | all | plaintext |
| `WithTracerProvider` / `WithMeterProvider` | all | the otel globals at construction time |
| `WithPropagators` | all | W3C Trace Context + Baggage until a global propagator is set (also after construction); an empty `propagation.NewCompositeTextMapPropagator()` switches it off |
| `WithTelemetry` (all three from the `otel` module's `Provider` when it is not global) | all | — |
| `WithKgoOpts(...kgo.Opt)` | all, applied last | — |
| `WithRedeliveryPolicy(retry.Policy)` | consumer | `DefaultRedeliveryPolicy()`: 5 attempts, 100ms doubling to 2s |
| `WithTransientPolicy(retry.Policy)` | consumer | `consume.TransientPolicy()`: 1s doubling to 30s, until the stop |

Options that change how the consumer consumes or commits (group and topic settings, commit and
rebalance callbacks) passed through `WithKgoOpts` break its guarantees.

## Lifecycle

| Component | `Start` | `Run` | `Shutdown` | `Healthcheck` |
|---|---|---|---|---|
| `Consumer` | creates the client (joins the group), pings with retry | consumes until stopped; returns `nil`, an error wrapping `ErrStopped` when the error handler stops it, or one wrapping `kgo.ErrMaxDecompress` when a partition can no longer be fetched (below) | stops `Run` (see below), then leaves the group and closes the client | `nil` while consuming, `ErrPaused` while `ErrorActionPause` holds partitions paused, `ErrNotRunning` otherwise |
| `Producer` | creates the client, pings with retry | — | flushes buffered records until its ctx is done, then closes | pings |
| `Client` | creates the client, pings with retry | — | closes | pings |

Add these components to `app.App` without `app.WithReadiness()`: consumers are not
load-balanced, and a broker outage should delay publishing, not take the service's API offline.
Their checks still appear in `HealthReport`.

`New*` do no network I/O: the franz-go client — whose background loops talk to the brokers — is
created in `Start`, so `Kgo()` is `nil` before it and `Publish` returns `ErrNotStarted`. A
`Shutdown` during `Start` ends its ping retries at once (`Start` returns `ErrClosed`). `Shutdown`
is idempotent and safe without `Start`; `Start` after `Shutdown` returns `ErrClosed`, a second
`Start` `ErrAlreadyStarted`. When the ctx of `Shutdown` is done, it returns an error wrapping
`ctx.Err()` and the close goes on in the background; a later `Shutdown` waits for it.

The consumer is built on [`lifecycle.Worker`](../../lifecycle/README.md#writing-a-component).
Following the [lifecycle contract](../../lifecycle/README.md#contract), the cancelled ctx of `Run`
and `Shutdown` are one stop:

1. The poll returns at once; records polled but not yet handled are not committed, so they are
   read again from the committed offset — with no commit yet, from `Offset`, so with
   `OffsetNewest` they are not (unlike after a revoke, see "Rebalances").
2. The message in flight finishes: the handler's ctx is not derived from `Run`'s, it is cancelled
   only at the deadline of `Shutdown`. A stop during a redelivery delay ends the wait instead (the
   message is not committed).
3. The handled messages are committed, `Run` returns `nil`, and `Shutdown` leaves the group.

At the `Shutdown` deadline the handler's ctx is cancelled, `Run` returns and the client is closed
in the background; a handler that ignores its ctx keeps running until it returns by itself.

**Registration order:** a producer the handlers publish with (or a dead-letter producer) is a
plain `Resource`: register it **before** the consumer, so that `app.App` shuts it down after the
consumer has drained.

## Consuming

A `Handler` gets `*Message` (`Topic`, `Partition`, `Offset`, `Key`, `Value`, `Headers`,
`Timestamp`), in partition order. Every assigned partition has its own worker goroutine: the poll
loop only hands each partition's records to its worker, so a slow partition (a database under
load) holds up neither the polls nor the other partitions. `Concurrency` bounds how many workers
run the handler at once (default 1, one handler call at a time: a slow handler then delays the
other partitions' calls, not their fetching). A slot is held per attempt; the waits between a
message's attempts (redelivery, transient errors) hold none. A partition whose worker has
`MaxPollRecords` records waiting is paused and fetched again once fewer than half of them wait
(backpressure). That is a pause threshold, not an exact limit: a partition holds up to about three
times `MaxPollRecords` records — the slice being handled, the queue just below the threshold and
one more poll on top of it — plus what franz-go buffers. franz-go adds a
resumed partition to the next fetch request to its broker, after the one in flight, which waits
up to `kgo.FetchMaxWait` (5s) when there is no new data: lower it with `WithKgoOpts` if
partitions are paused often. Its ctx carries the message's process span (a
child of the publisher's trace), the publisher's baggage and the values of `Run`'s ctx. A panic in the handler is recovered and treated as an error.

**Commits.** A message is committed once it, and every earlier message of its partition, is
handled or skipped. Offsets are committed every few seconds, when partitions are revoked in a
rebalance and when the consumer stops. Delivery is **at least once**: after a crash, a forced stop
or a lost partition, messages handled since the last commit come again — handlers must be
idempotent.

**Rebalances.** A rebalance waits only for the partitions it takes away: their workers stop — a
redelivery or transient wait ends at once, the message in flight finishes — then the handled
messages are committed. The other partitions' workers go on with the records they hold, but no
new records are polled until the revoke is done — the wait below plus the commit (franz-go's
`BlockRebalanceOnPoll`, which keeps records of a revoked partition from reaching a worker). So that the member is not kicked out of
the group, the wait is bounded by the rebalance timeout (`kgo.RebalanceTimeout`, 60s by default):
by default (see `RevokeTimeout` below) at half of it the handlers' ctx is cancelled; at three
quarters a handler that ignores its ctx is left behind, and whatever it finishes later is neither
committed nor paused; it no longer counts against `Concurrency`, so it cannot block the workers
that follow it. A handler left behind keeps running alongside the next owner's attempt at the same
message — two members may handle one message at the same time — and repeated rebalances can pile
up such handlers beyond `Concurrency`. A message that did
not finish is not committed and comes again at the partition's next owner. That holds also for a
partition the group has no commit for yet (a new group, topic or partition, or offsets expired
by `offsets.retention.minutes`): the revoke then commits the first offset the member fetched and
did not handle — a message paused, waiting or in flight — so that the next owner starts there and
not at `Offset` (with `OffsetNewest`, after those messages). A partition with a commit keeps it:
the next owner reads the messages again from there, and no commit is moved backwards. With
`OffsetNewest` the next owner still skips the records the member never polled (still in
franz-go's buffer) and every record of a partition the member polled nothing from. Partitions
lost to a fatal group error (the member was kicked out) stop the same way, without any commit.
A stop that began before the revoke commits only the handled messages (see above); a stop that
comes while the revoke waits for its messages in flight does not change the revoke's commit.

**Revoke stall.** While a revoke waits, the member polls none of its partitions, not even the
ones it keeps (`BlockRebalanceOnPoll`, above): once their workers have drained the records they
hold, they idle until the revoke is done. One slow handler on a revoked partition thus stalls the
whole member — up to about 45s by default on every rebalance, and scaling or a rolling deploy
causes several in a row. To shorten the stall, write handlers that return when their ctx is
cancelled, and set `RevokeTimeout`: the wait never exceeds it (plus the commit). The handlers'
ctx is cancelled at two thirds of `RevokeTimeout`, and handlers still running at `RevokeTimeout`
are left behind as above. `RevokeTimeout` is capped at three quarters of the rebalance timeout
(its default, 45s; a larger value is logged at `Start`), so that the member is not kicked out of
the group. A shorter budget means more redelivery — the messages cut off are not committed and
come again at the partitions' next owners — but delivery stays at least once. Every revoke of
partitions is logged as `kafka revoke done` with its `duration` (the wait plus the commit), the
number of revoked `partitions` and of the `workers` stopped, `cancelled` and `left_behind`: at Info
when it took a second or more or a handler was cancelled, at Debug otherwise. Its duration is also
recorded in the `kafka.consumer.revoke.duration` histogram (seconds, attributes `messaging.system`
= `kafka` and `messaging.consumer.group.name`) of the meter provider (`WithMeterProvider`).
Partitions lost to a fatal group error are logged as `kafka partitions lost` at Warn with the same
fields, and not recorded in the histogram.

**Errors.** When the handler returns an error, the `ErrorHandler` passed to `NewConsumer` chooses
an `ErrorAction`. There is no default: choose the strategy for production deliberately. With
`StopOnFailure` one message that can never be handled stops the service, and it meets the same
message again after every restart — a crash loop. `DeadLetter` keeps the service running and the
message in a topic for later analysis.

| Action | Effect |
|---|---|
| `ErrorActionRetry` | handle the same message again after the delay of the redelivery policy; the partition waits (order is kept). Once the policy allows no more attempts, the error handler is asked again with `ErrRetriesExhausted` joined to the error, and `Retry` then means `Stop` |
| `ErrorActionSkip` | commit the message as handled and go on |
| `ErrorActionStop` | `Run` returns an error wrapping `ErrStopped` and the handler's error, and `app.App` stops the service; the message is not committed (the earlier ones are), so it comes again after the restart |
| `ErrorActionPause` | pause the message's partition and go on with the others: the message is not committed, `Healthcheck` reports `ErrPaused` (alert on it) and the service keeps running. `Consumer.Resume()` — or a restart — fetches the partition again from the message |

Built-in handlers, following the usual practice of retrying transient errors, never retrying
poison messages and recovering once the attempts are exhausted:

- `DeadLetter(publisher, topic)` (recommended): retry; once the attempts are exhausted, or at
  once for `retry.Permanent`, publish the message to `topic` and skip it. The dead letter keeps
  key, value and headers and adds `dlt-original-topic`, `dlt-original-partition`,
  `dlt-original-offset`, `dlt-original-timestamp` (Unix ms) and `dlt-error` (cut to
  `MaxDLTErrorLength`, 1 KiB, so a long error cannot push the record past `max.message.bytes`). The
  dead letter's own timestamp is the time of publishing, so the DLT's retention counts from then,
  not from the original message. If that publish fails — the DLT is a dependency that is down,
  not a fault of the message — the failure is logged and the partition is paused
  (`ErrorActionPause`): nothing is lost and the service keeps running.
  `DeadLetter(publisher, topic, kafka.OnDLTFailure(kafka.ErrorActionStop))` stops the consumer
  instead.
- `StopOnFailure`: retry; stop once the attempts are exhausted or at once for an error marked
  with `retry.Permanent`. No message is ever skipped, but the service stops (see above): for
  topics where skipping a message is worse than an outage.

**Transient errors.** An error of a dependency rather than of the message — a database that is
down — is marked with `consume.Transient(err)` (package `github.com/eidon-go/core/consume`). The
consumer then waits with the transient policy (`WithTransientPolicy`, default
`consume.TransientPolicy()`: 1s doubling up to 30s, until the stop) and makes the same attempt
again, without counting it or asking the `ErrorHandler`: an outage neither dead-letters every
message nor stops the consumer. The partition waits meanwhile, the others go on; a rebalance that
takes the partition away ends the wait, like a redelivery delay. Once the policy's `MaxAttempts` transient failures in
a row are reached, the error counts as a failed attempt.

Write your own `ErrorHandler` for anything else, e.g. skip validation errors and retry the rest
forever with `WithRedeliveryPolicy(retry.Policy{MaxAttempts: retry.Forever, ...})`.

**Fetch errors** (a broker down, a leader moving) are logged and the poll is retried with a
growing pause. One is fatal: a batch that would decompress past franz-go's bound
(`kgo.MaxDecompressBatchBytes`, 1 GiB by default) is never skipped, and franz-go stops fetching
its partition — `Run` then returns an error wrapping `kgo.ErrMaxDecompress` rather than consume
the other partitions while that one stalls unnoticed.

## Producing

`Producer.Publish(ctx, msgs...)` sends messages and waits until each is acknowledged;
`Produce(ctx, topic, key, value)` sends one. The trace context of `ctx` goes into the record
headers. Cancelling `ctx` is best effort: it ends the wait for records not sent yet, but a record
already in flight (the producer is idempotent) is waited for until the broker answers or the
delivery timeout passes, so `Publish` may return after `ctx` is done. An error does not mean the
broker rejected the record — it may have been written, and a retry may duplicate it. Depend on the `Publisher` interface to swap in a fake in tests.
`NewJSONProducer[T](publisher, topic).Produce(ctx, key, value)` encodes values as JSON with a
`content-type: application/json` header.

## Client

`Client.Kgo()` returns the franz-go client for everything else — admin requests through
`kadm.NewClient(c.Kgo())`, transactions, direct partition consumption. The client stays owned by
the component: do not close it, call `Shutdown`. `Producer.Kgo()` does the same for the producer.

## Testing

The module's tests run against franz-go's in-memory cluster
([`kfake`](https://pkg.go.dev/github.com/twmb/franz-go/pkg/kfake)), which serves real Kafka
protocol on a local port — use it for your handlers' tests too:

```go
cluster, err := kfake.NewCluster(kfake.SeedTopics(1, "orders"))
// ...
cfg := kafka.Config{Brokers: cluster.ListenAddrs()}
```
