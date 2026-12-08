# ratelimit

Rate limiting with the generic cell rate algorithm (GCRA): at most `Rate` requests per `Period`
per subject, `Burst` of them at once, counted in Redis (shared by every instance of a service) or
in process memory. The [`middleware`](#middleware) sub-package limits an `http.Handler` — Connect
included — by route and client.

| Package | | Imports |
|---|---|---|
| `ratelimit` | `Limiter`, `Limit`, `Result`, the in-memory limiter | stdlib, otel API |
| `ratelimit/redis` | the Redis limiter | + go-redis v9 |
| `ratelimit/middleware` | the `net/http` middleware | stdlib, otel API, `ratelimit` |

The module imports nothing from core and no other module: a service uses it with or without
`app`, `config`, the redis or the otel module. Only `ratelimit/redis` compiles go-redis in.

```sh
go get github.com/eidon-go/core/contrib/ratelimit
```

```go
import (
    "github.com/eidon-go/core/contrib/ratelimit"
    rlmw "github.com/eidon-go/core/contrib/ratelimit/middleware"
    rlredis "github.com/eidon-go/core/contrib/ratelimit/redis"
)

// Any go-redis UniversalClient: the redis module's Client.Redis(), or your own.
limiter, err := rlredis.New(redisClient.Redis(), rlredis.Config{Prefix: "prod:billing"})

// A limit whose subject is in the request body: called by the handler.
res, err := limiter.Allow(ctx, "signup", email, ratelimit.PerHour(3))
switch {
case errors.Is(err, ratelimit.ErrUnavailable):
    // fail open: log and go on
case err != nil:
    return err
case !res.Allowed:
    return tooManyRequests(res.RetryAfter)
}

// Server-wide and per-route limits: the middleware, with live rules.
var rules atomic.Pointer[rlmw.Rules]
rules.Store(&rlmw.Rules{
    Enabled: true,
    Default: &rlmw.Rule{Limit: ratelimit.Limit{Rate: 600, Period: time.Minute, Burst: 100}},
    Routes: []rlmw.Route{{
        Path: "/billing.v1.InvoiceService/Create",
        Rule: rlmw.Rule{Limit: ratelimit.PerMinute(30)},
    }},
})

limit, err := rlmw.New(limiter, rules.Load)
handler = limit(handler)
```

## Algorithm

GCRA stores one timestamp per subject and rule — the theoretical arrival time of the next
request — and spaces requests one *emission interval* (`Period / Rate`) apart. An idle subject
may send `Burst` requests at once; after that, one per interval. In any span `T` a subject gets at
most `Burst + Rate·T/Period` requests. `Burst` 0 means `Rate`. It is equivalent to a token bucket
of `Burst` tokens refilled at `Rate / Period`, with one timestamp instead of a count and a time.

Compared with the alternatives:

| | Fixed window | GCRA | Sliding log |
|---|---|---|---|
| State per subject | a counter | a timestamp | every request |
| Burst at a window boundary | up to 2 × limit | none, `Burst` is explicit | none |
| `Remaining`, `RetryAfter` | approximate | exact | exact |

The limit is an argument of every call, not of the limiter, so it can change at runtime (from a
hot-reloaded config). A change applies to the next call with the state counted so far: raising
a limit lets a limited subject through sooner, lowering it does not forgive what was counted.
There is no window in the key, so a change of `Period` keeps the counters too.

The state is a point in time, not a count, so "sooner" is measured in the new limit's terms: a
subject held for a minute by 1 per minute is held for 6 seconds by 10 per minute (the minute is
ten of its requests), and passes at once only when the new `Burst` covers that minute.

Both limiters count in whole microseconds and make the same decisions for the same calls (one
test suite runs against both).

A request that is not allowed is not counted: a client that keeps retrying while limited is
not limited for longer.

## Limits

| `Limit` field | | |
|---|---|---|
| `Rate` | > 0 | requests per `Period` |
| `Period` | > 0 | `time.Duration`; `Period / Rate` ≥ 1µs (`MinInterval`) |
| `Burst` | ≥ 0; 0 = `Rate` | requests an idle subject may send at once (`EffectiveBurst`); `Period / Rate × burst` ≤ 100 years (`MaxSpan`) |

`MaxSpan` keeps every duration of a `Result` within `time.Duration` and every time of the Redis
script exact; no real limit comes near it.

`PerSecond`, `PerMinute` and `PerHour` build a `Limit` with the whole quota as burst.
`Limit.Validate` reports every problem at once (each wraps `ErrInvalidLimit`).

## Limiter

```go
type Limiter interface {
    Allow(ctx context.Context, rule, subject string, limit Limit) (Result, error)
    AllowN(ctx context.Context, rule, subject string, limit Limit, n int) (Result, error)
    Peek(ctx context.Context, rule, subject string, limit Limit) (Result, error)
    Reset(ctx context.Context, rule, subject string) error
}
```

- `rule` names the limit: it separates the counters of different limits of one subject and is
  the `ratelimit.rule` attribute of the metrics. Keep the set of rule names small and fixed.
- `subject` is who is counted. The store keeps its SHA-256, not the subject: keys have a fixed
  length and a dump shows no emails in plain text. This is not anonymization — the hash of a small
  space such as IPv4 addresses is easily reversed. Normalizing a subject (case, spaces) is the
  caller's job.
- `AllowN` counts `n` requests when all of them fit (a weighted request, a batch); `n` above the
  limit's burst could never be allowed and is an `ErrInvalidLimit` — also when a live limit's
  burst is lowered below the weights callers pass.
- `Peek` reports what `Allow` would decide without counting: for limits that count only some
  outcomes. `Reset` forgets a subject under a rule.
- `Result.Limit` is the limit of the decision with its burst resolved. `Result.Remaining` is what
  requests of weight 1 may still take now — after a rejected weighted call too.
- `ValidateCall` / `ValidateKey` are the argument checks every implementation runs first, so a
  fake or a custom `Limiter` rejects the same calls.

### Counting failures only

A limit on failed sign-ins (per account, against credential stuffing) must not count the
successful ones:

```go
res, err := limiter.Peek(ctx, "login-failures", email, ratelimit.PerHour(5))
// ... ErrUnavailable: fail open; !res.Allowed: reject with res.RetryAfter
if !passwordOK {
    _, _ = limiter.Allow(ctx, "login-failures", email, ratelimit.PerHour(5))
    return errWrongPassword
}
_ = limiter.Reset(ctx, "login-failures", email)
```

`Peek` and `Allow` are two calls: concurrent attempts that all passed a `Peek` may exceed the
limit by their number. Combine it with a per-address limit in the middleware.

### Errors and failure policy

| Error | When | Counted |
|---|---|---|
| `ErrInvalidLimit` | invalid `limit`, `n` < 1, or `n` above the burst | no |
| `ErrInvalidKey` | empty `rule` or `subject` | no |
| `ErrUnavailable` | the store failed or did not answer within its timeout | unknown |

On `ErrUnavailable` the `Result` is the zero value, and whether the request passes is the
caller's decision. Failing open — let it pass, log, alert on the metric — is right for most
limits: an outage of the limiter must not take the service down with it. Fail closed only where
the limit protects something costly. The middleware makes this choice per rule (`FailClosed`).
When the call's `ctx` ended (the client went away) or its deadline passed (`Timeout`), the error
also wraps `context.Canceled` / `context.DeadlineExceeded`, whichever timer fired first:
`errors.Is(err, context.Canceled)` tells a client that went away from an outage.

## Implementations

### Memory

`ratelimit.NewMemory(opts...)` counts in process memory with the same results as Redis: tests
and single-instance services. A subject back to its full burst carries no state; such entries are
dropped by a sweep once the entries have doubled, or as many calls as there are entries were made,
since the last sweep (from 1024 on; amortized O(1) per call). Memory stays bounded by the active
subjects — also when clients rotate addresses, also when no new subject arrives. Like Redis it
keeps a SHA-256 of the subject. No goroutines, no shutdown.

In tests of a service, `NewMemory(ratelimit.WithClock(clock))` is the fake: the same decisions as
Redis, on a clock the test moves.

| Option | Default | |
|---|---|---|
| `WithClock(func() time.Time)` | `time.Now` | the clock (tests) |
| `WithMeterProvider(metric.MeterProvider)` | otel global at construction | decision metrics; a noop provider turns them off |
| `WithTelemetry(Telemetry)` | — | the meter provider, e.g. from the `otel` module's `Provider` |

### Redis (`ratelimit/redis`)

`rlredis.New(client, cfg, opts...)` counts in Redis on a go-redis `UniversalClient` (single node,
cluster, Sentinel), **Redis ≥ 5**. No I/O in the constructor; the script is loaded on first use.

- One Lua script on one key per call: `<Prefix>:{<sha256(subject)>}:<rule>`. The `{…}` hash tag
  puts every rule of one subject in one cluster slot.
- The script reads the server's clock (`TIME`) and computes `RetryAfter` / `ResetAfter` itself, so
  neither the clocks of the instances nor replica expiry matter. Keys expire once the subject is
  back to its full burst.
- Every counting call carries a random id; the key keeps the ids of its last 4 counted calls with
  the state (about 70 bytes a key). go-redis resends a command when the connection breaks before
  the reply (`MaxRetries`); the resent script finds its id and answers "allowed" again instead of
  being counted twice and denied — unless more than 3 other calls of the same subject and rule
  were counted between the first run and the retry (the retry is then denied), or the key expired
  in between (only limits whose burst refills within the retry; the retry is then counted again).
  The retry comes within `Timeout`, so both are rare.

| `Config` field | Default | |
|---|---|---|
| `Prefix` | **required** | starts every key; unique per service and environment (`"prod:billing"`) — two services with the same prefix on one Redis count one client address together. No trailing `:`, no `{` `}` |
| `Timeout` | 100ms (`DefaultTimeout`); < 0: none | bounds one call to the store, so a Redis that hangs does not hold every request. A context deadline: go-redis honors it only with `ContextTimeoutEnabled` on the client — the redis module's `Client` turns it on; set it on a client of your own, or the client's `ReadTimeout` (3s by default) bounds the call instead. It includes getting a connection from the pool, a dial too (see below) |

`Timeout` covers the whole call, including taking a connection from the pool — and, when the pool
has no usable connection (it finds an expired one, or none is idle), dialing one: DNS, TCP,
`HELLO`/`AUTH`. On Kubernetes the DNS lookup alone can take tens of milliseconds, so such a call can
exceed 100ms and end in `ErrUnavailable` (fail-open lets the request through, fail-closed rejects
it) while Redis itself is fast. The redis module's `Client` runs the pool reaper and spreads the
expiries with a jitter by default, so expired connections are usually replaced in the background;
a call may still find one before the reaper's next tick. Keep a warm floor with `MinIdleConns`
(1 or more; a capacity decision, the default is 0) together with the jitter; or, for a single node
behind a stable address (a Kubernetes Service), turn recycling off:
`ConnMaxLifetime: -1, ConnMaxIdleTime: -1`.

`Config.Validate` reports every problem at once (each wraps `rlredis.ErrInvalidConfig`).

| Option | Default | |
|---|---|---|
| `WithMeterProvider(metric.MeterProvider)` | otel global at `New` | decision metrics |
| `WithTelemetry(Telemetry)` | — | the meter provider, e.g. from the `otel` module's `Provider` |

### Telemetry

Limiters have no `WithLogger`: they log nothing and return every error to the caller, which
decides what it means for its request. They have no tracer either: a limiter call is one store
call, traced by the Redis client's own instrumentation when it has one (the redis module's
`Client` has redisotel; a plain go-redis client has none).

Metrics (no subject in any attribute: unbounded cardinality, personal data):

| Instrument | Attributes | |
|---|---|---|
| `ratelimit.decisions` (counter) | `ratelimit.rule`, `ratelimit.result` = `allowed` \| `limited` \| `error` \| `canceled` | every `Allow`/`AllowN` |
| `ratelimit.duration` (histogram, s) | `ratelimit.rule` | time of a store call (`Allow`, `AllowN`, `Peek`, `Reset`) |
| `ratelimit.shadowed` (counter, middleware) | `ratelimit.rule` | requests a shadow rule let through |
| `ratelimit.rejected` (counter, middleware) | `ratelimit.rule`, `ratelimit.reason` = `limited` \| `unavailable` | requests the middleware rejected |

`ratelimit.result` (Redis limiter): `canceled` is a failed call whose caller's context had
already ended (cancelled or past its deadline) before the store call, or was cancelled
explicitly (`context.Canceled`) during it — a client that went away. Every other failure is
`error`: the store did not answer, not within `Config.Timeout`, or not before the caller's own
deadline expired during the call (a hanging store shows up exactly that way): alert on it. The
returned error still wraps `context.DeadlineExceeded` in that last case; only the metric is
narrower. The memory limiter records only `allowed` and `limited`.

`ratelimit.rejected` is recorded before the `WithOnLimited` response (or the default 429/503):
`limited` when the rule's limit is exhausted, `unavailable` when a fail-closed rule could not
check it (`Decision.Err` set). Shadow rules and fail-open store errors never reject, so they are
not counted there.

## Middleware

`middleware.New(limiter, rules, opts...)` returns a `func(http.Handler) http.Handler`. It counts
every request against the `*Rules` that `rules` returns at that moment — the `Load` of an
`atomic.Pointer` the service swaps when its config changes.

| `Rules` field | | |
|---|---|---|
| `Enabled` | `false` | off: every request passes, nothing is counted (the kill switch) |
| `Shadow` | `false` | count and report (log, `ratelimit.shadowed`), never limit: the way to roll out new limits |
| `Default` | nil: none | limit of every request of a subject to the server (rule `"default"`) |
| `Routes` | — | per path, before `Default`; the most specific match only (exact path, then the longest prefix ending in `/`) |
| `Exempt` | — | client networks never limited (an office, a load-test runner), matched by `ClientIP`; canonical prefixes only (`10.0.0.0/8`) |

| `Rule` field | | |
|---|---|---|
| `Limit` | required | embedded: `Rate`, `Period`, `Burst` |
| `Shadow` | `false` | report instead of limiting, this rule only |
| `FailClosed` | `false` | reject (503) while the store is unavailable (default: pass and log) |

With Connect and gRPC the path is the procedure: `/pkg.v1.Service/Method`, and
`/pkg.v1.Service/` covers a whole service. Paths are matched against `r.URL.Path` as is,
case-sensitive. `Rules.Validate` reports every problem at once (each wraps `ErrInvalidRules`);
it validates disabled rules too.

`New` validates the first rules and returns their error. Every later `*Rules` is validated once,
the first time the middleware sees that pointer: an invalid one is logged and ignored, and the
last valid rules stay in force. Validate before publishing anyway, to report the error where the
config is read.

### Decisions

1. Rules disabled, a client in `Exempt`, or an empty subject: the request passes, nothing is
   counted.
2. The matching route, then `Default`. A request the route rejects does not count against
   `Default`; one that `Default` rejects stays counted by the route — the error is on the strict
   side. (Two calls, not one transaction; the key layout allows one script later.)
3. A shadow rule (or `Rules.Shadow`) never rejects: the request passes and is reported.
4. Store unavailable: the request passes and is logged, unless the rule is `FailClosed` — then
   503.

Static and live: the options below are static (the network in front of the server, the shape of
responses); `Rules` are live. `Exempt` is live but matched by the client address that the static
`WithTrustedProxies` produce.

| Option | Default | |
|---|---|---|
| `WithName(string)` | none | prefix of every rule name (`"admin:default"`): two servers that share a limiter keep their counters and metrics apart |
| `WithSubject(func(r, client string) string)` | `client` | who is counted; `client` is `ClientSubject` with the options below ("" without a valid address), the fallback for anonymous requests; "" is not limited |
| `WithTrustedProxies(...netip.Prefix)` | none | proxies whose `X-Forwarded-For` entries are believed; canonical prefixes |
| `WithIPv6Prefix(bits)` | 64 | leading bits (1..128) of an IPv6 client address that make the subject |
| `WithOnLimited(func(w, r, Decision))` | 429 + `Retry-After`; 503 on a fail-closed store error | the response to a rejected request |
| `WithRateLimitHeaders(bool)` | `false` | `RateLimit-Policy` / `RateLimit` of the IETF draft on every counted response |
| `WithLogger(*slog.Logger)` | `slog.Default()` | store errors, ignored rules, shadowed requests; throttled per rule and kind |
| `WithMeterProvider(metric.MeterProvider)` | otel global at `New` | `ratelimit.shadowed`, `ratelimit.rejected` |
| `WithTelemetry(Telemetry)` | — | the meter provider, e.g. from the `otel` module's `Provider` |

`New` returns `ErrInvalidConfig` for a nil limiter or rules source, an IPv6 prefix outside
1..128 or an invalid or non-canonical trusted proxy. The middleware has no tracer option: it adds
no span of its own (a decision is not an operation worth one); the limiter's store call is traced
by the Redis client, and the HTTP server's span covers the request.

### Who is counted

- **Anonymous requests: the client address.** `ClientIP` takes the peer of the connection. Only
  when that peer is a trusted proxy does it read `X-Forwarded-For` (all fields, as one list), from
  the right, skipping trusted proxies — the leftmost entry when all of them are trusted; entries a
  client wrote itself are never believed — the algorithm of NGINX's `real_ip_recursive`. Without
  `WithTrustedProxies` the header is ignored: trusting it unconditionally lets any client pick its
  own address and bypass every per-address limit. `Forwarded` (RFC 7239) and `X-Real-IP` are not
  read.
- **IPv6: a /64, not an address.** A client usually holds a whole /64 and can rotate addresses in
  it for free. IPv4-mapped addresses (`::ffff:192.0.2.1`, from a dual-stack listener) are counted
  as IPv4, not as one shared /64.
- **Authenticated requests: the user.** Many users share one address behind a NAT; count them
  by identity with `WithSubject` and fall back to `client` without one. Put the middleware
  inside authentication then.

```go
rlmw.WithSubject(func(r *http.Request, client string) string {
    if user, ok := auth.User(r.Context()); ok {
        return "user:" + user.ID
    }
    if client == "" {
        return "" // no address: not limited, rather than one shared counter
    }
    return "ip:" + client
})
```

### Responses

The default response is `429 Too Many Requests` with `Retry-After` in whole seconds, rounded
up; a fail-closed rule whose store is unavailable answers `503 Service Unavailable`
(`Decision.Err` is set). A Connect client reads a bare 429 as `unavailable`; a Connect service
answers in its own error format instead:

```go
rlmw.WithOnLimited(func(w http.ResponseWriter, r *http.Request, d rlmw.Decision) {
    code := connect.CodeResourceExhausted
    if d.Err != nil {
        code = connect.CodeUnavailable
    } else {
        w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(d.Result.RetryAfter.Seconds()))))
    }
    _ = connect.NewErrorWriter().Write(w, r, connect.NewError(code, errors.New("too many requests")))
})
```

### Rate limit headers

`WithRateLimitHeaders(true)` adds the fields of
[draft-ietf-httpapi-ratelimit-headers](https://datatracker.ietf.org/doc/draft-ietf-httpapi-ratelimit-headers/)
(revision 11) to every counted response, one item per rule that counted the request:

```
RateLimit-Policy: "/billing.v1.InvoiceService/Create";q=30;w=60, "default";q=600;w=60
RateLimit: "/billing.v1.InvoiceService/Create";r=12;t=36, "default";r=99;t=1
```

| Parameter | From |
|---|---|
| `q` | `Rate` (scaled to one second, rounded down, when `Period` < 1s) |
| `w` | `Period`, whole seconds rounded up, at least 1 |
| `r` | `Result.Remaining`: what the client may send right now, burst included |
| `t` | `Result.ResetAfter`, whole seconds rounded up |

The draft has no parameter for the burst, so none is sent. No partition key (`pk`) is sent: it
would reveal the subject. `Retry-After` takes precedence over `t`, as the draft says. The fields
are off by default: the draft is not a standard, and they disclose the capacity of the service to
every client. Other header formats (`X-RateLimit-*`) are a few lines in the handler or a
`WithOnLimited`.

### Live rules from `config`

The module does not import `config`; the service turns its config into `Rules` and swaps the
pointer. Read the whole subtree with a `config.Reader`, so that a mistyped value is an error
rather than a zero (`GetOrDefault` would turn `enabled: yes` into `false` or `burst: "100"`
into 0 = `Rate`, and warns about a key only once per process):

```go
func readRules(cfg *config.Config) (*rlmw.Rules, error) {
    r := config.NewReader(cfg)
    rules := &rlmw.Rules{
        Enabled: config.Optional(r, "enabled", false),
        Shadow:  config.Optional(r, "shadow", false),
    }

    for _, s := range config.Optional(r, "exempt", []string(nil)) {
        p, err := netip.ParsePrefix(s)
        if err != nil {
            return nil, fmt.Errorf("exempt: %w", err)
        }
        rules.Exempt = append(rules.Exempt, p)
    }

    if len(cfg.Keys("default")) > 0 { // no keys under default: no Default rule
        dr := config.NewReader(cfg.Sub("default"))
        rule := readRule(dr)
        if err := dr.Err(); err != nil {
            return nil, fmt.Errorf("default: %w", err)
        }
        rules.Default = &rule
    }

    items, err := cfg.Items("routes") // one Reader per item: items are separate configs
    if err != nil {
        return nil, err
    }
    for idx, item := range items {
        ir := config.NewReader(item)
        route := rlmw.Route{Path: config.Required[string](ir, "path"), Rule: readRule(ir)}
        if err := ir.Err(); err != nil {
            return nil, fmt.Errorf("routes[%d]: %w", idx, err)
        }
        rules.Routes = append(rules.Routes, route)
    }

    if err := r.Err(); err != nil {
        return nil, err
    }

    return rules, rules.Validate()
}

func readRule(r *config.Reader) rlmw.Rule {
    return rlmw.Rule{
        Limit: ratelimit.Limit{
            Rate:   config.Required[int](r, "rate"),
            Period: config.Required[time.Duration](r, "period"), // "1m" in YAML
            Burst:  config.Optional(r, "burst", 0),
        },
        Shadow:     config.Optional(r, "shadow", false),
        FailClosed: config.Optional(r, "failClosed", false),
    }
}
```

```go
func liveRules(ctx context.Context, cfg *config.Config, prefix string) (func() *rlmw.Rules, error) {
    var (
        current atomic.Pointer[rlmw.Rules]
        mu      sync.Mutex // one load at a time: the later one reads the later config
    )

    load := func() error {
        mu.Lock()
        defer mu.Unlock()

        rules, err := readRules(cfg.Sub(prefix))
        if err != nil {
            return err
        }
        current.Store(rules)
        return nil
    }

    // Subscribe before the first load: OnChange does not replay, so a change
    // published between the two would otherwise be missed.
    unsubscribe := cfg.OnChange(prefix, func() { // invalid later: logged, the last valid rules stay
        if err := load(); err != nil {
            slog.ErrorContext(ctx, "rate limit rules rejected", slog.Any("error", err))
        }
    })

    if err := load(); err != nil { // invalid at startup: the service does not start
        unsubscribe()
        return nil, err
    }

    return current.Load, nil // the subscription lives as long as the process
}
```

```yaml
# hot-reloaded config of one server
rateLimit:
  enabled: true
  shadow: false
  exempt: ["203.0.113.10/32"]
  default: { rate: 600, period: 1m, burst: 100 }
  routes:                     # a list: procedure paths contain dots
    - path: /billing.v1.InvoiceService/Create
      rate: 30
      period: 1m
```

How `config` layers this subtree — worth knowing before the first incident:

- **Scalars merge key by key.** `default` is three keys (`default.rate`, `default.period`,
  `default.burst`): a watched KV key `rateLimit.default.rate` over a file with `burst: 100` gives
  the KV rate with the file's burst. Change a rule's keys in one layer. A higher layer cannot
  remove `default` (there is no null); switch the rules off with `enabled` instead.
- **`routes` is one value.** A list is stored whole, so a higher layer replaces every route at
  once, and its items have no env layer and no defaults. Env overrides scalars
  (`RATELIMIT_ENABLED`, `RATELIMIT_DEFAULT_RATE`, `RATELIMIT_EXEMPT` as a comma-separated list;
  after the `config.WithEnvPrefix` prefix), not `routes`: a `RATELIMIT_ROUTES` variable makes `Items` fail (`ErrKeyMistyped`), and the
  service does not start.
- **Consistency.** A request sees one `*Rules`, old or new, never a mix: the pointer is swapped
  once. The read of the subtree is not a snapshot: a change published while `readRules` runs may
  give rules from two versions, which the next change notification (it follows that publish)
  rebuilds. `OnChange` fires for watched keys, once the config runs.
- **Durations.** `period: 1m` is a string in YAML and is parsed by `config.Get[time.Duration]`.
  The struct tags are for decoding a document directly (yaml.v3 reads `1m`; `encoding/json`
  reads a `time.Duration` as nanoseconds, not `"1m"`); they are never required.

## Lifecycle

None: a limiter is not a component. The Redis limiter uses a client it does not own; register
the servers that use it after the redis module's `Client` (or close your own client after them),
so they shut down first. The memory limiter starts no goroutines.

## Not included

- **Concurrency limits and load shedding** (requests in flight, reserved capacity for critical
  traffic) — a different mechanism, not a rate.
- **Counting by response** (only 4xx, only failed sign-ins) in the middleware: a handler does it
  with `Peek` + `Allow`.
- **Calendar quotas** ("1000 a day, reset at midnight") and **penalty boxes** (blocked for 10
  minutes after exceeding a limit): a GCRA limit with a long `Period` comes close to the first.
- **A gRPC interceptor.** The middleware covers Connect and gRPC over `net/http`; a
  `grpc.UnaryServerInterceptor` for `contrib/grpc` servers can follow on the same `Limiter`.
- **Pluggable algorithms**, sliding logs, local caches in front of Redis.
