package kafka

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// DefaultMaxPollRecords is ConsumerConfig.MaxPollRecords when it is zero.
const DefaultMaxPollRecords = 500

// Config describes the connection to a Kafka cluster; Client and Producer
// take it as is, Consumer as part of ConsumerConfig. Plain fields: fill it
// from any configuration source. TLS, SASL and other client settings go
// through WithTLSConfig and WithKgoOpts.
type Config struct {
	// Brokers is the seed broker list, "host:port" each. Required.
	Brokers []string `json:"brokers" yaml:"brokers"`

	// ClientID identifies the client to the brokers (logs, quotas).
	// Default: franz-go's "kgo".
	ClientID string `json:"clientId" yaml:"clientId"`
}

// Validate reports every invalid field at once. Each error wraps
// ErrInvalidConfig.
func (c Config) Validate() error {
	var errs []error

	if len(c.Brokers) == 0 {
		errs = append(errs, fmt.Errorf("%w: brokers must not be empty", ErrInvalidConfig))
	}

	for i, b := range c.Brokers {
		if strings.TrimSpace(b) == "" {
			errs = append(errs, fmt.Errorf("%w: brokers[%d] is empty", ErrInvalidConfig, i))
		}
	}

	return errors.Join(errs...)
}

// kgoOpts returns the client options derived from the fields.
func (c Config) kgoOpts() []kgo.Opt {
	opts := []kgo.Opt{kgo.SeedBrokers(c.Brokers...)}
	if c.ClientID != "" {
		opts = append(opts, kgo.ClientID(c.ClientID))
	}

	return opts
}

// clone copies the slices, so that a caller changing them after the
// constructor (Start creates the client later) changes nothing.
func (c Config) clone() Config {
	c.Brokers = slices.Clone(c.Brokers)

	return c
}

// Offset selects where a consumer group starts reading a partition that has
// no committed offset yet.
type Offset string

const (
	// OffsetNewest starts at the end of the partition: only records produced
	// after the group joined are read. It is the default ("").
	OffsetNewest Offset = "newest"

	// OffsetOldest starts at the beginning of the partition.
	OffsetOldest Offset = "oldest"
)

// ConsumerConfig describes a consumer group member.
type ConsumerConfig struct {
	Config `json:",inline" yaml:",inline"`

	// Group is the consumer group ID. Required.
	Group string `json:"group" yaml:"group"`

	// Topics are the topics to consume. Required.
	Topics []string `json:"topics" yaml:"topics"`

	// Offset is where to start a partition without a committed offset:
	// OffsetNewest (default, also "") or OffsetOldest, case-insensitive.
	Offset Offset `json:"offset" yaml:"offset"`

	// MaxPollRecords bounds the records taken per poll. A poll's records
	// are handed to the workers of their partitions; a partition whose
	// worker has MaxPollRecords records waiting is not fetched until fewer
	// than half of them wait. That is a pause threshold, not an exact
	// limit: a partition holds up to about three times MaxPollRecords
	// records — the slice being handled, the queue just below the threshold
	// and one more poll on top of it — plus what franz-go buffers. A
	// resumed partition is fetched with the next fetch request
	// to its broker, after the one in flight, which waits up to
	// kgo.FetchMaxWait (5s) when the broker has no new data: lower it via
	// WithKgoOpts if partitions are paused often. Default:
	// DefaultMaxPollRecords.
	MaxPollRecords int `json:"maxPollRecords" yaml:"maxPollRecords"`

	// Concurrency is how many partitions are handled at once. Every
	// assigned partition has its own worker, which handles its records in
	// order and independent of the other partitions' polls, so a slow
	// partition holds up neither the fetching nor the progress of the
	// others beyond Concurrency: it bounds how many workers run the handler
	// at the same time. A slot is held per attempt; the waits between a
	// message's attempts (redelivery, transient errors) hold none. Default
	// (0): 1, one handler call at a time — a slow handler then delays the
	// others' calls, not their fetching.
	Concurrency int `json:"concurrency" yaml:"concurrency"`

	// RevokeTimeout bounds how long a rebalance waits for the messages in
	// flight of the partitions it takes away, during which the member polls
	// none of its partitions (see "Rebalances" in the README): the wait never
	// exceeds RevokeTimeout (plus the commit that follows). At two thirds of
	// it the context of those handlers is cancelled; the ones still running
	// at RevokeTimeout — handlers that ignore their context — are left
	// behind: whatever they finish is neither marked nor committed, and the
	// message comes again at the partition's next owner, possibly while the
	// handler left behind still runs. A shorter timeout shortens the stall
	// and redelivers more. It is capped at three quarters of
	// kgo.RebalanceTimeout (60s by default, set through WithKgoOpts), so that
	// the member is not kicked out of the group. Default (0): the cap, 45s
	// by default — the handlers are cancelled at half of the rebalance
	// timeout.
	RevokeTimeout time.Duration `json:"revokeTimeout" yaml:"revokeTimeout"`
}

// Validate reports every invalid field at once. Each error wraps
// ErrInvalidConfig.
func (c ConsumerConfig) Validate() error {
	errs := []error{c.Config.Validate()}

	if strings.TrimSpace(c.Group) == "" {
		errs = append(errs, fmt.Errorf("%w: group must not be empty", ErrInvalidConfig))
	}

	if len(c.Topics) == 0 {
		errs = append(errs, fmt.Errorf("%w: topics must not be empty", ErrInvalidConfig))
	}

	for i, t := range c.Topics {
		if strings.TrimSpace(t) == "" {
			errs = append(errs, fmt.Errorf("%w: topics[%d] is empty", ErrInvalidConfig, i))
		}
	}

	if _, err := c.Offset.kgo(); err != nil {
		errs = append(errs, err)
	}

	if c.MaxPollRecords < 0 {
		errs = append(errs, fmt.Errorf("%w: maxPollRecords must not be negative, got %d",
			ErrInvalidConfig, c.MaxPollRecords))
	}

	if c.Concurrency < 0 {
		errs = append(errs, fmt.Errorf("%w: concurrency must not be negative, got %d",
			ErrInvalidConfig, c.Concurrency))
	}

	if c.RevokeTimeout < 0 {
		errs = append(errs, fmt.Errorf("%w: revokeTimeout must not be negative, got %s",
			ErrInvalidConfig, c.RevokeTimeout))
	}

	return errors.Join(errs...)
}

func (o Offset) kgo() (kgo.Offset, error) {
	switch Offset(strings.ToLower(string(o))) {
	case "", OffsetNewest:
		return kgo.NewOffset().AtEnd(), nil
	case OffsetOldest:
		return kgo.NewOffset().AtStart(), nil
	default:
		return kgo.Offset{}, fmt.Errorf("%w: offset must be %q or %q, got %q",
			ErrInvalidConfig, OffsetNewest, OffsetOldest, string(o))
	}
}
