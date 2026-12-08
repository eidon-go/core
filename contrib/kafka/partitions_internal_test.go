package kafka

import (
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kgo"
)

const testEpoch = 3

func testRecord(offset int64) *kgo.Record {
	return &kgo.Record{Topic: "orders", Partition: 0, Offset: offset, LeaderEpoch: testEpoch}
}

func testOffset(offset int64) kgo.EpochOffset {
	return kgo.EpochOffset{Epoch: testEpoch, Offset: offset}
}

// testRun is a run on a client that never connects: no consumer group, so
// marks are no-ops in franz-go, and no partition is ever fetched.
func testRun(t *testing.T) *run {
	t.Helper()

	client, err := kgo.NewClient(kgo.SeedBrokers("127.0.0.1:1"))
	require.NoError(t, err)
	t.Cleanup(client.Close)

	c := &Consumer{
		logger:      slog.New(slog.DiscardHandler),
		maxPoll:     DefaultMaxPollRecords,
		concurrency: 1,
	}

	stop, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)

	r := newRun(stop, t.Context(), cancel, c, client)
	t.Cleanup(r.stopAll)

	return r
}

// testPartition is a partition with no worker: its records are only queued.
func testPartition(r *run) *partition {
	return &partition{
		tp:       topicPartition{topic: "orders", partition: 0},
		stop:     r.stop,
		work:     r.work,
		pauseAt:  r.c.maxPoll,
		resumeAt: r.c.maxPoll,
		wake:     make(chan struct{}, 1),
	}
}

func TestPartition_FirstUnhandled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		do   func(r *run, p *partition)
		want kgo.EpochOffset
		ok   bool
	}{
		{
			name: "nothing fetched",
			do:   func(*run, *partition) {},
		},
		{
			name: "the first record pushed",
			do: func(r *run, p *partition) {
				p.push(r.client, []*kgo.Record{testRecord(5), testRecord(6)})
				p.push(r.client, []*kgo.Record{testRecord(7)})
			},
			want: testOffset(5),
			ok:   true,
		},
		{
			name: "after the last mark",
			do: func(r *run, p *partition) {
				p.push(r.client, []*kgo.Record{testRecord(5), testRecord(6), testRecord(7)})
				p.mark(r.client, testRecord(5))
				p.mark(r.client, testRecord(6))
			},
			want: testOffset(7),
			ok:   true,
		},
		{
			name: "the record a pause rewinds to",
			do: func(r *run, p *partition) {
				p.push(r.client, []*kgo.Record{testRecord(5), testRecord(6), testRecord(9)})
				p.mark(r.client, testRecord(6))
				r.pause(p, testRecord(9), errors.New("invalid"))
			},
			want: testOffset(9),
			ok:   true,
		},
		{
			name: "a fenced worker marks nothing",
			do: func(r *run, p *partition) {
				p.push(r.client, []*kgo.Record{testRecord(5), testRecord(6)})
				p.fence()
				assert.False(t, p.mark(r.client, testRecord(5)))
				r.pause(p, testRecord(6), errors.New("invalid"))
			},
			want: testOffset(5),
			ok:   true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			r := testRun(t)
			p := testPartition(r)

			tt.do(r, p)

			got, ok := p.firstUnhandled()
			assert.Equal(t, tt.ok, ok)
			assert.Equal(t, tt.want, got)
		})
	}
}

// A revoke returns the first unhandled offsets of the stopped partitions
// that fetched records, and none once the run is stopping.
func TestRun_RevokeReturnsTheFirstUnhandledOffsets(t *testing.T) {
	t.Parallel()

	revoked := map[string][]int32{"orders": {0, 1, 2}}

	start := func(r *run, partition int32, fetched bool) {
		r.mu.Lock()
		p := r.startPartition(topicPartition{topic: "orders", partition: partition})
		r.mu.Unlock()

		if fetched { // set by hand: a push would hand records to the worker
			p.mu.Lock()
			p.fetched, p.unhandled = true, testOffset(int64(partition)+10)
			p.mu.Unlock()
		}
	}

	t.Run("revoked", func(t *testing.T) {
		t.Parallel()

		r := testRun(t)
		start(r, 0, true)
		start(r, 1, false)
		start(r, 3, true) // not revoked

		got := r.revoke(t.Context(), revoked, time.Minute)

		assert.Equal(t, map[string]map[int32]kgo.EpochOffset{"orders": {0: testOffset(10)}}, got)
		assert.Contains(t, r.parts, topicPartition{topic: "orders", partition: 3}, "the other partitions go on")
	})

	t.Run("stopping", func(t *testing.T) {
		t.Parallel()

		r := testRun(t)
		start(r, 0, true)
		r.cancel()

		assert.Nil(t, r.revoke(t.Context(), revoked, time.Minute))
	})
}
