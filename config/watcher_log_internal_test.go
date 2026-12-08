package config

import (
	"bytes"
	"errors"
	"log/slog"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestChangedPaths(t *testing.T) {
	t.Parallel()

	many := map[string]any{}
	for i := range 25 {
		many["k"+strconv.Itoa(100+i)] = i
	}

	tests := []struct {
		name      string
		old, cur  map[string]any
		limit     int
		wantPaths []string
		wantTotal int
	}{
		{
			name:      "added",
			old:       map[string]any{"a": 1},
			cur:       map[string]any{"a": 1, "b.c": 2},
			limit:     20,
			wantPaths: []string{"b.c"},
			wantTotal: 1,
		},
		{
			name:      "removed",
			old:       map[string]any{"a": 1, "b.c": 2},
			cur:       map[string]any{"a": 1},
			limit:     20,
			wantPaths: []string{"b.c"},
			wantTotal: 1,
		},
		{
			name:      "modified",
			old:       map[string]any{"a": 1, "b": []any{"x"}},
			cur:       map[string]any{"a": 2, "b": []any{"y"}},
			limit:     20,
			wantPaths: []string{"a", "b"},
			wantTotal: 2,
		},
		{
			name:      "mixed and sorted",
			old:       map[string]any{"z": 1, "m": 1, "same": true},
			cur:       map[string]any{"m": 2, "a": 1, "same": true},
			limit:     20,
			wantPaths: []string{"a", "m", "z"},
			wantTotal: 3,
		},
		{
			name:      "identical",
			old:       map[string]any{"a": 1, "b": "x"},
			cur:       map[string]any{"a": 1, "b": "x"},
			limit:     20,
			wantPaths: []string{},
			wantTotal: 0,
		},
		{
			name:      "no previous document",
			old:       nil,
			cur:       map[string]any{"a": 1},
			limit:     20,
			wantPaths: []string{"a"},
			wantTotal: 1,
		},
		{
			name:  "capped with total",
			old:   nil,
			cur:   many,
			limit: 20,
			wantPaths: func() []string {
				out := make([]string, 0, 20)
				for i := range 20 {
					out = append(out, "k"+strconv.Itoa(100+i))
				}

				return out
			}(),
			wantTotal: 25,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			paths, total := changedPaths(tt.old, tt.cur, tt.limit)
			require.NotNil(t, paths)
			assert.Equal(t, tt.wantPaths, paths)
			assert.Equal(t, tt.wantTotal, total)
		})
	}
}

func TestKV_WatchLogsAppliedUpdates(t *testing.T) {
	t.Parallel()

	kv := newFakeKV()
	kv.SetData("/flags.json", []byte(`{"a": 1, "db": {"password": "initial-secret"}}`))

	logs := &logRecorder{}

	cfg, err := New(t.Context(), WithKV(kv), WithWatchedKeys("/flags.json"), noEnv(),
		WithLogger(slog.New(logs)), fastBackoff())
	require.NoError(t, err)

	startRun(t, cfg)
	logs.waitFor(t, "config: watching key")
	assert.Equal(t, "/flags.json", recordAttrs(logs.records("config: watching key")[0])["key"].String())
	assert.Equal(t, slog.LevelDebug, logs.records("config: watching key")[0].Level)

	update := []byte(`{"a": 2, "b": true, "db": {"password": "new-secret"}}`)
	kv.Set("/flags.json", update)
	logs.waitFor(t, "config: watched key updated")

	updates := logs.records("config: watched key updated")
	require.Len(t, updates, 1, "the initial state is not logged as an update")
	assert.Equal(t, slog.LevelInfo, updates[0].Level)

	attrs := recordAttrs(updates[0])
	assert.Equal(t, "/flags.json", attrs["key"].String())
	assert.Equal(t, "put", attrs["event"].String())
	assert.Equal(t, int64(len(update)), attrs["bytes"].Int64())
	assert.Equal(t, []string{"a", "b", "db.password"}, attrs["changed"].Any())
	assert.NotContains(t, attrs, "changed_total")

	// A re-save of the same document still confirms delivery.
	kv.Set("/flags.json", update)
	eventually(t, func() bool { return len(logs.records("config: watched key updated")) == 2 })
	assert.Equal(t, []string{}, recordAttrs(logs.records("config: watched key updated")[1])["changed"].Any())

	kv.Delete("/flags.json")
	logs.waitFor(t, "config: watched key deleted")

	deleted := logs.records("config: watched key deleted")
	require.Len(t, deleted, 1)
	assert.Equal(t, slog.LevelInfo, deleted[0].Level)
	assert.Equal(t, map[string]slog.Value{"key": slog.StringValue("/flags.json")}, recordAttrs(deleted[0]))

	assert.Empty(t, logs.records("config: watch resumed"))

	for _, r := range logs.all() {
		text := recordText(t, r)
		assert.NotContains(t, text, "initial-secret")
		assert.NotContains(t, text, "new-secret")
	}
}

func TestKV_WatchLogsResumedAfterReconnect(t *testing.T) {
	t.Parallel()

	kv := newFakeKV()
	kv.SetData("/flags.json", []byte(`{"v": 1}`))

	logs := &logRecorder{}

	cfg, err := New(t.Context(), WithKV(kv), WithWatchedKeys("/flags.json"), noEnv(),
		WithLogger(slog.New(logs)), fastBackoff())
	require.NoError(t, err)

	startRun(t, cfg)
	logs.waitFor(t, "config: watching key")
	require.True(t, kv.WaitForWatcher("/flags.json", 1, time.Second))

	// Changed while disconnected: the new watch's initial state brings it,
	// and it is logged as a resumed watch, not as an update.
	kv.SetData("/flags.json", []byte(`{"v": 2}`))
	kv.SetError("/flags.json", errors.New("connection lost"))
	logs.waitFor(t, "config: watch resumed")
	eventually(t, func() bool { return Get[int](cfg, "v") == 2 })

	resumed := logs.records("config: watch resumed")[0]
	assert.Equal(t, slog.LevelInfo, resumed.Level)

	attrs := recordAttrs(resumed)
	assert.Equal(t, "/flags.json", attrs["key"].String())
	assert.GreaterOrEqual(t, attrs["attempts"].Int64(), int64(1))
	assert.Equal(t, []string{"v"}, attrs["changed"].Any())
	assert.NotContains(t, attrs, "changed_total")

	assert.Len(t, logs.records("config: watching key"), 1, "only the first watch logs at Debug")
	assert.Empty(t, logs.records("config: watched key updated"))
}

func TestKV_WatchLogsResumedWithoutChanges(t *testing.T) {
	t.Parallel()

	kv := newFakeKV()
	kv.SetData("/flags.json", []byte(`{"v": 1, "token": "resume-secret"}`))

	logs := &logRecorder{}

	cfg, err := New(t.Context(), WithKV(kv), WithWatchedKeys("/flags.json"), noEnv(),
		WithLogger(slog.New(logs)), fastBackoff())
	require.NoError(t, err)

	startRun(t, cfg)
	logs.waitFor(t, "config: watching key")
	require.True(t, kv.WaitForWatcher("/flags.json", 1, time.Second))

	kv.SetError("/flags.json", errors.New("connection lost"))
	logs.waitFor(t, "config: watch resumed")

	resumed := logs.records("config: watch resumed")
	require.Len(t, resumed, 1)
	assert.Equal(t, []string{}, recordAttrs(resumed[0])["changed"].Any())
	assert.NotContains(t, recordAttrs(resumed[0]), "changed_total")
	assert.Empty(t, logs.records("config: watched key updated"))

	for _, r := range logs.all() {
		assert.NotContains(t, recordText(t, r), "resume-secret")
	}
}

func TestKV_WatchLogsChangeBetweenNewAndRun(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		change  func(kv *fakeKV)
		wantMsg string
		want    map[string]slog.Value
	}{
		{
			name: "put",
			change: func(kv *fakeKV) {
				kv.SetData("/flags.json", []byte(`{"a": 2, "db": {"password": "later-secret"}}`))
			},
			wantMsg: "config: watched key updated",
			want: map[string]slog.Value{
				"key":     slog.StringValue("/flags.json"),
				"event":   slog.StringValue("put"),
				"bytes":   slog.IntValue(len(`{"a": 2, "db": {"password": "later-secret"}}`)),
				"changed": slog.AnyValue([]string{"a", "db.password"}),
			},
		},
		{
			name:    "delete",
			change:  func(kv *fakeKV) { kv.DeleteData("/flags.json") },
			wantMsg: "config: watched key deleted",
			want:    map[string]slog.Value{"key": slog.StringValue("/flags.json")},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			kv := newFakeKV()
			kv.SetData("/flags.json", []byte(`{"a": 1, "db": {"password": "initial-secret"}}`))

			logs := &logRecorder{}

			cfg, err := New(t.Context(), WithKV(kv), WithOptionalWatchedKeys("/flags.json"), noEnv(),
				WithLogger(slog.New(logs)), fastBackoff())
			require.NoError(t, err)

			tt.change(kv)
			startRun(t, cfg)
			logs.waitFor(t, "config: watching key")

			recs := logs.records(tt.wantMsg)
			require.Len(t, recs, 1, "a change between New and Run is logged on the first watch")
			assert.Equal(t, slog.LevelInfo, recs[0].Level)

			got := recordAttrs(recs[0])
			require.Len(t, got, len(tt.want))

			for k, v := range tt.want {
				assert.Equal(t, v.Any(), got[k].Any(), k)
			}

			assert.Empty(t, logs.records("config: watch resumed"))

			for _, r := range logs.all() {
				text := recordText(t, r)
				assert.NotContains(t, text, "initial-secret")
				assert.NotContains(t, text, "later-secret")
			}
		})
	}
}

func TestKV_WatchLogsNoUpdateForUnchangedFirstWatch(t *testing.T) {
	t.Parallel()

	kv := newFakeKV()
	kv.SetData("/flags.json", []byte(`{"a": 1}`))

	logs := &logRecorder{}

	cfg, err := New(t.Context(), WithKV(kv), WithWatchedKeys("/flags.json"), noEnv(),
		WithLogger(slog.New(logs)), fastBackoff())
	require.NoError(t, err)

	// Same content, different bytes: the parsed document is unchanged.
	kv.SetData("/flags.json", []byte(`{ "a": 1 }`))
	startRun(t, cfg)
	logs.waitFor(t, "config: watching key")

	assert.Empty(t, logs.records("config: watched key updated"))
	assert.Empty(t, logs.records("config: watched key deleted"))
}

// all returns every record kept so far.
func (l *logRecorder) all() []slog.Record {
	l.mu.Lock()
	defer l.mu.Unlock()

	return append([]slog.Record(nil), l.recs...)
}

func recordAttrs(r slog.Record) map[string]slog.Value {
	out := map[string]slog.Value{}

	r.Attrs(func(a slog.Attr) bool {
		out[a.Key] = a.Value

		return true
	})

	return out
}

// recordText renders r as a text log line.
func recordText(t *testing.T, r slog.Record) string {
	t.Helper()

	var buf bytes.Buffer
	require.NoError(t, slog.NewTextHandler(&buf, nil).Handle(t.Context(), r))

	return buf.String()
}
