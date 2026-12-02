package clickhouse

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/avast/retry-go/v4"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.k6.io/k6/v2/metrics"
	"go.k6.io/k6/v2/output"
)

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		params  output.Params
		wantErr string // substring; empty means New must succeed
		check   func(t *testing.T, o *clickhouseOutput)
	}{
		{
			name:   "defaults",
			params: output.Params{Logger: newTestLogger(t)},
			check: func(t *testing.T, o *clickhouseOutput) {
				assert.Equal(t, "localhost:9000", o.config.Addr)
			},
		},
		{
			name: "json config",
			params: output.Params{
				Logger: newTestLogger(t),
				JSONConfig: mustMarshalJSON(map[string]any{
					"addr":         "clickhouse:9000",
					"database":     "metrics",
					"table":        "k6_samples",
					"pushInterval": "5s",
				}),
			},
			check: func(t *testing.T, o *clickhouseOutput) {
				assert.Equal(t, "clickhouse:9000", o.config.Addr)
				assert.Equal(t, "metrics", o.config.Database)
				assert.Equal(t, "k6_samples", o.config.Table)
				assert.Equal(t, 5*time.Second, o.config.PushInterval)
			},
		},
		{
			name: "url config",
			params: output.Params{
				Logger:         newTestLogger(t),
				ConfigArgument: "localhost:9000?database=test&table=samples",
			},
			check: func(t *testing.T, o *clickhouseOutput) {
				assert.Equal(t, "test", o.config.Database)
				assert.Equal(t, "samples", o.config.Table)
			},
		},
		{
			name: "bad json",
			params: output.Params{
				Logger:     newTestLogger(t),
				JSONConfig: []byte(`{invalid`),
			},
			wantErr: "json config: invalid character",
		},
		{
			name: "invalid option value",
			params: output.Params{
				Logger: newTestLogger(t),
				JSONConfig: mustMarshalJSON(map[string]any{
					"pushInterval": "not-a-duration",
				}),
			},
			wantErr: "invalid pushInterval",
		},
		{
			name: "unknown option",
			params: output.Params{
				Logger:     newTestLogger(t),
				JSONConfig: mustMarshalJSON(map[string]any{"databse": "k6"}),
			},
			wantErr: `unknown option "databse"`,
		},
		{
			name: "unknown schema mode",
			params: output.Params{
				Logger:     newTestLogger(t),
				JSONConfig: mustMarshalJSON(map[string]any{"schemaMode": "nope"}),
			},
			wantErr: `unknown schemaMode "nope"`,
		},
		{
			name: "bad TLS file",
			params: output.Params{
				Logger: newTestLogger(t),
				JSONConfig: mustMarshalJSON(map[string]any{
					"tlsEnabled": true,
					"tlsCAFile":  "/nonexistent/ca.pem",
				}),
			},
			wantErr: "invalid TLS configuration",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out, err := New(tt.params)

			if tt.wantErr != "" {
				require.Error(t, err)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Nil(t, out)
				return
			}

			require.NoError(t, err)
			require.NotNil(t, out)

			o, ok := out.(*clickhouseOutput)
			require.True(t, ok, "output should be of type *clickhouseOutput")
			assert.NotNil(t, o.logger)
			if tt.check != nil {
				tt.check(t, o)
			}
		})
	}
}

func TestNew_LoggerFallback(t *testing.T) {
	t.Parallel()

	t.Run("uses the provided logger", func(t *testing.T) {
		t.Parallel()
		out, err := New(output.Params{Logger: newTestLogger(t)})
		require.NoError(t, err)
		assert.NotNil(t, out.(*clickhouseOutput).logger)
	})

	t.Run("falls back to a default logger when none is provided", func(t *testing.T) {
		t.Parallel()
		out, err := New(output.Params{})
		require.NoError(t, err)
		assert.NotNil(t, out.(*clickhouseOutput).logger)
	})
}

func TestNew_WarnsOnUnknownEnvVars(t *testing.T) {
	t.Parallel()

	logger, hook := logrustest.NewNullLogger()
	_, err := New(output.Params{
		Logger: logger,
		Environment: map[string]string{
			"K6_CLICKHOUSE_DB":       "k6",
			"K6_CLICKHOUSE_DATABASE": "metrics",
		},
	})
	require.NoError(t, err)
	require.Len(t, hook.AllEntries(), 1)
	assert.Equal(t, logrus.WarnLevel, hook.LastEntry().Level)
	assert.Equal(t, "Ignoring unknown environment variables: K6_CLICKHOUSE_DATABASE", hook.LastEntry().Message)
}

func TestOutput_Description(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		config   config
		expected string
	}{
		{
			name: "default config",
			config: config{
				Addr:       "localhost:9000",
				Database:   "k6",
				Table:      "samples",
				SchemaMode: "simple",
			},
			expected: "clickhouse (localhost:9000, k6.samples, schema=simple)",
		},
		{
			name: "custom config",
			config: config{
				Addr:       "clickhouse.example.com:9000",
				Database:   "production",
				Table:      "metrics",
				SchemaMode: "compatible",
			},
			expected: "clickhouse (clickhouse.example.com:9000, production.metrics, schema=compatible)",
		},
		{
			name: "ipv6 address",
			config: config{
				Addr:       "[::1]:9000",
				Database:   "test",
				Table:      "samples",
				SchemaMode: "simple",
			},
			expected: "clickhouse ([::1]:9000, test.samples, schema=simple)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := &clickhouseOutput{config: tt.config}
			assert.Equal(t, tt.expected, out.Description())
		})
	}
}

func TestIsRetryableError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		err      error
		expected bool
	}{
		{"nil error", nil, false},
		{"io.EOF", io.EOF, true},
		{"io.ErrUnexpectedEOF", io.ErrUnexpectedEOF, true},
		{"wrapped io.EOF", fmt.Errorf("read failed: %w", io.EOF), true},
		{"wrapped io.ErrUnexpectedEOF", fmt.Errorf("read failed: %w", io.ErrUnexpectedEOF), true},
		{"wrapped driver.ErrBadConn", fmt.Errorf("failed to prepare statement: %w", driver.ErrBadConn), true},
		{"commitError wrapping driver.ErrBadConn", &commitError{err: driver.ErrBadConn}, false},
		{"thereof should not match the EOF pattern", errors.New("the value thereof is invalid"), false},
		{"whereof should not match the EOF pattern", errors.New("the source whereof is unknown"), false},
		{"connection refused", errors.New("dial tcp 127.0.0.1:9000: connection refused"), true},
		{"connection reset", errors.New("read: connection reset by peer"), true},
		{"i/o timeout", errors.New("read tcp: i/o timeout"), true},
		{"no such host", errors.New("dial tcp: lookup ch: no such host"), true},
		{"network unreachable", errors.New("dial tcp: network is unreachable"), true},
		{"broken pipe", errors.New("write: broken pipe"), true},
		{"data validation error is not retryable", errors.New("invalid data type for column"), false},
		{"net.Error", &net.OpError{Op: "dial", Err: errors.New("connection refused")}, true},
		// An attempt cut off by insertTimeout must be retried with a fresh deadline.
		{"deadline exceeded", fmt.Errorf("failed to prepare statement: %w", context.DeadlineExceeded), true},
		{"context.Canceled", context.Canceled, false},
		{"server exception", &clickhouse.Exception{Code: 252, Message: "Too many parts"}, false},
		{"commitError is not retryable", &commitError{err: errors.New("connection lost during commit")}, false},
		{
			"wrapped commitError is not retryable",
			fmt.Errorf("flush failed: %w", &commitError{err: io.EOF}),
			false,
		},
		{
			"commitError inside retry-go's error list is not retryable, regardless of position",
			retry.Error{errors.New("transient blip"), &commitError{err: errors.New("connection lost during commit")}},
			false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.expected, isRetryableError(tt.err))
		})
	}
}

func TestCommitError(t *testing.T) {
	t.Parallel()

	inner := errors.New("timeout")
	ce := &commitError{err: inner}

	assert.Equal(t, "commit error: timeout", ce.Error())
	assert.Equal(t, inner, errors.Unwrap(ce))
}

func TestBound(t *testing.T) {
	t.Parallel()

	newSamples := func(values ...float64) []metrics.Sample {
		samples := make([]metrics.Sample, len(values))
		for i, v := range values {
			samples[i] = metrics.Sample{Value: v}
		}
		return samples
	}

	tests := []struct {
		name        string
		samples     []metrics.Sample
		limit       int
		policy      string
		wantValues  []float64
		wantDropped int
	}{
		{
			name:        "under limit keeps everything, oldest policy",
			samples:     newSamples(1, 2, 3),
			limit:       5,
			policy:      dropOldest,
			wantValues:  []float64{1, 2, 3},
			wantDropped: 0,
		},
		{
			name:        "at limit keeps everything, newest policy",
			samples:     newSamples(1, 2, 3),
			limit:       3,
			policy:      dropNewest,
			wantValues:  []float64{1, 2, 3},
			wantDropped: 0,
		},
		{
			name:        "over limit drops oldest",
			samples:     newSamples(1, 2, 3, 4, 5),
			limit:       3,
			policy:      dropOldest,
			wantValues:  []float64{3, 4, 5},
			wantDropped: 2,
		},
		{
			name:        "over limit drops newest",
			samples:     newSamples(1, 2, 3, 4, 5),
			limit:       3,
			policy:      dropNewest,
			wantValues:  []float64{1, 2, 3},
			wantDropped: 2,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			kept, dropped := bound(tt.samples, tt.limit, tt.policy)
			assert.Equal(t, tt.wantDropped, dropped)

			require.Len(t, kept, len(tt.wantValues))
			for i, want := range tt.wantValues {
				assert.Equal(t, want, kept[i].Value)
			}
		})
	}
}

func TestFlush_NoSamplesIsANoOp(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t)
	o.flush()

	assert.Zero(t, o.stats.flushFailures)
	assert.Zero(t, o.stats.written)
}

func TestFlush_FailureBuffersSamples(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2), makeSamples(t, 3)})
	o.flush()

	assert.Len(t, o.pending, 3)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
	assert.Zero(t, o.stats.dropped)
	assert.Zero(t, o.stats.written)
	assert.Zero(t, o.stats.retries, "errNotStarted must not be retried")

	// The next flush retries pending samples first, then the new ones.
	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 4)})
	o.flush()

	require.Len(t, o.pending, 4)
	for i, s := range o.pending {
		assert.Equal(t, float64(i+1), s.Value)
	}
	assert.Equal(t, uint64(2), o.stats.flushFailures)
}

// TestFlush_ReplaysPendingAfterRecovery guards the point of the pending
// buffer: once the database accepts writes again, buffered samples are written
// ahead of the new ones, exactly once.
func TestFlush_ReplaysPendingAfterRecovery(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{beginErrs: []error{errors.New("server unavailable")}}
	o := newTestOutput(t)
	useFakeDB(t, o, fake)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2)})
	o.flush()
	require.Len(t, o.pending, 2)
	require.Empty(t, fake.values())

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 3)})
	o.flush()

	assert.Empty(t, o.pending)
	assert.Equal(t, []float64{1, 2, 3}, fake.values())
	assert.Equal(t, int32(1), fake.commits.Load(), "one batch, committed once")
	assert.True(t, fake.committed.Load())
	assert.Equal(t, uint64(3), o.stats.written)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
	assert.Equal(t, uint64(1), o.stats.insertErrors)
	assert.Zero(t, o.stats.dropped)
}

// TestFlush_RetriedAttemptsCountInsertErrors guards that every failed insert
// attempt is counted, retries included, and that the batch counts as written
// only once a commit succeeds.
func TestFlush_RetriedAttemptsCountInsertErrors(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{beginErrs: []error{io.EOF, io.EOF}}
	o := newTestOutput(t, map[string]any{
		"retryAttempts": 3,
		"retryDelay":    "1ms",
		"retryMaxDelay": "1ms",
	})
	useFakeDB(t, o, fake)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2)})
	o.flush()

	assert.Equal(t, uint64(2), o.stats.insertErrors)
	assert.Equal(t, uint64(2), o.stats.retries)
	assert.Equal(t, uint64(2), o.stats.written)
	assert.Equal(t, int32(1), fake.commits.Load())
	assert.Zero(t, o.stats.flushFailures)
}

// TestFlush_CommitErrorIsNotBuffered guards at-most-once delivery: a failed
// Commit may already be persisted, so the batch is neither retried (even for
// an error that is retryable before Commit) nor kept for the next flush.
func TestFlush_CommitErrorIsNotBuffered(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{commitErr: io.EOF}
	o := newTestOutput(t)
	useFakeDB(t, o, fake)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2)})
	o.flush()

	assert.Empty(t, o.pending, "an ambiguous batch must not be re-sent")
	assert.Equal(t, int32(1), fake.commits.Load(), "a commit error must not be retried")
	assert.Zero(t, o.stats.retries)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
	assert.Zero(t, o.stats.dropped)
	assert.Zero(t, o.stats.written, "a failed commit is not a processed sample")
	assert.Equal(t, uint64(2), o.stats.uncommitted)
	assert.Equal(t, uint64(1), o.stats.insertErrors)

	// The next flush sends only the new sample.
	fake.commitErr = nil
	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 3)})
	o.flush()
	assert.Equal(t, []float64{1, 2, 3}, fake.values())
	assert.Equal(t, int32(2), fake.commits.Load())
}

// TestFlush_TooManyPartsIsBuffered: the server checks the parts limit before it
// writes anything, so that rejection is not ambiguous. The batch is kept for
// the next flush, not retried within this one, and not sent twice.
func TestFlush_TooManyPartsIsBuffered(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{commitErr: &clickhouse.Exception{Code: 252, Message: "Too many parts (301 with average size of 1.16 KiB) in table 'k6.samples'"}}
	o := newTestOutput(t)
	useFakeDB(t, o, fake)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2)})
	o.flush()

	assert.Len(t, o.pending, 2, "a rejected batch is kept for the next flush")
	assert.Equal(t, int32(1), fake.commits.Load(), "the parts limit does not clear within a backoff")
	assert.Zero(t, o.stats.uncommitted)
	assert.Zero(t, o.stats.retries)
	assert.Zero(t, o.stats.dropped)
	assert.Zero(t, o.stats.written)
	assert.False(t, fake.committed.Load(), "nothing was committed")

	fake.commitErr = nil
	o.flush()
	assert.Empty(t, o.pending)
	assert.True(t, fake.committed.Load())
	assert.Equal(t, int32(2), fake.commits.Load())
	assert.Equal(t, uint64(2), o.stats.written, "the kept batch is sent once")
}

// TestFlush_OtherServerExceptionIsNotBuffered: only the parts limit is known to
// reject before writing; any other server exception stays ambiguous. That
// includes the partitions-per-block limit, which shares the code but would
// fail again on every replay.
func TestFlush_OtherServerExceptionIsNotBuffered(t *testing.T) {
	t.Parallel()

	for _, exc := range []*clickhouse.Exception{
		{Code: 241, Message: "Memory limit exceeded"},
		{Code: 252, Message: "Too many partitions for single INSERT block (more than 100)"},
	} {
		t.Run(exc.Message, func(t *testing.T) {
			t.Parallel()

			fake := &fakeDB{commitErr: exc}
			o := newTestOutput(t)
			useFakeDB(t, o, fake)

			o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2)})
			o.flush()

			assert.Empty(t, o.pending)
			assert.Equal(t, uint64(2), o.stats.uncommitted)
			assert.Zero(t, o.stats.retries)
		})
	}
}

func TestFlush_BufferOverflowDropsSamples(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t, map[string]any{"bufferMaxSamples": 2, "bufferDropPolicy": dropOldest})

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2, 3)})
	o.flush()

	require.Len(t, o.pending, 2)
	assert.Equal(t, 2.0, o.pending[0].Value)
	assert.Equal(t, uint64(1), o.stats.dropped)
}

func TestFlush_BufferingDisabledDropsSamples(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t, map[string]any{"bufferEnabled": false})

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2, 3)})
	o.flush()

	assert.Empty(t, o.pending)
	assert.Equal(t, uint64(3), o.stats.dropped)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
}

// TestWrite_ConvertsOnce guards that conversion happens once per write, not
// once per retry attempt, and that samples failing conversion are not
// re-buffered.
func TestWrite_ConvertsOnce(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t, map[string]any{
		"retryAttempts": 3,
		"retryDelay":    "1ms",
		"retryMaxDelay": "1ms",
	})
	o.schema = negativeFailsSchema{}
	o.db = refusingDB(t)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, -1, 2, -2, 3)})
	o.flush()

	assert.Equal(t, uint64(2), o.stats.convertErrors, "convert errors must be counted once, not per attempt")
	assert.Equal(t, uint64(3), o.stats.retries, "retries must not count the final attempt")
	assert.Equal(t, uint64(4), o.stats.insertErrors, "every failed attempt counts, the final one too")
	assert.Equal(t, uint64(1), o.stats.flushFailures)
	assert.Zero(t, o.stats.written)

	require.Len(t, o.pending, 3, "only converted samples are re-buffered")
	for i, s := range o.pending {
		assert.Equal(t, float64(i+1), s.Value)
	}
}

func TestWrite_AllConvertErrors(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t)
	o.schema = negativeFailsSchema{}

	kept, err := o.write(t.Context(), makeSamples(t, -1, -2))
	require.NoError(t, err, "nothing to insert is not an insert failure")
	assert.Empty(t, kept)
	assert.Equal(t, uint64(2), o.stats.convertErrors)
}

// TestWrite_RetryCancelledDuringBackoff guards that a retry cut short by ctx
// during the backoff wait is not counted.
func TestWrite_RetryCancelledDuringBackoff(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t, map[string]any{
		"retryAttempts": 3,
		"retryDelay":    "1m",
		"retryMaxDelay": "1m",
	})
	o.db = refusingDB(t)

	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	_, err := o.write(ctx, makeSamples(t, 1))
	require.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Zero(t, o.stats.retries)
}

func TestInsertRows_NotStarted(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t)
	err := o.insertRows(t.Context(), [][]any{{1}})
	require.ErrorIs(t, err, errNotStarted)
	assert.False(t, isRetryableError(err))
}

// TestInsertRows_ContextDoneBeforeCommit guards that rows whose context ends
// before Commit are reported as lost, not as an ambiguous commit error
// counted as written: database/sql rolls such a transaction back.
func TestInsertRows_ContextDoneBeforeCommit(t *testing.T) {
	t.Parallel()

	for _, cancelled := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancelled=%v", cancelled), func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fake := &fakeDB{}
			if cancelled {
				fake.cancel = cancel
			}
			o := newTestOutput(t)
			useFakeDB(t, o, fake)

			err := o.insertRows(ctx, [][]any{{1}})
			if !cancelled {
				require.NoError(t, err)
				assert.True(t, fake.committed.Load())
				assert.Equal(t, uint64(1), o.stats.written)
				return
			}
			require.ErrorIs(t, err, context.Canceled)
			assert.False(t, isCommitError(err))
			assert.False(t, fake.committed.Load())
			assert.Zero(t, o.stats.written)
		})
	}
}

// TestWrite_ContextEndedDuringExecKeepsRows guards that an Exec failing because
// the attempt's context ended is not blamed on the row it happened to reach.
func TestWrite_ContextEndedDuringExecKeepsRows(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	fake := &fakeDB{cancel: cancel} // the first Exec ends the context, so the second fails
	o := newTestOutput(t)
	useFakeDB(t, o, fake)

	kept, err := o.write(ctx, makeSamples(t, 1, 2, 3))

	require.ErrorIs(t, err, context.Canceled)
	assert.Len(t, kept, 3)
	assert.Zero(t, o.stats.dropped)
}

// TestWrite_PrepareAndExecFailures guards that a failure before Commit aborts
// the batch uncommitted and unwritten, and counts as one failed insert attempt
// whichever step failed. Plain errors are used because database/sql retries
// driver.ErrBadConn itself and write retries only transient errors.
func TestWrite_PrepareAndExecFailures(t *testing.T) {
	t.Parallel()

	injected := errors.New("injected failure")
	tests := []struct {
		name       string
		prepareErr error
		execErr    error
	}{
		{"prepare fails", injected, nil},
		{"exec fails on the second row", nil, injected},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := &fakeDB{prepareErr: tt.prepareErr, execErr: tt.execErr, rejectValue: 2}
			o := newTestOutput(t)
			useFakeDB(t, o, fake)

			_, err := o.write(t.Context(), makeSamples(t, 1, 2))

			require.ErrorIs(t, err, injected)
			assert.False(t, isCommitError(err))
			assert.Zero(t, fake.commits.Load(), "the batch must not be committed")
			assert.Zero(t, o.stats.written)
			assert.Equal(t, uint64(1), o.stats.insertErrors)
		})
	}
}

// TestInsertRows_BoundsEachAttempt guards that the driver always gets a
// deadline: without one clickhouse-go waits 5 minutes for a read and has no
// write deadline, so a hung server would stall flushes and Stop.
func TestInsertRows_BoundsEachAttempt(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{}
	o := newTestOutput(t)
	useFakeDB(t, o, fake)

	require.NoError(t, o.insertRows(t.Context(), [][]any{{1}}))

	fake.mu.Lock()
	deadline := fake.deadline
	fake.mu.Unlock()
	require.False(t, deadline.IsZero(), "the insert must carry a deadline")
	assert.LessOrEqual(t, time.Until(deadline), insertTimeout)
}

// TestStart_BoundsConnectAndSchemaCreation guards that Start's ping and both DDL
// statements run under one deadline: without it a server that stops answering
// stalls k6 start-up for clickhouse-go's 5-minute read timeout.
func TestStart_BoundsConnectAndSchemaCreation(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{}
	o := newTestOutput(t, map[string]any{"pushInterval": "1h"})
	o.openDB = func(*clickhouse.Options) *sql.DB { return sql.OpenDB(fake) }

	before := time.Now()
	require.NoError(t, o.Start())
	after := time.Now()
	require.NoError(t, o.Stop())

	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Len(t, fake.execs, 2)
	assert.Equal(t, "CREATE DATABASE IF NOT EXISTS "+escapeIdentifier(o.config.Database), fake.execs[0])
	assert.Equal(t, o.schema.CreateTable(o.table), fake.execs[1])
	for name, deadline := range map[string]time.Time{
		"ping":            fake.pingDeadline,
		"create database": fake.execDeadlines[0],
		"create table":    fake.execDeadlines[1],
	} {
		require.False(t, deadline.IsZero(), "%s must carry a deadline", name)
		assert.False(t, deadline.Before(before.Add(startTimeout)), "%s deadline must be startTimeout from Start, not sooner", name)
		assert.False(t, deadline.After(after.Add(startTimeout)), "%s deadline must be startTimeout from Start, not later", name)
	}
	assert.Equal(t, fake.pingDeadline, fake.execDeadlines[0], "ping and DDL must share one deadline")
	assert.Equal(t, fake.pingDeadline, fake.execDeadlines[1], "ping and DDL must share one deadline")
}

// TestStart_SkipSchemaCreationIssuesNoDDL guards that skipSchemaCreation leaves
// the database and table alone, for accounts that may not create them.
func TestStart_SkipSchemaCreationIssuesNoDDL(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{}
	o := newTestOutput(t, map[string]any{"pushInterval": "1h", "skipSchemaCreation": true})
	o.openDB = func(*clickhouse.Options) *sql.DB { return sql.OpenDB(fake) }

	require.NoError(t, o.Start())
	require.NoError(t, o.Stop())

	fake.mu.Lock()
	defer fake.mu.Unlock()
	assert.Empty(t, fake.execs)
}

// TestStart_FailureLeavesNoConnection guards that a failed ping or schema
// creation is returned wrapped and leaves no usable connection behind.
func TestStart_FailureLeavesNoConnection(t *testing.T) {
	t.Parallel()

	injected := errors.New("server unavailable")
	tests := []struct {
		name      string
		fake      *fakeDB
		wantErr   string
		wantExecs int // DDL statements issued before Start gave up
	}{
		{"ping fails", &fakeDB{pingErr: injected}, "localhost:9000", 0},
		{"schema creation fails", &fakeDB{ddlErr: injected}, "failed to create database", 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			o := newTestOutput(t, map[string]any{"pushInterval": "1h"})
			db := sql.OpenDB(tt.fake)
			o.openDB = func(*clickhouse.Options) *sql.DB { return db }

			err := o.Start()

			require.ErrorIs(t, err, injected)
			assert.ErrorContains(t, err, tt.wantErr)
			assert.Nil(t, o.db)
			assert.ErrorContains(t, db.PingContext(t.Context()), "database is closed", "Start closes the connection it opened")
			tt.fake.mu.Lock()
			defer tt.fake.mu.Unlock()
			assert.Len(t, tt.fake.execs, tt.wantExecs)
		})
	}
}

// TestAddMetricSamples_ConcurrentWithFlusher guards that samples added from
// many goroutines while the flusher runs are all written exactly once.
func TestAddMetricSamples_ConcurrentWithFlusher(t *testing.T) {
	t.Parallel()

	const goroutines, perGoroutine = 8, 100
	values := make([]float64, 0, goroutines*perGoroutine)
	for g := range goroutines {
		for i := range perGoroutine {
			values = append(values, float64(g*1000+i))
		}
	}
	// Built up front: makeSamples uses t, and require must not run off the test goroutine.
	samples := makeSamples(t, values...)

	fake := &fakeDB{}
	o := newTestOutput(t, map[string]any{"pushInterval": "1ms"})
	o.openDB = func(*clickhouse.Options) *sql.DB { return sql.OpenDB(fake) }
	require.NoError(t, o.Start())

	var wg sync.WaitGroup
	for g := range goroutines {
		wg.Go(func() {
			for i := range perGoroutine {
				o.AddMetricSamples([]metrics.SampleContainer{samples[g*perGoroutine+i]})
			}
		})
	}
	wg.Wait()
	require.NoError(t, o.Stop())

	assert.ElementsMatch(t, values, fake.values())
	assert.Equal(t, uint64(len(values)), o.stats.written)
}

// TestFlush_RejectedRowIsDroppedAlone guards that a row the driver rejects
// outright is dropped on its own, so the rest of the batch can go out on the
// next flush instead of failing on the same row forever.
func TestFlush_RejectedRowIsDroppedAlone(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{execErr: errors.New("cannot convert value"), rejectValue: 2}
	o := newTestOutput(t)
	o.schema = negativeFailsSchema{} // -1 fails conversion, so row and sample indexes must still line up
	useFakeDB(t, o, fake)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, -1, 1, 2, 3)})
	o.flush()

	require.Len(t, o.pending, 2)
	assert.Equal(t, []float64{1, 3}, []float64{o.pending[0].Value, o.pending[1].Value})
	assert.Equal(t, uint64(1), o.stats.dropped)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
	assert.Zero(t, fake.commits.Load())
	assert.Empty(t, fake.values())

	// The rejected row is gone, so the rest now goes through.
	o.flush()

	assert.Empty(t, o.pending)
	assert.Equal(t, []float64{1, 3}, fake.values())
	assert.Equal(t, uint64(2), o.stats.written)
	assert.Equal(t, uint64(1), o.stats.dropped)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
}

// TestFlush_RetryableExecFailureKeepsRow guards that only a rejection that
// retrying cannot fix drops a row: a transient failure on the same row
// buffers the whole batch.
func TestFlush_RetryableExecFailureKeepsRow(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{execErr: io.EOF, rejectValue: 2}
	o := newTestOutput(t, map[string]any{
		"retryAttempts": 2,
		"retryDelay":    "1ms",
		"retryMaxDelay": "1ms",
	})
	useFakeDB(t, o, fake)

	o.AddMetricSamples([]metrics.SampleContainer{makeSamples(t, 1, 2, 3)})
	o.flush()

	assert.Len(t, o.pending, 3)
	assert.Zero(t, o.stats.dropped)
	assert.Equal(t, uint64(2), o.stats.retries)
	assert.Equal(t, uint64(1), o.stats.flushFailures)
}

// TestStop_DrainCountsRejectedRowAndRest guards the shutdown drain accounting
// for a rejected row: it is dropped, and so are the other samples, which the
// single drain attempt cannot write because the batch aborts on that row.
func TestStop_DrainCountsRejectedRowAndRest(t *testing.T) {
	t.Parallel()

	fake := &fakeDB{execErr: errors.New("cannot convert value"), rejectValue: 2}
	o := newTestOutput(t)
	useFakeDB(t, o, fake)
	o.pending = append(o.pending, makeSamples(t, 1, 2, 3)...)

	require.NoError(t, o.Stop())

	assert.Empty(t, o.pending)
	assert.Equal(t, uint64(3), o.stats.dropped)
	assert.Zero(t, o.stats.written)
	assert.Zero(t, fake.commits.Load())
}

// TestStop_DrainsPendingAndAccountsLoss guards the shutdown drain path:
// pending must be emptied, and samples that cannot be drained (here, because
// Start never ran) must be counted as dropped rather than silently lost.
func TestStop_DrainsPendingAndAccountsLoss(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t)

	// Simulate samples buffered during a prior outage. db is nil, so the drain
	// has nowhere to write them, exercising the loss accounting.
	o.pending = append(o.pending, makeSamples(t, 1)...)
	o.pending = append(o.pending, makeSamples(t, 1)...)
	require.Len(t, o.pending, 2)

	require.NoError(t, o.Stop())

	assert.Empty(t, o.pending, "pending should be emptied by the shutdown drain")
	assert.Equal(t, uint64(2), o.stats.dropped,
		"undrainable pending samples must be counted as dropped on shutdown")
	assert.Zero(t, o.stats.retries)

	// A second Stop is a no-op: it must not drain or count anything again.
	o.pending = append(o.pending, makeSamples(t, 1)...)
	require.NoError(t, o.Stop())
	assert.Len(t, o.pending, 1, "second Stop must not drain")
	assert.Equal(t, uint64(2), o.stats.dropped)
}

// TestStop_DrainsPendingToDB guards the shutdown drain against a connected
// database: pending samples are written, and a commit error — ambiguous, the
// server may hold the rows — is counted as uncommitted, not as written or
// dropped, and shows in the summary line.
func TestStop_DrainsPendingToDB(t *testing.T) {
	t.Parallel()

	for _, commitErr := range []error{nil, io.EOF} {
		t.Run(fmt.Sprintf("commitErr=%v", commitErr), func(t *testing.T) {
			t.Parallel()

			fake := &fakeDB{commitErr: commitErr}
			o := newTestOutput(t)
			useFakeDB(t, o, fake)
			logger, hook := logrustest.NewNullLogger()
			o.logger = logger
			o.pending = append(o.pending, makeSamples(t, 1, 2)...)

			require.NoError(t, o.Stop())

			wantWritten, wantUncommitted, wantLevel := uint64(2), uint64(0), logrus.InfoLevel
			if commitErr != nil {
				wantWritten, wantUncommitted, wantLevel = 0, 2, logrus.WarnLevel
			}
			assert.Empty(t, o.pending)
			assert.Equal(t, []float64{1, 2}, fake.values())
			assert.Equal(t, int32(1), fake.commits.Load(), "the drain commits once")
			assert.Equal(t, commitErr == nil, fake.committed.Load())
			assert.Equal(t, wantWritten, o.stats.written)
			assert.Equal(t, wantUncommitted, o.stats.uncommitted)
			assert.Zero(t, o.stats.dropped)
			assert.Zero(t, o.stats.retries)

			summary := hook.LastEntry()
			require.Equal(t, "ClickHouse output stopped", summary.Message)
			assert.Equal(t, wantLevel, summary.Level)
			assert.Equal(t, wantWritten, summary.Data["samplesProcessed"])
			assert.Equal(t, wantUncommitted, summary.Data["uncommittedSamples"])
		})
	}
}

func TestOutput_StopWithoutStart(t *testing.T) {
	t.Parallel()

	o := newTestOutput(t)
	assert.NoError(t, o.Stop())
}

// makeSamples builds one sample per value.
func makeSamples(t *testing.T, values ...float64) metrics.Samples {
	t.Helper()
	registry := metrics.NewRegistry()
	metric := registry.MustNewMetric("test_metric", metrics.Counter)
	samples := make(metrics.Samples, len(values))
	for i, v := range values {
		samples[i] = metrics.Sample{
			TimeSeries: metrics.TimeSeries{Metric: metric, Tags: registry.RootTagSet()},
			Time:       time.Now(),
			Value:      v,
		}
	}
	return samples
}

// negativeFailsSchema fails to convert samples with a negative value.
type negativeFailsSchema struct{ simpleSchema }

func (negativeFailsSchema) Row(s metrics.Sample) ([]any, error) {
	if s.Value < 0 {
		return nil, errors.New("negative value")
	}
	return simpleSchema{}.Row(s)
}

// refusingDB returns a database handle whose connections are refused, which
// isRetryableError treats as transient.
func refusingDB(t *testing.T) *sql.DB {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	addr := l.Addr().String()
	require.NoError(t, l.Close())

	db := clickhouse.OpenDB(&clickhouse.Options{
		Addr:        []string{addr},
		DialTimeout: time.Second,
	})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

// useFakeDB points o at fake, as if Start had connected.
func useFakeDB(t *testing.T, o *clickhouseOutput, fake *fakeDB) {
	t.Helper()
	o.db = sql.OpenDB(fake)
	t.Cleanup(func() { _ = o.db.Close() })
}

// fakeDB is a database/sql driver that accepts any statement and records the
// rows it is given. When cancel is set, executing a statement calls it, as if
// a deadline expired between sending the rows and committing them.
type fakeDB struct {
	cancel      context.CancelFunc
	commitErr   error   // returned by every Commit
	prepareErr  error   // returned by every PrepareContext
	execErr     error   // returned by ExecContext for a row whose value equals rejectValue
	rejectValue float64 // the sample value execErr applies to; other rows are accepted
	committed   atomic.Bool
	commits     atomic.Int32
	pingErr     error // returned by every Ping
	ddlErr      error // returned by every statement run through fakeConn.ExecContext, such as Start's DDL

	mu            sync.Mutex
	beginErrs     []error // returned by successive Begin calls; Begin succeeds once empty
	rows          [][]driver.NamedValue
	txStart       int         // len(rows) at the last Begin
	deadline      time.Time   // the context deadline of the last PrepareContext, zero if none
	pingDeadline  time.Time   // the context deadline of the last Ping, zero if none
	execs         []string    // the query of every fakeConn.ExecContext, in order
	execDeadlines []time.Time // the context deadline of each of execs, zero if none
}

// fakeConn is the connection fakeDB hands out. It adds the conn-level
// ExecContext database/sql uses for db.ExecContext, so statements such as
// Start's DDL are recorded in execs instead of reaching fakeDB's statement
// ExecContext as an empty row. It cannot be fakeDB itself: that method name
// is taken by the statement's ExecContext.
type fakeConn struct{ *fakeDB }

func (c fakeConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	deadline, _ := ctx.Deadline()
	c.execs = append(c.execs, query)
	c.execDeadlines = append(c.execDeadlines, deadline)
	if c.ddlErr != nil {
		return nil, c.ddlErr
	}
	return driver.RowsAffected(0), nil
}

func (d *fakeDB) Connect(context.Context) (driver.Conn, error) { return fakeConn{d}, nil }
func (d *fakeDB) Driver() driver.Driver                        { return d }
func (d *fakeDB) Open(string) (driver.Conn, error)             { return d, nil }
func (d *fakeDB) Prepare(string) (driver.Stmt, error)          { return d, nil }
func (d *fakeDB) Close() error                                 { return nil }
func (d *fakeDB) NumInput() int                                { return -1 }
func (d *fakeDB) Exec([]driver.Value) (driver.Result, error)   { return nil, errors.New("unsupported") }
func (d *fakeDB) Query([]driver.Value) (driver.Rows, error)    { return nil, errors.New("unsupported") }

// Ping records the context deadline of the connection check.
func (d *fakeDB) Ping(ctx context.Context) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.pingDeadline, _ = ctx.Deadline()
	return d.pingErr
}

// Rollback forgets the rows executed since Begin, as a rolled-back batch does.
func (d *fakeDB) Rollback() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rows = d.rows[:d.txStart]
	return nil
}

// CheckNamedValue accepts any argument type, as clickhouse-go does; without it
// database/sql rejects the tags map.
func (d *fakeDB) CheckNamedValue(*driver.NamedValue) error { return nil }

func (d *fakeDB) Begin() (driver.Tx, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.beginErrs) > 0 {
		err := d.beginErrs[0]
		d.beginErrs = d.beginErrs[1:]
		return nil, err
	}
	d.txStart = len(d.rows)
	return d, nil
}

// PrepareContext records the deadline here because clickhouse-go applies the
// Prepare context to the whole batch, Commit included.
func (d *fakeDB) PrepareContext(ctx context.Context, _ string) (driver.Stmt, error) {
	if d.prepareErr != nil {
		return nil, d.prepareErr
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.deadline, _ = ctx.Deadline()
	return d, nil
}

func (d *fakeDB) Commit() error {
	d.commits.Add(1)
	if d.commitErr != nil {
		return d.commitErr
	}
	d.committed.Store(true)
	return nil
}

func (d *fakeDB) ExecContext(_ context.Context, args []driver.NamedValue) (driver.Result, error) {
	if d.cancel != nil {
		d.cancel()
	}
	// args[2] is the sample value in the simple schema, as in values.
	if d.execErr != nil && args[2].Value == d.rejectValue {
		return nil, d.execErr
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.rows = append(d.rows, args)
	return driver.RowsAffected(1), nil
}

// values returns the value column of every simple-schema row executed and not
// rolled back, in order.
func (d *fakeDB) values() []float64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	values := make([]float64, len(d.rows))
	for i, row := range d.rows {
		values[i] = row[2].Value.(float64)
	}
	return values
}

// Benchmark tests

func BenchmarkOutput_Description(b *testing.B) {
	out := &clickhouseOutput{
		config: config{
			Addr:         "localhost:9000",
			Database:     "k6",
			Table:        "samples",
			PushInterval: 1 * time.Second,
		},
	}

	for b.Loop() {
		_ = out.Description()
	}
}

func BenchmarkOutput_New(b *testing.B) {
	params := output.Params{
		Logger: newTestLogger(b),
		JSONConfig: mustMarshalJSON(map[string]any{
			"addr":         "localhost:9000",
			"database":     "k6",
			"table":        "samples",
			"pushInterval": "1s",
		}),
	}

	for b.Loop() {
		out, err := New(params)
		if err != nil {
			b.Fatal(err)
		}
		_ = out
	}
}
