package dbos

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSleepWakeMs(t *testing.T) {
	base := time.UnixMilli(1_700_000_000_000)

	tests := []struct {
		name     string
		deadline time.Time
		want     int64
	}{
		{"a whole millisecond stays", base, 1_700_000_000_000},
		{"one nanosecond past goes to the next millisecond", base.Add(1), 1_700_000_000_001},
		{"half a millisecond past goes to the next millisecond", base.Add(500 * time.Microsecond), 1_700_000_000_001},
		{"the last nanosecond of a millisecond goes to the next millisecond", base.Add(time.Millisecond - 1), 1_700_000_000_001},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := sleepWakeMs(tt.deadline)
			assert.Equal(t, tt.want, got)
			wake := time.UnixMilli(got)
			assert.False(t, wake.Before(tt.deadline), "the wake time is never before the deadline")
		})
	}
}

// sleepShortfallWorkflow sleeps repeatedly and returns the smallest value of (time slept minus time asked). A negative value means a sleep ended early.
func sleepShortfallWorkflow(ctx Context, d time.Duration) (time.Duration, error) {
	shortest := time.Hour
	for range 30 {
		start := time.Now()
		if _, err := Sleep(ctx, d); err != nil {
			return 0, err
		}
		shortest = min(shortest, time.Since(start)-d)
	}
	return shortest, nil
}

func TestSleepNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, sleepShortfallWorkflow)
	require.NoError(t, Launch(dbosCtx))

	handle, err := RunWorkflow(dbosCtx, sleepShortfallWorkflow, 20*time.Millisecond)
	require.NoError(t, err)
	shortest, err := handle.GetResult()
	require.NoError(t, err)
	assert.GreaterOrEqual(t, shortest, time.Duration(0), "a sleep waits at least the time asked, like time.Sleep")
}
