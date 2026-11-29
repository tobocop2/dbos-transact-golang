package dbos

import (
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// storedDeadlineRounds is how many times each stored deadline is read.
// A deadline that is cut down is before the time asked in almost every read, so one pass is enough to fail.
const storedDeadlineRounds = 20

func deadlineTestWorkflow(_ Context, input string) (string, error) {
	return input, nil
}

// requireNotBefore checks that a stored deadline is not before the time asked.
func requireNotBefore(t *testing.T, stored, asked time.Time, what string) {
	t.Helper()
	require.False(t, stored.Before(asked), "%s is %v before the time asked", what, asked.Sub(stored))
}

func TestStoredDelaysNeverTakeEffectBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	queue, err := RegisterQueue(dbosCtx, "stored-delay-queue")
	require.NoError(t, err)
	RegisterWorkflow(dbosCtx, deadlineTestWorkflow)
	require.NoError(t, Launch(dbosCtx))
	fqn := resolveWorkflowFunctionName(deadlineTestWorkflow)
	const delay = time.Hour

	t.Run("EnqueueDelay", func(t *testing.T) {
		for range storedDeadlineRounds {
			before := time.Now()
			handle, err := Enqueue[string](dbosCtx, queue.GetName(), fqn, "x", WithEnqueueDelay(delay))
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(delay), "the stored delay of an enqueued workflow")
		}
	})

	t.Run("RunWorkflowDelay", func(t *testing.T) {
		for range storedDeadlineRounds {
			before := time.Now()
			handle, err := RunWorkflow(dbosCtx, deadlineTestWorkflow, "x", WithQueue(queue), WithDelay(delay))
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(delay), "the stored delay of a started workflow")
		}
	})

	t.Run("SetWorkflowDelayDuration", func(t *testing.T) {
		handle, err := Enqueue[string](dbosCtx, queue.GetName(), fqn, "x", WithEnqueueDelay(2*delay))
		require.NoError(t, err)
		for range storedDeadlineRounds {
			before := time.Now()
			require.NoError(t, SetWorkflowDelay(dbosCtx, handle.GetWorkflowID(), WithDelayDuration(delay)))
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(delay), "the stored delay after SetWorkflowDelay")
		}
	})

	t.Run("SetWorkflowDelayUntil", func(t *testing.T) {
		handle, err := Enqueue[string](dbosCtx, queue.GetName(), fqn, "x", WithEnqueueDelay(2*delay))
		require.NoError(t, err)
		for range storedDeadlineRounds {
			until := time.Now().Add(delay)
			require.NoError(t, SetWorkflowDelay(dbosCtx, handle.GetWorkflowID(), WithDelayUntil(until)))
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, until, "the stored delay after SetWorkflowDelay with a time")
		}
	})
}

func TestStoredWorkflowTimeoutNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseAll := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseAll)
	blocked := func(_ Context, _ string) (string, error) {
		<-release
		return "done", nil
	}
	RegisterWorkflow(dbosCtx, blocked, WithWorkflowName("stored-timeout-workflow"))
	require.NoError(t, Launch(dbosCtx))

	t.Run("StoredDeadline", func(t *testing.T) {
		var handles []WorkflowHandle[string]
		for range storedDeadlineRounds {
			// The context stays live until the workflows end: cancelling it cancels the workflow.
			ctx, cancel := WithTimeout(dbosCtx, time.Hour)
			t.Cleanup(cancel)
			asked, ok := ctx.Deadline()
			require.True(t, ok)
			handle, err := RunWorkflow(ctx, blocked, "x")
			require.NoError(t, err)
			handles = append(handles, handle)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.Deadline, asked, "the stored deadline of a workflow with a timeout")
		}
		releaseAll()
		for _, handle := range handles {
			_, err := handle.GetResult()
			require.NoError(t, err)
		}
	})

	t.Run("RunDeadlineWithoutStoredDeadline", func(t *testing.T) {
		seen := make(chan time.Time, 1)
		probe := func(ctx Context, _ any) (any, error) {
			deadline, _ := ctx.Deadline()
			seen <- deadline
			return nil, nil
		}
		dbosCtx.(*dbosContext).executeWorkflow(probe, nil, workflowExecution{workflowID: "probe-deadline", timeout: time.Hour})
		deadline := <-seen
		assert.Zero(t, deadline.Nanosecond()%int(time.Millisecond), "the run deadline is whole milliseconds, like the stored one")
	})
}

func TestStoredDebounceDeadlineNeverEndsBeforeTheTimeAsked(t *testing.T) {
	dbosCtx := setupDBOS(t, setupDBOSOptions{dropDB: true, checkLeaks: true})
	RegisterWorkflow(dbosCtx, deadlineTestWorkflow)
	const timeout = 2 * time.Hour
	deb, err := NewDebouncer(dbosCtx, deadlineTestWorkflow, WithDebouncerTimeout(timeout))
	require.NoError(t, err)
	require.NoError(t, Launch(dbosCtx))

	t.Run("DebounceDeadline", func(t *testing.T) {
		for i := range storedDeadlineRounds {
			before := time.Now()
			handle, err := deb.Debounce(dbosCtx, "deadline-key-"+strconv.Itoa(i), time.Hour, "x")
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DebounceDeadline, before.Add(timeout), "the stored debounce deadline")
		}
	})

	// A new debounced workflow gets its delay and its deadline from two clock reads that are microseconds apart.
	// The deadline is not before the time asked, but the first debounce call reads the database before the clock,
	// so a fast clock check against the time before the call cannot see a cut-down deadline on SQLite.
	// Both values are rounded up to the next millisecond, so they match in nearly every read; a cut-down deadline
	// is one millisecond below the rounded delay in every read.
	t.Run("DebounceDeadlineMatchesDelay", func(t *testing.T) {
		matches := 0
		for i := range storedDeadlineRounds {
			handle, err := deb.Debounce(dbosCtx, "match-key-"+strconv.Itoa(i), timeout, "x")
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			if status.DebounceDeadline.Equal(status.DelayUntil) {
				matches++
			}
		}
		assert.GreaterOrEqual(t, matches, storedDeadlineRounds/2, "the debounce deadline is rounded up like the delay")
	})

	t.Run("BounceDelay", func(t *testing.T) {
		_, err := deb.Debounce(dbosCtx, "bounce-key", time.Hour, "x")
		require.NoError(t, err)
		for range storedDeadlineRounds {
			before := time.Now()
			handle, err := deb.Debounce(dbosCtx, "bounce-key", time.Hour+time.Minute, "x")
			require.NoError(t, err)
			status, err := handle.GetStatus()
			require.NoError(t, err)
			requireNotBefore(t, status.DelayUntil, before.Add(time.Hour+time.Minute), "the stored delay after a bounce")
		}
	})
}
