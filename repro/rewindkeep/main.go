// Command rewindkeep shows what a rewind does to the messages of a workflow.
//
// Build it with -tags keep to rewind with WithRewindKeepMessages. Without the tag it
// rewinds as the base does.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/dbos-inc/dbos-transact-golang/dbos"
	_ "github.com/dbos-inc/dbos-transact-golang/dbos/driver/sqlite"
)

const recvTimeout = 4 * time.Second

// Case 1: a step, a Recv on "approval", then a step that fails the first time.
var finishRuns atomic.Int64

func receiveThenFail(ctx dbos.Context, _ string) (string, error) {
	if _, err := dbos.RunAsStep(ctx, func(context.Context) (string, error) { return "ready", nil }, dbos.WithStepName("prepare")); err != nil {
		return "", err
	}
	msg, err := dbos.Recv[string](ctx, "approval", recvTimeout)
	if err != nil {
		return "", err
	}
	if _, err := dbos.RunAsStep(ctx, func(context.Context) (string, error) {
		if finishRuns.Add(1) == 1 {
			return "", errors.New("finish failed")
		}
		return "done", nil
	}, dbos.WithStepName("finish")); err != nil {
		return "", err
	}
	return "replay Recv returned " + fmt.Sprintf("%q", msg), nil
}

// Case 2: the first run fails before any Recv. The message arrives while it is in ERROR.
var prepareRuns atomic.Int64

func failThenReceive(ctx dbos.Context, _ string) (string, error) {
	if _, err := dbos.RunAsStep(ctx, func(context.Context) (string, error) {
		if prepareRuns.Add(1) == 1 {
			return "", errors.New("prepare failed")
		}
		return "ready", nil
	}, dbos.WithStepName("prepare")); err != nil {
		return "", err
	}
	msg, err := dbos.Recv[string](ctx, "approval", recvTimeout)
	if err != nil {
		return "", err
	}
	return "replay Recv returned " + fmt.Sprintf("%q", msg), nil
}

func check(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func main() {
	dir, err := os.MkdirTemp("", "rewindkeep")
	check(err)
	ctx, err := dbos.NewContext(context.Background(), dbos.Config{
		AppName:     "rewindkeep",
		DatabaseURL: "sqlite:" + filepath.Join(dir, "dbos.db"),
	})
	check(err)
	dbos.RegisterWorkflow(ctx, receiveThenFail)
	dbos.RegisterWorkflow(ctx, failThenReceive)
	check(dbos.Launch(ctx))
	defer dbos.Shutdown(ctx, 10*time.Second)

	fmt.Println("rewind option:", optionName)

	// Case 1.
	h, err := dbos.RunWorkflow(ctx, receiveThenFail, "", dbos.WithWorkflowID("case1"))
	check(err)
	check(dbos.Send(ctx, "case1", "approved", "approval"))
	_, err = h.GetResult()
	fmt.Println("case 1: first run ended with:", err)
	steps, err := dbos.GetWorkflowSteps(ctx, "case1")
	check(err)
	recvStep := -1
	for _, s := range steps {
		fmt.Printf("case 1: step %d %s\n", s.StepID, s.StepName)
		if s.StepName == "DBOS.recv" {
			recvStep = s.StepID
		}
	}
	if recvStep < 0 {
		check(errors.New("no recv step recorded"))
	}
	rewind(ctx, "case1", uint(recvStep))

	// Case 2.
	h, err = dbos.RunWorkflow(ctx, failThenReceive, "", dbos.WithWorkflowID("case2"))
	check(err)
	_, err = h.GetResult()
	fmt.Println("case 2: first run ended with:", err)
	check(dbos.Send(ctx, "case2", "approved", "approval"))
	rewind(ctx, "case2", 0)
}

func rewind(ctx dbos.Context, id string, startStep uint) {
	opts := append([]dbos.RewindWorkflowOption{dbos.WithRewindStartStep(startStep)}, keepOptions()...)
	start := time.Now()
	_, err := dbos.RewindWorkflow[string](ctx, id, opts...)
	check(err)
	replayed, err := dbos.RetrieveWorkflow[string](ctx, id)
	check(err)
	result, err := replayed.GetResult()
	fmt.Printf("%s: rewound to step %d; replay result: %q, error: %v, after %s\n", id, startStep, result, err, time.Since(start).Round(100*time.Millisecond))
}
