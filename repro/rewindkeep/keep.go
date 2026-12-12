//go:build keep

package main

import "github.com/dbos-inc/dbos-transact-golang/dbos"

const optionName = "WithRewindKeepMessages"

func keepOptions() []dbos.RewindWorkflowOption {
	return []dbos.RewindWorkflowOption{dbos.WithRewindKeepMessages()}
}
