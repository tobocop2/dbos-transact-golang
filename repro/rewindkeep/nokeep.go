//go:build !keep

package main

import "github.com/dbos-inc/dbos-transact-golang/dbos"

const optionName = "none (the base behaviour)"

func keepOptions() []dbos.RewindWorkflowOption { return nil }
