package main

import (
	"os"

	_ "github.com/tobocop2/dbos-transact-golang/dbos/driver/sqlite"
)

func main() {
	if err := Execute(); err != nil {
		os.Exit(1)
	}
}

func Execute() error {
	return rootCmd.Execute()
}
