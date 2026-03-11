package main

import (
	"fmt"
	"os"

	"github.com/ilyapanov/hoopmatch/backend/cmd/hoopctl/internal/cli"
)

func main() {
	if err := cli.Root().Execute(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}
