package main

import (
	"fmt"
	"os"

	"github.com/replace-me/go-distributed-jobs/internal/app"
	"github.com/replace-me/go-distributed-jobs/internal/worker"
)

func main() {
	if err := app.Run(app.Options{
		ServiceName: "worker",
		Run:         worker.Run,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "worker: %v\n", err)
		os.Exit(1)
	}
}
