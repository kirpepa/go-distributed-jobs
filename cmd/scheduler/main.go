package main

import (
	"fmt"
	"os"

	"github.com/replace-me/go-distributed-jobs/internal/app"
	"github.com/replace-me/go-distributed-jobs/internal/scheduler"
)

func main() {
	if err := app.Run(app.Options{
		ServiceName: "scheduler",
		Run:         scheduler.Run,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "scheduler: %v\n", err)
		os.Exit(1)
	}
}
