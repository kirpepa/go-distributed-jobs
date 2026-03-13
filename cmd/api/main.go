package main

import (
	"fmt"
	"os"

	"github.com/replace-me/go-distributed-jobs/internal/api"
	"github.com/replace-me/go-distributed-jobs/internal/app"
)

func main() {
	if err := app.Run(app.Options{
		ServiceName: "api",
		Run:         api.Run,
	}); err != nil {
		fmt.Fprintf(os.Stderr, "api: %v\n", err)
		os.Exit(1)
	}
}
