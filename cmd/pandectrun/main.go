// Command pandectrun initializes the configured application dependencies.
package main

import (
	"context"
	"fmt"
	"log"
	"os"

	"github.com/jyork/pandectrun/internal/app"
	"github.com/jyork/pandectrun/internal/config"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

// run checks application startup and releases resources before returning.
// A long-running service will be introduced with the application API.
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	application, err := app.New(context.Background(), cfg)
	if err != nil {
		return err
	}
	defer application.Close()

	fmt.Printf("PandectRun initialized with %s repository\n", cfg.Repository)
	return nil
}
