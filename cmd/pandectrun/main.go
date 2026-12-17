// Command pandectrun runs the configured HTTP service.
package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/jyork/pandectrun/internal/api/rest"
	"github.com/jyork/pandectrun/internal/app"
	"github.com/jyork/pandectrun/internal/config"
)

func main() {
	if err := run(); err != nil {
		log.Print(err)
		os.Exit(1)
	}
}

// run initializes the application and serves HTTP until shutdown or failure.
func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}
	httpCfg, err := config.LoadHTTP()
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	application, err := app.New(ctx, cfg)
	if err != nil {
		return err
	}
	closeApplication := true
	defer func() {
		if closeApplication {
			application.Close()
		}
	}()
	api := rest.New(app.NewWorkflowService(application.Workflows), httpCfg.MaxBodyBytes, application.Ready)
	server := &http.Server{
		Addr: httpCfg.Address, Handler: api.Handler(),
		ReadTimeout: httpCfg.ReadTimeout, ReadHeaderTimeout: httpCfg.ReadTimeout,
		WriteTimeout: httpCfg.WriteTimeout, IdleTimeout: httpCfg.IdleTimeout,
	}
	result := make(chan error, 1)
	go func() {
		result <- server.ListenAndServe()
	}()
	log.Printf("PandectRun HTTP service listening on %s", httpCfg.Address)
	var serveErr error
	serverExited := false
	select {
	case serveErr = <-result:
		serverExited = true
	case <-ctx.Done():
		// Restore default signal handling so a second interrupt can force exit.
		stop()
	}

	api.SetReady(false)
	shutdownCtx, cancel := context.WithTimeout(context.Background(), httpCfg.ShutdownTimeout)
	defer cancel()
	if err := server.Shutdown(shutdownCtx); err != nil {
		// Outstanding handlers may still use persistence. Process exit,
		// rather than application cleanup, releases the resources.
		closeApplication = false
		return errors.Join(err, server.Close())
	}
	if !serverExited {
		serveErr = <-result
	}
	if errors.Is(serveErr, http.ErrServerClosed) {
		serveErr = nil
	}
	if err := application.Executions.Shutdown(shutdownCtx); err != nil {
		// Accepted work did not drain before the deadline. Do not close a
		// repository that may still be in use by the execution goroutine.
		closeApplication = false
		return errors.Join(serveErr, err)
	}
	return serveErr
}
