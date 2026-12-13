package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/bos-code/flowcore/internal/api"
	"github.com/bos-code/flowcore/internal/config"
	"github.com/bos-code/flowcore/internal/engine"
	"github.com/bos-code/flowcore/internal/store/postgres"
)

const defaultShutdownTimeout = 5 * time.Second

type runOptions struct {
	shutdownTimeout time.Duration
	wrapHandler     func(http.Handler) http.Handler
	onListening     func(addr string, store *postgres.Store)
	// onShutdownStep, when set, is called with "http_stopped",
	// "sweeper_stopped" and "store_closed" as each shutdown step finishes.
	onShutdownStep func(step string)
}

func (o runOptions) step(name string) {
	if o.onShutdownStep != nil {
		o.onShutdownStep(name)
	}
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, log, runOptions{shutdownTimeout: defaultShutdownTimeout}); err != nil {
		log.Error("server stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, log *slog.Logger, opts runOptions) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if log == nil {
		log = slog.New(slog.NewJSONHandler(io.Discard, nil))
	}

	addr, err := config.ListenAddr()
	if err != nil {
		return err
	}
	dbCfg, err := config.LoadDatabaseConfig()
	if err != nil {
		return err
	}
	limitsCfg, err := config.LoadLimitsConfig()
	if err != nil {
		return err
	}
	execCfg, err := config.LoadExecutionConfig()
	if err != nil {
		return err
	}

	store, err := postgres.New(ctx, dbCfg)
	if err != nil {
		return err
	}
	defer store.Close()

	log.LogAttrs(ctx, slog.LevelInfo, "database pool configured", dbCfg.LogAttrs()...)
	log.LogAttrs(ctx, slog.LevelInfo, "resource limits configured", limitsCfg.LogAttrs()...)
	log.LogAttrs(ctx, slog.LevelInfo, "execution configured", execCfg.LogAttrs()...)

	startupCtx, cancelStartup := store.WithHealthTimeout(ctx)
	if err := store.CheckReadiness(startupCtx); err != nil {
		reason := postgres.ReasonOf(err)
		if reason == "" {
			reason = postgres.ReasonDatabaseUnavailable
		}
		log.Warn("database startup probe not ready", "reason", reason)
	} else {
		log.Info("database connected and schema verified")
	}
	cancelStartup()

	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	defer listener.Close()

	handler := api.NewServerHandler(api.ServerDependencies{
		Readiness: store,
		Jobs:      store,
		Limits:    limitsCfg,
		Logger:    log,
		Workers:   store,
		Execution: execCfg,
	})
	if opts.wrapHandler != nil {
		handler = opts.wrapHandler(handler)
	}

	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	// The sweeper has its own context so it keeps recovering leases while
	// HTTP drains, and stops before the store closes (PHASE_04 §6.6).
	sweeper := engine.NewSweeper(store, execCfg, nil, log)
	sweeper.Start(context.Background())
	defer sweeper.Stop()

	result := make(chan error, 1)
	go func() { result <- srv.Serve(listener) }()

	log.Info("flowcore listening", "address", listener.Addr().String())
	if opts.onListening != nil {
		opts.onListening(listener.Addr().String(), store)
	}

	select {
	case err := <-result:
		sweeper.Stop()
		store.Close()
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		store.MarkShuttingDown()
		log.Info("shutting down server")

		shutdownTimeout := opts.shutdownTimeout
		if shutdownTimeout <= 0 {
			shutdownTimeout = defaultShutdownTimeout
		}
		shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
		defer cancel()

		shutdownErr := srv.Shutdown(shutdownCtx)
		if shutdownErr != nil {
			log.Warn("graceful HTTP shutdown timed out, forcing close", "error", shutdownErr)
			_ = srv.Close()
		}

		serveErr := <-result
		opts.step("http_stopped")
		sweeper.Stop()
		opts.step("sweeper_stopped")
		store.Close()
		opts.step("store_closed")
		log.Info("server shutdown complete")

		if shutdownErr != nil {
			return shutdownErr
		}
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			return serveErr
		}
		return nil
	}
}
