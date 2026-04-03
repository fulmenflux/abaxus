package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/abaxus/abaxus-api/internal/domains/subscriptions"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/pgq"
	"github.com/rs/zerolog"
)

func main() {
	// Config.
	cfg, err := config.LoadConfig()
	if err != nil {
		fmt.Fprintf(os.Stderr, "FATAL: %s\n", err)
		os.Exit(1)
	}

	// Logger.
	level, _ := zerolog.ParseLevel(cfg.LogLevel)
	logger := zerolog.New(os.Stdout).With().Timestamp().Logger().Level(level)

	// Metrics.
	metrics := observability.NewMetrics()

	// Database.
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool, err := pgdb.New(ctx, cfg.DatabaseURL, pgdb.DefaultPoolOptions())
	if err != nil {
		logger.Fatal().Err(err).Msg("database connection failed")
	}
	defer pool.Close()

	// Migrations.
	if err := migrations.Run(ctx, pool); err != nil {
		logger.Fatal().Err(err).Msg("migration failed")
	}
	logger.Info().Msg("database migrations applied")

	// Audit writer.
	auditWriter := audit.New(pool, logger)

	// App container.
	app := &container.App{
		Cfg:         cfg,
		DB:          pool,
		Log:         logger,
		Metrics:     metrics,
		Audit:       auditWriter,
		PaymentsSvc: payments.NewService(pool, cfg.EncryptionKey),
	}

	// Background workers.
	var wg sync.WaitGroup
	worker := pgq.New(app)
	invoiceWorker := invoices.NewWorker(app)

	wg.Add(1)
	go func() {
		defer wg.Done()
		auditWriter.Run(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		worker.Start(ctx, "worker-1")
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		worker.StartCleanup(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		invoiceWorker.Start(ctx)
	}()

	amendmentWorker := subscriptions.NewAmendmentWorker(app)
	wg.Add(1)
	go func() {
		defer wg.Done()
		amendmentWorker.Start(ctx)
	}()

	// HTTP server.
	router := buildRouter(app)

	// Graceful shutdown.
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		sig := <-sigCh
		logger.Info().Str("signal", sig.String()).Msg("shutting down")
		cancel()
		if err := router.Shutdown(); err != nil {
			logger.Error().Err(err).Msg("HTTP server shutdown error")
		}
	}()

	logger.Info().Str("port", cfg.Port).Msg("billing platform started")
	if err := router.Listen(":" + cfg.Port); err != nil {
		logger.Fatal().Err(err).Msg("HTTP server failed")
	}

	wg.Wait()
	logger.Info().Msg("billing platform stopped")
}
