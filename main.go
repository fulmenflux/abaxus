package main

import (
	"context"
	"database/sql"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	connectorsdomain "github.com/abaxus/abaxus-api/internal/domains/connectors"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/abaxus/abaxus-api/internal/domains/subscriptions"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/pgq"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/rs/zerolog"
)

func main() {
	// ── Flags ─────────────────────────────────────────────────────────────────
	configFile := flag.String("config", "", "Path to YAML configuration file (optional; env vars override)")
	configText := flag.String("config-text", "", "Inline YAML configuration string (optional; env vars override)")
	migrateOnly := flag.Bool("migrate-only", false, "Run database migrations and exit, without starting the HTTP server or workers")
	flag.Parse()

	// ── Config ────────────────────────────────────────────────────────────────
	cfg, err := config.Load(*configFile, *configText)
	if err != nil {
		fmt.Fprintf(os.Stderr, "FATAL: %s\n", err)
		os.Exit(1)
	}

	// ── Logger ────────────────────────────────────────────────────────────────
	level, _ := zerolog.ParseLevel(cfg.Server.LogLevel)
	logger := zerolog.New(os.Stdout).With().Timestamp().Logger().Level(level)

	// ── Metrics ───────────────────────────────────────────────────────────────
	metrics := observability.NewMetrics()

	// ── Database ──────────────────────────────────────────────────────────────
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	pool, err := pgdb.New(ctx, cfg.Database.URL, pgdb.DefaultPoolOptions())
	if err != nil {
		logger.Fatal().Err(err).Msg("database connection failed")
	}
	defer pool.Close()

	// ── Migrations ────────────────────────────────────────────────────────────
	if err := migrations.Run(ctx, pool); err != nil {
		logger.Fatal().Err(err).Msg("migration failed")
	}
	logger.Info().Msg("database migrations applied")

	// --migrate-only: used by the Helm chart's pre-upgrade hook Job to run
	// the one-time, guarded schema transitions (CloudEvents cutover, events
	// partitioning — see internal/migrations) to completion in a single pod
	// before the Deployment's N replicas start, rather than letting them all
	// race the same guarded DDL concurrently on first rollout.
	if *migrateOnly {
		logger.Info().Msg("migrate-only: exiting after migrations")
		return
	}

	// ── Audit writer ──────────────────────────────────────────────────────────
	auditWriter := audit.New(pool, logger)

	// ── Webhooks (Phase 5) ────────────────────────────────────────────────────
	webhooksWriter := webhooks.New(pool, logger)
	webhookDeliveryWorker := webhooks.NewDeliveryWorker(pool, cfg.Security.EncryptionKey, logger)

	// ── Event store ───────────────────────────────────────────────────────────
	var evtStore eventstore.EventStore
	switch cfg.Events.Store.Backend {
	case "timescaledb":
		evtStore = eventstore.NewTimescale(pool)
		logger.Info().Msg("using timescaledb event store")
	case "clickhouse":
		// ClickHouse requires a companion Postgres store for idempotency/aggregates.
		// The clickhouse-go/v2 driver must be registered via a blank import in a
		// separate plugin file:  _ "github.com/ClickHouse/clickhouse-go/v2/driver"
		chDB, chErr := sql.Open("clickhouse", cfg.Events.Store.Clickhouse.DSN)
		if chErr != nil {
			logger.Fatal().Err(chErr).Msg("clickhouse open failed")
		}
		if chErr = chDB.PingContext(ctx); chErr != nil {
			logger.Fatal().Err(chErr).Msg("clickhouse ping failed")
		}
		var metaStore eventstore.EventStore
		switch cfg.Events.Store.Clickhouse.MetaBackend {
		case "timescaledb":
			metaStore = eventstore.NewTimescale(pool)
		default:
			metaStore = eventstore.NewPostgres(pool)
		}
		evtStore = eventstore.NewClickhouse(chDB, metaStore)
		logger.Info().Str("dsn_host", sanitizeDSN(cfg.Events.Store.Clickhouse.DSN)).
			Msg("using clickhouse event store")
	default:
		evtStore = eventstore.NewPostgres(pool)
		logger.Info().Msg("using postgres event store")
	}

	// ── Internal event queue ──────────────────────────────────────────────────
	var eventQueue queue.Queue
	switch cfg.Events.Queue.Backend {
	case "kafka":
		q := cfg.Events.Queue.Kafka
		eventQueue = queue.NewKafka(q.Brokers, q.Topic, q.ConsumerGroup)
		logger.Info().
			Str("brokers", q.Brokers).
			Str("topic", q.Topic).
			Msg("using kafka event queue")
	default:
		eventQueue = queue.NewPostgres(pool)
		logger.Info().Msg("using postgres event queue")
	}
	defer func() {
		if err := eventQueue.Close(); err != nil {
			logger.Error().Err(err).Msg("event queue close failed")
		}
	}()

	// ── External ingest subscriber ────────────────────────────────────────────
	var ingestSubscriber queue.Subscriber
	switch cfg.Events.IngestSubscriber.Backend {
	case "kafka":
		sub := cfg.Events.IngestSubscriber.Kafka
		ingestSubscriber = queue.NewKafkaSubscriber(sub.Brokers, sub.Topic, sub.ConsumerGroup)
		logger.Info().
			Str("topic", sub.Topic).
			Str("consumer_group", sub.ConsumerGroup).
			Msg("kafka ingest subscriber enabled")
	default:
		ingestSubscriber = queue.NewNoopSubscriber()
	}
	defer func() {
		if err := ingestSubscriber.Close(); err != nil {
			logger.Error().Err(err).Msg("ingest subscriber close failed")
		}
	}()

	// ── App container ─────────────────────────────────────────────────────────
	app := &container.App{
		Cfg:              cfg,
		DB:               pool,
		Log:              logger,
		Metrics:          metrics,
		Audit:            auditWriter,
		Webhooks:         webhooksWriter,
		PaymentsSvc:      payments.NewService(pool, cfg.Security.EncryptionKey, payments.DefaultRegistry()),
		Queue:            eventQueue,
		IngestSubscriber: ingestSubscriber,
		EventStore:       evtStore,
	}

	// ── Background workers ────────────────────────────────────────────────────
	var wg sync.WaitGroup
	worker := pgq.New(app)
	invoiceWorker := invoices.NewWorker(app)

	wg.Add(1)
	go func() {
		defer wg.Done()
		auditWriter.Run(ctx)
	}()

	// Consumers are safe to run in parallel (rows are claimed with SKIP LOCKED).
	workers := cfg.Events.WorkerConcurrency
	if workers < 1 {
		workers = 1
	}
	for i := 1; i <= workers; i++ {
		id := fmt.Sprintf("worker-%d", i)
		wg.Add(1)
		go func() {
			defer wg.Done()
			worker.Start(ctx, id)
		}()
	}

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

	ingestWorker := pgq.NewIngestSubscriberWorker(app)
	wg.Add(1)
	go func() {
		defer wg.Done()
		ingestWorker.Start(ctx)
	}()

	wg.Add(1)
	go func() {
		defer wg.Done()
		webhookDeliveryWorker.Start(ctx)
	}()

	connectorsApp := connectorsdomain.New(app)
	fileSources := connectorsApp.Files()
	wg.Add(1)
	go func() {
		defer wg.Done()
		fileSources.Run(ctx)
	}()

	sqlSources := connectorsApp.SQL()
	wg.Add(1)
	go func() {
		defer wg.Done()
		sqlSources.Run(ctx)
	}()

	budgetAlerts := budgets.NewService(app.DB, app.Webhooks, logger)
	wg.Add(1)
	go func() {
		defer wg.Done()
		budgetAlerts.Run(ctx, 30*time.Second)
	}()

	// ── HTTP server ───────────────────────────────────────────────────────────
	router := buildRouter(app)

	// ── Graceful shutdown ─────────────────────────────────────────────────────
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

	logger.Info().Str("port", cfg.Server.Port).Msg("billing platform started")
	if err := router.Listen(":" + cfg.Server.Port); err != nil {
		logger.Fatal().Err(err).Msg("HTTP server failed")
	}

	wg.Wait()
	logger.Info().Msg("billing platform stopped")
}

// sanitizeDSN strips credentials from a DSN for safe logging.
// Input: "clickhouse://user:pass@host:9000/db" → "host:9000/db"
func sanitizeDSN(dsn string) string {
	// Best-effort: return everything after the last '@', or the full string.
	for i := len(dsn) - 1; i >= 0; i-- {
		if dsn[i] == '@' {
			return dsn[i+1:]
		}
	}
	return dsn
}
