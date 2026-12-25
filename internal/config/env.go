package config

import (
	"os"
	"strconv"
	"strings"
)

// applyEnv overlays environment variable values onto cfg.
// Environment variables always take precedence over YAML-sourced values.
//
// Mapping (env var → config path):
//
//	Core
//	  DATABASE_URL        → cfg.Database.URL
//	  DATABASE_MAX_CONNS  → cfg.Database.MaxConns
//	  API_MASTER_KEY      → cfg.Security.MasterKey
//	  API_KEY_CACHE_SECONDS → cfg.Security.APIKeyCacheSeconds
//	  ENCRYPTION_KEY      → cfg.Security.EncryptionKey
//	  PORT                → cfg.Server.Port
//	  LOG_LEVEL           → cfg.Server.LogLevel
//	  CORS_ORIGINS        → cfg.Server.CORSOrigins
//	  MAX_BATCH_SIZE      → cfg.Events.MaxBatchSize
//	  DEDUP_WINDOW_HOURS  → cfg.Events.DedupWindowHours (deprecated, ignored)
//	  IDEMPOTENCY_HORIZON_DAYS → cfg.Events.IdempotencyHorizonDays
//	  WORKER_CONCURRENCY / WORKER_BATCH_SIZE / WORKER_MAX_ATTEMPTS → cfg.Events.Worker*
//	  RETENTION_MONTHS    → cfg.Events.RetentionMonths
//
//	Event store
//	  EVENT_STORE_BACKEND      → cfg.Events.Store.Backend   (postgres|timescaledb|clickhouse)
//	  CLICKHOUSE_DSN           → cfg.Events.Store.Clickhouse.DSN
//	  CLICKHOUSE_META_BACKEND  → cfg.Events.Store.Clickhouse.MetaBackend
//
//	Internal event queue
//	  QUEUE_BACKEND         → cfg.Events.Queue.Backend  (postgres|kafka)
//	  KAFKA_BROKERS         → cfg.Events.Queue.Kafka.Brokers
//	  KAFKA_TOPIC           → cfg.Events.Queue.Kafka.Topic
//	  KAFKA_CONSUMER_GROUP  → cfg.Events.Queue.Kafka.ConsumerGroup
//
//	External ingest subscriber
//	  KAFKA_INGEST_TOPIC          → enables kafka subscriber; sets topic
//	  KAFKA_INGEST_CONSUMER_GROUP → cfg.Events.IngestSubscriber.Kafka.ConsumerGroup
//	  KAFKA_INGEST_BROKERS        → cfg.Events.IngestSubscriber.Kafka.Brokers
//	                                (falls back to KAFKA_BROKERS when unset)
func applyEnv(cfg *Config) {
	// Core.
	overrideStr(&cfg.Database.URL, "DATABASE_URL")
	overrideInt(&cfg.Database.MaxConns, "DATABASE_MAX_CONNS")
	overrideStr(&cfg.Security.MasterKey, "API_MASTER_KEY")
	overrideStr(&cfg.Security.EncryptionKey, "ENCRYPTION_KEY")
	overrideInt(&cfg.Security.APIKeyCacheSeconds, "API_KEY_CACHE_SECONDS")
	overrideStr(&cfg.Server.Port, "PORT")
	overrideStr(&cfg.Server.LogLevel, "LOG_LEVEL")
	overrideStr(&cfg.Server.CORSOrigins, "CORS_ORIGINS")
	overrideInt(&cfg.Events.MaxBatchSize, "MAX_BATCH_SIZE")
	overrideInt(&cfg.Events.DedupWindowHours, "DEDUP_WINDOW_HOURS") // deprecated, ignored
	overrideInt(&cfg.Events.IdempotencyHorizonDays, "IDEMPOTENCY_HORIZON_DAYS")
	overrideStr(&cfg.Events.IngestMode, "INGEST_MODE")
	overrideInt(&cfg.Events.IngestFlushers, "INGEST_FLUSHERS")
	overrideStr(&cfg.Events.Pipeline.Brokers, "PIPELINE_BROKERS")
	if v := os.Getenv("PIPELINE_ROLES"); v != "" {
		cfg.Events.Pipeline.Roles = strings.Split(v, ",")
	}
	overrideStr(&cfg.Events.Pipeline.TopicPrefix, "PIPELINE_TOPIC_PREFIX")
	overrideInt(&cfg.Events.Pipeline.Partitions, "PIPELINE_PARTITIONS")
	overrideInt(&cfg.Events.Pipeline.Replication, "PIPELINE_REPLICATION")
	overrideStr(&cfg.Events.Pipeline.DataDir, "PIPELINE_DATA_DIR")
	overrideStr(&cfg.Events.Pipeline.DedupPartitions, "PIPELINE_DEDUP_PARTITIONS")
	overrideInt(&cfg.Events.Pipeline.SinkWorkers, "PIPELINE_SINK_WORKERS")
	overrideInt(&cfg.Events.Pipeline.CacheMB, "PIPELINE_CACHE_MB")
	overrideBool(&cfg.Events.Pipeline.KeyStoreNoSync, "PIPELINE_KEYSTORE_NO_SYNC")
	overrideStr(&cfg.Events.Pipeline.RecordFormat, "PIPELINE_RECORD_FORMAT")
	overrideInt(&cfg.Server.MaxImportMB, "MAX_IMPORT_MB")
	overrideBool(&cfg.Events.EnforceHardCaps, "ENFORCE_HARD_CAPS")
	overrideStr(&cfg.Events.FileDropRoot, "FILE_DROP_ROOT")
	overrideInt(&cfg.Events.WorkerConcurrency, "WORKER_CONCURRENCY")
	overrideInt(&cfg.Events.WorkerBatchSize, "WORKER_BATCH_SIZE")
	overrideInt(&cfg.Events.WorkerMaxAttempts, "WORKER_MAX_ATTEMPTS")
	overrideInt(&cfg.Events.RetentionMonths, "RETENTION_MONTHS")

	// Event store.
	overrideStr(&cfg.Events.Store.Backend, "EVENT_STORE_BACKEND")
	overrideStr(&cfg.Events.Store.Clickhouse.DSN, "CLICKHOUSE_DSN")
	overrideStr(&cfg.Events.Store.Clickhouse.MetaBackend, "CLICKHOUSE_META_BACKEND")

	// Internal event queue.
	overrideStr(&cfg.Events.Queue.Backend, "QUEUE_BACKEND")
	overrideStr(&cfg.Events.Queue.Kafka.Brokers, "KAFKA_BROKERS")
	overrideStr(&cfg.Events.Queue.Kafka.Topic, "KAFKA_TOPIC")
	overrideStr(&cfg.Events.Queue.Kafka.ConsumerGroup, "KAFKA_CONSUMER_GROUP")

	// External ingest subscriber.
	// KAFKA_INGEST_TOPIC being set implies the kafka backend (v1 behaviour).
	if v := os.Getenv("KAFKA_INGEST_TOPIC"); v != "" {
		cfg.Events.IngestSubscriber.Backend = "kafka"
		cfg.Events.IngestSubscriber.Kafka.Topic = v
	}
	overrideStr(&cfg.Events.IngestSubscriber.Kafka.ConsumerGroup, "KAFKA_INGEST_CONSUMER_GROUP")
	// KAFKA_INGEST_BROKERS takes precedence; fall back to the shared KAFKA_BROKERS.
	if v := os.Getenv("KAFKA_INGEST_BROKERS"); v != "" {
		cfg.Events.IngestSubscriber.Kafka.Brokers = v
	} else if cfg.Events.IngestSubscriber.Backend == "kafka" &&
		cfg.Events.IngestSubscriber.Kafka.Brokers == "" {
		cfg.Events.IngestSubscriber.Kafka.Brokers = cfg.Events.Queue.Kafka.Brokers
	}
}

// ── helpers ───────────────────────────────────────────────────────────────────

// EnvOrDefault returns the env var value if set and non-empty, otherwise def.
func EnvOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// EnvIntOrDefault returns the env var parsed as int if set and valid, otherwise def.
func EnvIntOrDefault(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func overrideStr(field *string, key string) {
	if v := os.Getenv(key); v != "" {
		*field = v
	}
}

func overrideInt(field *int, key string) {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			*field = n
		}
	}
}

func overrideBool(field *bool, key string) {
	if v := os.Getenv(key); v != "" {
		if b, err := strconv.ParseBool(v); err == nil {
			*field = b
		}
	}
}
