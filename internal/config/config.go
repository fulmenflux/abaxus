// Package config holds application configuration and all shared constants.
//
// Configuration is layered: YAML file (or inline text) provides the base;
// environment variables override individual fields on top.  Only the merged,
// validated result is exposed to the rest of the application.
//
// Usage:
//
//	// Pure env-var mode (backward-compatible with v1):
//	cfg, err := config.LoadConfig()
//
//	// YAML file + env overrides:
//	cfg, err := config.Load("/etc/abaxus/abaxus.yaml", "")
//
//	// Inline YAML + env overrides (useful in tests or Helm value injection):
//	cfg, err := config.Load("", yamlString)
package config

import (
	"fmt"
	"os"
	"strings"
	"time"

	"gopkg.in/yaml.v3"
)

// ── Constants ─────────────────────────────────────────────────────────────────

const (
	DefaultPort             = "8080"
	DefaultLogLevel         = "info"
	DefaultMaxBatchSize     = 1000
	DefaultMaxBatchBytes    = 5 * 1024 * 1024 // 5 MB
	DefaultMaxImportMB      = 512
	DefaultDedupWindowHours = 24 // Deprecated: replaced by DefaultIdempotencyHorizonDays.

	// DefaultIdempotencyHorizonDays is how long an idempotency key is kept.
	// Keys must outlive the period a customer can dispute or backfill, so the
	// default is just over a year. Events older than the horizon are
	// quarantined, which is what keeps dedup safe after keys are purged.
	DefaultIdempotencyHorizonDays = 400

	// DefaultWorkerConcurrency is the number of parallel queue consumers.
	DefaultWorkerConcurrency = 4
	// DefaultWorkerBatchSize is the events each consumer commits per transaction.
	DefaultWorkerBatchSize = 500
	// Ingest modes. "auto" stores events in the request when the queue and the
	// store share a Postgres database, and queues them otherwise.
	IngestModeAuto   = "auto"
	IngestModeDirect = "direct"
	IngestModeQueued = "queued"
	// IngestModeLog acknowledges an event once it is durably in the raw-events
	// log; the dedup and sink stages decide and count it a few ms later.
	IngestModeLog = "log"

	// DefaultIngestFlushers is the number of parallel group-commit loops.
	DefaultIngestFlushers = 4

	// DefaultWorkerMaxAttempts is how often a message is retried before it is
	// moved to the dead state and reported.
	DefaultWorkerMaxAttempts = 5

	APIKeyPrefixPublishable = "mbp_pub_"
	APIKeyPrefixSecret      = "mbp_sec_"
	// APIKeyPrefixReadOnly marks keys that can read and ask questions but not change anything.
	APIKeyPrefixReadOnly = "mbp_ro_"

	ConsistencyEventual = "eventual"
	ConsistencyExact    = "exact"

	QueuePollInterval = 500 * time.Millisecond
	// QueueDepthInterval is how often the queue-depth gauge is refreshed.
	QueueDepthInterval = 5 * time.Second
	QueueBatchSize     = 100
	QueueClaimDuration = 5 * time.Minute

	// DefaultClockSkewToleranceSeconds is the max amount an event's `time`
	// may be ahead of server "now" before ingest rejects it (ADR-002),
	// applied when a metric hasn't set its own clock_skew_tolerance_seconds.
	DefaultClockSkewToleranceSeconds = 300

	// DefaultAPIKeyCacheSeconds bounds how long a deactivated API key keeps
	// working on an instance that resolved it before (security.api_key_cache_seconds).
	DefaultAPIKeyCacheSeconds = 5

	// DefaultDBMaxConns is the default connection pool size (database.max_conns).
	DefaultDBMaxConns = 20

	// Late-event policies (ADR-002): govern events whose `time` falls in a
	// billing period (calendar month) earlier than the current one.
	LateEventAcceptIntoOpenPeriod = "accept_into_open_period"
	LateEventRouteToNextPeriod    = "route_to_next_period"
	LateEventReject               = "reject"
	LateEventQuarantine           = "quarantine"

	// DefaultLateEventPolicy applies when a metric hasn't set its own
	// late_event_policy. Matches today's pre-ADR-002 behaviour (late events
	// are simply accepted into their own, now-reopened period) so this
	// migration does not change default behaviour for existing metrics.
	DefaultLateEventPolicy = LateEventAcceptIntoOpenPeriod

	// Metric kinds (ADR-006): "counter" is a plain usage counter (the only
	// kind that existed before this ADR); "outcome" is an agentic/outcome
	// billing event whose properties must be a validated OutcomePayload
	// (outcome_type required) instead of free-form JSON.
	MetricKindCounter = "counter"
	MetricKindOutcome = "outcome"

	// DefaultMetricKind applies when a metric hasn't set kind. Matches
	// pre-ADR-006 behaviour: no metric predates this change with anything
	// but plain counter semantics.
	DefaultMetricKind = MetricKindCounter
)

// IsValidMetricKind reports whether s is a known metric kind (ADR-006).
func IsValidMetricKind(s string) bool {
	switch s {
	case MetricKindCounter, MetricKindOutcome:
		return true
	default:
		return false
	}
}

// IsValidLateEventPolicy reports whether s is one of the four late-event
// policy values.
func IsValidLateEventPolicy(s string) bool {
	switch s {
	case LateEventAcceptIntoOpenPeriod, LateEventRouteToNextPeriod, LateEventReject, LateEventQuarantine:
		return true
	default:
		return false
	}
}

// ── Nested config types ───────────────────────────────────────────────────────

// ServerConfig holds HTTP server and observability settings.
type ServerConfig struct {
	// Port is the TCP port the HTTP server listens on. Defaults to "8080".
	Port string `yaml:"port"`
	// LogLevel is one of: trace, debug, info, warn, error, fatal, panic.
	LogLevel string `yaml:"log_level"`
	// CORSOrigins is a comma-separated list of allowed origins. "*" permits all.
	CORSOrigins string `yaml:"cors_origins"`
	// MaxImportMB is the largest bundle POST /v1/import accepts, in megabytes.
	// Every other endpoint keeps the small request limit. Defaults to 512.
	MaxImportMB int `yaml:"max_import_mb"`
}

// DatabaseConfig holds PostgreSQL connection settings.
type DatabaseConfig struct {
	// URL is the libpq-style connection string, e.g.
	// "postgres://user:pass@host:5432/db?sslmode=disable".
	URL string `yaml:"url"`
	// MaxConns is the size of the connection pool, shared by the group-commit
	// flushers, the sink and queue workers and every request. Default
	// DefaultDBMaxConns; the metric billing_db_pool_empty_acquires_total
	// shows when it is too small.
	MaxConns int `yaml:"max_conns"`
}

// SecurityConfig holds authentication and encryption credentials.
type SecurityConfig struct {
	// MasterKey is the shared secret for API authentication (Bearer token).
	MasterKey string `yaml:"master_key"`
	// EncryptionKey is a 32-byte hex-encoded AES-256 key used to encrypt
	// stored payment credentials.
	EncryptionKey string `yaml:"encryption_key"`
	// APIKeyCacheSeconds is how long each instance keeps a resolved API key
	// in memory instead of reading it from PostgreSQL on every request. A key
	// deactivated in the database is refused by every instance within this
	// time. 0 disables the cache. Default DefaultAPIKeyCacheSeconds.
	APIKeyCacheSeconds int `yaml:"api_key_cache_seconds"`
}

// KafkaConfig holds Kafka broker connection parameters.
// It is reused by both QueueConfig and SubscriberConfig.
type KafkaConfig struct {
	// Brokers is a comma-separated list of broker addresses, e.g. "kafka:9092".
	Brokers string `yaml:"brokers"`
	// Topic is the Kafka topic name.
	Topic string `yaml:"topic"`
	// ConsumerGroup is the consumer group ID.
	ConsumerGroup string `yaml:"consumer_group"`
}

// ClickhouseConfig holds ClickHouse-specific settings.
type ClickhouseConfig struct {
	// DSN is the ClickHouse connection string, e.g.
	// "clickhouse://user:pass@host:9000/db".
	DSN string `yaml:"dsn"`
	// MetaBackend is accepted for compatibility and has no effect: with the
	// clickhouse backend, PostgreSQL holds keys, events and aggregates (the
	// source of truth) and ClickHouse mirrors the events, whichever value
	// is set. Accepted values: "postgres" | "timescaledb".
	MetaBackend string `yaml:"meta_backend"`
}

// StoreConfig selects the event storage backend.
type StoreConfig struct {
	// Backend selects the implementation:
	//   "postgres"    — standard PostgreSQL (default)
	//   "timescaledb" — TimescaleDB with time_bucket queries
	//   "clickhouse"  — PostgreSQL plus a ClickHouse mirror of the events for
	//                   lists and histograms (requires Clickhouse.DSN)
	Backend    string           `yaml:"backend"`
	Clickhouse ClickhouseConfig `yaml:"clickhouse"`
}

// QueueConfig selects the internal event queue used between ingest and worker.
type QueueConfig struct {
	// Backend selects the implementation:
	//   "postgres" — backed by the event_queue table (default)
	//   "kafka"    — backed by a Kafka topic (requires Kafka.Brokers)
	Backend string      `yaml:"backend"`
	Kafka   KafkaConfig `yaml:"kafka"`
}

// SubscriberConfig selects the optional external ingest subscriber.
// When enabled, the API consumes events from an external topic in addition to
// (or instead of) the REST ingest endpoint.
type SubscriberConfig struct {
	// Backend selects the implementation:
	//   "noop"  — disabled; Subscribe blocks until context is cancelled (default)
	//   "kafka" — consumes from an external Kafka topic
	Backend string      `yaml:"backend"`
	Kafka   KafkaConfig `yaml:"kafka"`
}

// Pipeline roles. One binary runs any combination.
const (
	RoleGateway = "gateway" // accepts requests, writes the raw-events log (INGEST_MODE=log)
	RoleDedup   = "dedup"   // owns key-store shards, decides new, duplicate or conflict
	RoleSink    = "sink"    // writes accepted events and their aggregates to PostgreSQL
)

// PipelineConfig configures the log-first pipeline (tier M, ADR-019).
type PipelineConfig struct {
	// Brokers is a comma-separated list of Kafka-compatible brokers (Redpanda).
	Brokers string `yaml:"brokers"`
	// Roles lists the roles this process runs: gateway, dedup, sink.
	Roles []string `yaml:"roles"`
	// TopicPrefix prefixes the three topics. Default "abaxus".
	TopicPrefix string `yaml:"topic_prefix"`
	// Partitions is the partition count used when topics are created. It
	// fixes the number of key-store shards, so choose it for the growth you
	// expect: it cannot be changed without re-keying. Default 8.
	Partitions int `yaml:"partitions"`
	// Replication is the replication factor for created topics. Default 1;
	// production uses 3 with min.insync.replicas=2.
	Replication int `yaml:"replication"`
	// DataDir holds the dedup key store. Use local NVMe. Default ./data/keystore.
	DataDir string `yaml:"data_dir"`
	// DedupPartitions lists the raw-log partitions this process owns, as
	// "0-3,6". Empty means all of them. Exactly one process must own each
	// partition; there is no automatic failover yet (see docs/pipeline.md).
	DedupPartitions string `yaml:"dedup_partitions"`
	// SinkWorkers is the number of parallel PostgreSQL writers. Default 4.
	SinkWorkers int `yaml:"sink_workers"`
	// CacheMB sizes the key store's block cache. Default 64.
	CacheMB int `yaml:"cache_mb"`
	// KeyStoreNoSync skips the fsync of key-store commits. Never in production.
	KeyStoreNoSync bool `yaml:"keystore_no_sync"`
	// RecordFormat is the format the gateway writes to the raw log: "json"
	// (default) or "binary". Every role reads both, so switch it to binary
	// only once every process runs a version that reads binary records, and
	// back to json before downgrading to one that does not.
	RecordFormat string `yaml:"record_format"`
}

// Has reports whether the process runs role.
func (p PipelineConfig) Has(role string) bool {
	for _, r := range p.Roles {
		if strings.EqualFold(strings.TrimSpace(r), role) {
			return true
		}
	}
	return false
}

// EventsConfig groups all event-pipeline settings.
type EventsConfig struct {
	// Pipeline configures the log-first pipeline. Off unless Brokers is set.
	Pipeline PipelineConfig `yaml:"pipeline"`

	// MaxBatchSize is the maximum number of events accepted in a single
	// batch ingest request. Defaults to 1000.
	MaxBatchSize int `yaml:"max_batch_size"`
	// DedupWindowHours is ignored.
	//
	// Deprecated: a 24-hour dedup window silently double-bills late retries.
	// Use IdempotencyHorizonDays. Kept so existing configuration still parses.
	DedupWindowHours int `yaml:"dedup_window_hours"`

	// IdempotencyHorizonDays is how long idempotency keys are kept before the
	// cleanup worker purges them. Events whose time is older than the horizon
	// are quarantined so a replay can never be counted twice. Defaults to 400.
	IdempotencyHorizonDays int `yaml:"idempotency_horizon_days"`

	// IngestMode is "auto" (default), "direct" or "queued". Direct mode stores
	// and counts events inside the request with group commit and answers
	// duplicate/conflict definitively. Queued mode publishes to the queue and
	// lets the worker count them (required for Kafka transport).
	// Log mode writes to the raw-events log and answers once it is durable
	// (tier M; needs events.pipeline).
	IngestMode string `yaml:"ingest_mode"`
	// IngestFlushers is the number of parallel group-commit loops in direct
	// mode. Defaults to 4.
	IngestFlushers int `yaml:"ingest_flushers"`

	// EnforceHardCaps makes ingest refuse events that would take a customer
	// past a hard-cap budget (HTTP 429 BUDGET_CAP_REACHED). Off by default.
	// Usage is read from a per-replica cache (a few seconds old), so a cap can
	// be overshot by what other replicas accept in that time.
	EnforceHardCaps bool `yaml:"enforce_hard_caps"`

	// FileDropRoot is the directory file sources may watch (one sub-folder per
	// source). Empty turns file drop off.
	FileDropRoot string `yaml:"file_drop_root"`

	// WorkerConcurrency is the number of parallel queue consumers. Defaults to 4.
	WorkerConcurrency int `yaml:"worker_concurrency"`
	// WorkerBatchSize is the number of events each consumer commits in one
	// transaction. Defaults to 500.
	WorkerBatchSize int `yaml:"worker_batch_size"`
	// WorkerMaxAttempts is how many times a failing message is retried before
	// it is marked dead. Defaults to 5.
	WorkerMaxAttempts int `yaml:"worker_max_attempts"`

	// Store selects the event storage backend.
	Store StoreConfig `yaml:"store"`
	// Queue selects the internal event queue.
	Queue QueueConfig `yaml:"queue"`
	// IngestSubscriber selects the optional external ingest source.
	IngestSubscriber SubscriberConfig `yaml:"ingest_subscriber"`

	// RetentionMonths is how many months of monthly events partitions
	// (ADR-008) to retain before the cleanup worker drops them outright.
	// 0 (default) means retain forever — partitioning still pays for itself
	// via query pruning even with retention disabled.
	RetentionMonths int `yaml:"retention_months"`
}

// Config is the top-level application configuration.
// It is populated from an optional YAML source, then overridden by
// environment variables, and finally validated before use.
type Config struct {
	Server   ServerConfig   `yaml:"server"`
	Database DatabaseConfig `yaml:"database"`
	Security SecurityConfig `yaml:"security"`
	Events   EventsConfig   `yaml:"events"`
}

// ── Defaults ──────────────────────────────────────────────────────────────────

// defaults returns a Config pre-filled with production-safe defaults.
// YAML or env values overlay these at load time.
func defaults() Config {
	return Config{
		Database: DatabaseConfig{MaxConns: DefaultDBMaxConns},
		Security: SecurityConfig{APIKeyCacheSeconds: DefaultAPIKeyCacheSeconds},
		Server: ServerConfig{
			Port:        DefaultPort,
			LogLevel:    DefaultLogLevel,
			CORSOrigins: "http://localhost:3000",
			MaxImportMB: DefaultMaxImportMB,
		},
		Events: EventsConfig{
			MaxBatchSize:     DefaultMaxBatchSize,
			DedupWindowHours: DefaultDedupWindowHours,

			IdempotencyHorizonDays: DefaultIdempotencyHorizonDays,
			IngestMode:             IngestModeAuto,
			IngestFlushers:         DefaultIngestFlushers,
			WorkerConcurrency:      DefaultWorkerConcurrency,
			WorkerBatchSize:        DefaultWorkerBatchSize,
			WorkerMaxAttempts:      DefaultWorkerMaxAttempts,
			Store: StoreConfig{
				Backend: "postgres",
				Clickhouse: ClickhouseConfig{
					MetaBackend: "postgres",
				},
			},
			Queue: QueueConfig{
				Backend: "postgres",
				Kafka: KafkaConfig{
					Topic:         "abaxus.events",
					ConsumerGroup: "abaxus-worker",
				},
			},
			IngestSubscriber: SubscriberConfig{
				Backend: "noop",
				Kafka: KafkaConfig{
					Topic:         "abaxus.ingest",
					ConsumerGroup: "abaxus-ingest",
				},
			},
		},
	}
}

// ── Loaders ───────────────────────────────────────────────────────────────────

// Load is the primary entry point. It builds Config in three steps:
//
//  1. Start from sensible defaults.
//  2. If yamlPath is non-empty, unmarshal the file; else if yamlText is
//     non-empty, unmarshal the string. Fields absent from the YAML document
//     retain their default values.
//  3. Apply environment variable overrides (env always wins).
//  4. Validate required fields.
//
// When both yamlPath and yamlText are empty, Load behaves identically to the
// v1 LoadConfig() — pure environment variable configuration.
func Load(yamlPath, yamlText string) (*Config, error) {
	cfg := defaults()

	switch {
	case yamlPath != "":
		data, err := os.ReadFile(yamlPath)
		if err != nil {
			return nil, fmt.Errorf("config: read %q: %w", yamlPath, err)
		}
		if err := yaml.Unmarshal(data, &cfg); err != nil {
			return nil, fmt.Errorf("config: parse %q: %w", yamlPath, err)
		}
	case yamlText != "":
		if err := yaml.Unmarshal([]byte(yamlText), &cfg); err != nil {
			return nil, fmt.Errorf("config: parse inline YAML: %w", err)
		}
	}

	applyEnv(&cfg)

	if err := validate(&cfg); err != nil {
		return nil, err
	}
	return &cfg, nil
}

// LoadConfig is kept for backward compatibility. It loads configuration
// exclusively from environment variables (no YAML).
func LoadConfig() (*Config, error) {
	return Load("", "")
}

// ── Validation ────────────────────────────────────────────────────────────────

func validate(cfg *Config) error {
	var missing []string
	if cfg.Database.URL == "" {
		missing = append(missing, "DATABASE_URL / database.url")
	}
	if cfg.Security.MasterKey == "" {
		missing = append(missing, "API_MASTER_KEY / security.master_key")
	}
	if cfg.Security.EncryptionKey == "" {
		missing = append(missing, "ENCRYPTION_KEY / security.encryption_key")
	}
	if cfg.Events.Queue.Backend == "kafka" && cfg.Events.Queue.Kafka.Brokers == "" {
		missing = append(missing, "KAFKA_BROKERS / events.queue.kafka.brokers")
	}
	if (cfg.Events.IngestMode == IngestModeLog || len(cfg.Events.Pipeline.Roles) > 0) && cfg.Events.Pipeline.Brokers == "" {
		missing = append(missing, "PIPELINE_BROKERS / events.pipeline.brokers")
	}
	if cfg.Events.IngestSubscriber.Backend == "kafka" && cfg.Events.IngestSubscriber.Kafka.Brokers == "" {
		missing = append(missing, "KAFKA_BROKERS or KAFKA_INGEST_BROKERS / events.ingest_subscriber.kafka.brokers")
	}
	if cfg.Events.Store.Backend == "clickhouse" && cfg.Events.Store.Clickhouse.DSN == "" {
		missing = append(missing, "CLICKHOUSE_DSN / events.store.clickhouse.dsn")
	}
	if len(missing) > 0 {
		return fmt.Errorf("missing required configuration: %s", strings.Join(missing, ", "))
	}
	switch cfg.Events.Pipeline.RecordFormat {
	case "", "json", "binary":
	default:
		return fmt.Errorf("events.pipeline.record_format / PIPELINE_RECORD_FORMAT: %q is not json or binary", cfg.Events.Pipeline.RecordFormat)
	}
	return nil
}
