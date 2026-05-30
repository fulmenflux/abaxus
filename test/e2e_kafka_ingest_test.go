package test

// e2e_kafka_ingest_test.go — end-to-end tests for the Kafka ingest subscriber.
//
// These tests spin up real Docker containers for both Kafka and PostgreSQL via
// testcontainers, publish domain.EventInput messages directly onto a Kafka topic,
// and assert that the IngestSubscriberWorker delivers them into the events table
// through the standard EventService.Ingest() pipeline — the same path used by
// the REST endpoints.
//
// What is covered:
//   - Single event published to Kafka arrives in the events table.
//   - A batch of events all arrive with correct counts.
//   - Duplicate idempotency_key is deduplicated (only one row in events).
//   - Invalid JSON is routed to the dead-letter topic without stalling the worker.
//   - usage_aggregates are updated after Kafka-ingested events are processed.

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/migrations"
	"github.com/abaxus/abaxus-api/internal/pgdb"
	"github.com/abaxus/abaxus-api/internal/pgq"
	"github.com/abaxus/abaxus-api/internal/queue"
	kafkago "github.com/segmentio/kafka-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/stretchr/testify/suite"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"
)

const kafkaIngestTopic = "abaxus.ingest.test"

// KafkaIngestSuite wires a real Kafka broker + PostgreSQL against the full
// IngestSubscriberWorker + pgq.Worker pipeline.
type KafkaIngestSuite struct {
	suite.Suite

	pgContainer    testcontainers.Container
	kafkaContainer testcontainers.Container
	db             *pgxpool.Pool

	brokers string // comma-separated broker addresses
	writer  *kafkago.Writer
	ctx     context.Context
	cancel  context.CancelFunc
}

func TestKafkaIngest(t *testing.T) {
	suite.Run(t, new(KafkaIngestSuite))
}

// ── Setup / teardown ──────────────────────────────────────────────────────────

func (s *KafkaIngestSuite) SetupSuite() {
	s.ctx, s.cancel = context.WithCancel(context.Background())

	// ── 1. Postgres container ─────────────────────────────────────────────────

	pgCtr, err := postgres.RunContainer(s.ctx,
		testcontainers.WithImage("postgres:16-alpine"),
		postgres.WithDatabase("abaxus_kafka_e2e"),
		postgres.WithUsername("abaxus"),
		postgres.WithPassword("abaxus"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).WithStartupTimeout(60*time.Second),
		),
	)
	require.NoError(s.T(), err)
	s.pgContainer = pgCtr

	connStr, err := pgCtr.ConnectionString(s.ctx, "sslmode=disable")
	require.NoError(s.T(), err)

	pool, err := pgdb.New(s.ctx, connStr, pgdb.PoolOptions{
		MaxConns:        5,
		MinConns:        1,
		MaxConnLifetime: 5 * time.Minute,
		MaxConnIdleTime: 1 * time.Minute,
	})
	require.NoError(s.T(), err)
	s.db = pool

	require.NoError(s.T(), migrations.Run(s.ctx, pool))

	// Insert a test metric directly — the ingest path validates metric_key is
	// non-empty but does not look it up in the DB, so this is for aggregation
	// queries in TestAggregatesUpdatedAfterIngest only.
	_, err = pool.Exec(s.ctx,
		`INSERT INTO metrics (key, display_name, aggregation_type, value_type)
		 VALUES ('api_calls', 'API Calls', 'sum', 'integer')
		 ON CONFLICT DO NOTHING`,
	)
	require.NoError(s.T(), err)

	// ── 2. Kafka container ────────────────────────────────────────────────────

	kafkaCtr, err := tckafka.RunContainer(s.ctx,
		testcontainers.WithImage("confluentinc/confluent-local:7.5.0"),
	)
	require.NoError(s.T(), err)
	s.kafkaContainer = kafkaCtr

	brokers, err := kafkaCtr.Brokers(s.ctx)
	require.NoError(s.T(), err)
	require.NotEmpty(s.T(), brokers, "kafka container should expose at least one broker")
	s.brokers = strings.Join(brokers, ",")

	// ── 3. Pre-create the topic + DLQ topic via an admin connection ───────────
	//
	// confluentinc/confluent-local has auto-create enabled, but we create
	// explicitly so both the ingest topic and its DLQ exist before the worker
	// starts — avoiding a race between the first consumer poll and topic creation.

	s.createTopic(kafkaIngestTopic, 1, 1)
	s.createTopic(kafkaIngestTopic+"-dlq", 1, 1)

	// ── 4. Build the application container ───────────────────────────────────

	cfg := &config.Config{
		Database: config.DatabaseConfig{URL: connStr},
		Security: config.SecurityConfig{
			MasterKey:     testMasterKey,
			EncryptionKey: testEncryptKey,
		},
		Server: config.ServerConfig{Port: "0", LogLevel: "warn"},
		Events: config.EventsConfig{
			MaxBatchSize:     testMaxBatchSize,
			DedupWindowHours: 24,
			Store:            config.StoreConfig{Backend: "postgres"},
			Queue: config.QueueConfig{
				Backend: "postgres",
				Kafka:   config.KafkaConfig{Brokers: s.brokers},
			},
			IngestSubscriber: config.SubscriberConfig{
				Backend: "kafka",
				Kafka: config.KafkaConfig{
					Brokers:       s.brokers,
					Topic:         kafkaIngestTopic,
					ConsumerGroup: "abaxus-ingest-test",
				},
			},
		},
	}

	ingestSub := queue.NewKafkaSubscriber(s.brokers, kafkaIngestTopic, "abaxus-ingest-test")

	appContainer := &container.App{
		Cfg:              cfg,
		DB:               pool,
		Metrics:          getMetrics(),
		Queue:            queue.NewPostgres(pool),
		EventStore:       eventstore.NewPostgres(pool),
		IngestSubscriber: ingestSub,
	}

	// ── 5. Start background workers ───────────────────────────────────────────
	//
	// pgq.Worker  — drains the internal Postgres event_queue and writes
	//               aggregated results to usage_aggregates.
	// IngestSubscriberWorker — consumes from the Kafka ingest topic and calls
	//               EventService.Ingest(), which pushes to the Postgres queue.

	worker := pgq.New(appContainer)
	go worker.Start(s.ctx, "kafka-e2e-worker")

	ingestWorker := pgq.NewIngestSubscriberWorker(appContainer)
	go ingestWorker.Start(s.ctx)

	// ── 6. kafka-go writer for publishing test events ─────────────────────────

	s.writer = &kafkago.Writer{
		Addr:                   kafkago.TCP(brokers...),
		Topic:                  kafkaIngestTopic,
		Balancer:               &kafkago.LeastBytes{},
		RequiredAcks:           kafkago.RequireOne,
		AllowAutoTopicCreation: false, // we created it above
	}

	// ── 7. Wait until the consumer group is stable ────────────────────────────
	//
	// Replaces time.Sleep: actively polls DescribeGroups until the ingest worker
	// has joined the group and received its partition assignment. This eliminates
	// the race where tests publish before the consumer is ready and messages are
	// consumed from a later offset.
	s.waitForConsumerGroupStable("abaxus-ingest-test", 30*time.Second)
}

func (s *KafkaIngestSuite) TearDownSuite() {
	s.cancel()

	if s.writer != nil {
		_ = s.writer.Close()
	}
	if s.db != nil {
		s.db.Close()
	}
	if s.pgContainer != nil {
		_ = s.pgContainer.Terminate(context.Background())
	}
	if s.kafkaContainer != nil {
		_ = s.kafkaContainer.Terminate(context.Background())
	}
}

// ── Helpers ───────────────────────────────────────────────────────────────────

// waitForConsumerGroupStable polls DescribeGroups until the given consumer
// group reports state "Stable" with at least one active member. This is the
// correct way to synchronise tests with a background consumer goroutine — it
// avoids both the over-wait of a fixed sleep and the under-wait that causes
// events published before assignment to be missed.
func (s *KafkaIngestSuite) waitForConsumerGroupStable(groupID string, timeout time.Duration) {
	client := &kafkago.Client{
		Addr:    kafkago.TCP(strings.Split(s.brokers, ",")...),
		Timeout: 5 * time.Second,
	}

	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		resp, err := client.DescribeGroups(s.ctx, &kafkago.DescribeGroupsRequest{
			GroupIDs: []string{groupID},
		})
		if err == nil && len(resp.Groups) > 0 &&
			resp.Groups[0].Error == nil &&
			resp.Groups[0].GroupState == "Stable" &&
			len(resp.Groups[0].Members) > 0 {
			return
		}

		select {
		case <-s.ctx.Done():
			s.T().Fatal("context cancelled while waiting for consumer group to stabilise")
		case <-time.After(300 * time.Millisecond):
		}
	}
	s.T().Fatalf("timed out after %s waiting for consumer group %q to become stable", timeout, groupID)
}

// createTopic creates a Kafka topic via the low-level admin API.
func (s *KafkaIngestSuite) createTopic(topic string, partitions, replication int) {
	conn, err := kafkago.Dial("tcp", strings.Split(s.brokers, ",")[0])
	require.NoError(s.T(), err, "dial kafka for topic creation")
	defer conn.Close()

	controller, err := conn.Controller()
	require.NoError(s.T(), err, "get kafka controller")

	controllerConn, err := kafkago.Dial("tcp", fmt.Sprintf("%s:%d", controller.Host, controller.Port))
	require.NoError(s.T(), err, "dial kafka controller")
	defer controllerConn.Close()

	err = controllerConn.CreateTopics(kafkago.TopicConfig{
		Topic:             topic,
		NumPartitions:     partitions,
		ReplicationFactor: replication,
	})
	// Ignore "topic already exists" errors.
	if err != nil && !strings.Contains(err.Error(), "already exists") {
		require.NoError(s.T(), err, "create topic %s", topic)
	}
}

// publish marshals each EventInput as a Kafka message and writes it to the
// ingest topic. Uses a write deadline to surface broker connectivity issues early.
func (s *KafkaIngestSuite) publish(events ...domain.EventInput) {
	msgs := make([]kafkago.Message, len(events))
	for i, evt := range events {
		payload, err := json.Marshal(evt)
		require.NoError(s.T(), err)
		msgs[i] = kafkago.Message{
			Key:   []byte(evt.IdempotencyKey),
			Value: payload,
		}
	}
	writeCtx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	require.NoError(s.T(), s.writer.WriteMessages(writeCtx, msgs...))
}

// publishRaw writes a raw byte slice onto the ingest topic (for invalid-JSON tests).
func (s *KafkaIngestSuite) publishRaw(key string, payload []byte) {
	writeCtx, cancel := context.WithTimeout(s.ctx, 10*time.Second)
	defer cancel()
	require.NoError(s.T(), s.writer.WriteMessages(writeCtx, kafkago.Message{
		Key:   []byte(key),
		Value: payload,
	}))
}

// waitForEvents polls the events table until at least want rows exist for the
// given customer, or until the timeout elapses.
func (s *KafkaIngestSuite) waitForEvents(customerID string, want int) {
	deadline := time.Now().Add(20 * time.Second)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		var count int
		_ = s.db.QueryRow(s.ctx,
			`SELECT COUNT(*) FROM events WHERE customer_id = $1`, customerID,
		).Scan(&count)
		if count >= want {
			return
		}

		select {
		case <-s.ctx.Done():
			s.T().Fatalf("context cancelled waiting for %d events for customer %s", want, customerID)
		case <-ticker.C:
			if time.Now().After(deadline) {
				s.T().Fatalf("timed out waiting for %d events for customer %s", want, customerID)
			}
		}
	}
}

// waitForAggregates polls usage_aggregates until a row with the expected value
// exists for the given customer + metric, or until the timeout elapses.
func (s *KafkaIngestSuite) waitForAggregates(customerID, metricKey string, wantValue int64) {
	deadline := time.Now().Add(20 * time.Second)
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()

	for {
		var total int64
		_ = s.db.QueryRow(s.ctx,
			`SELECT COALESCE(SUM(event_count), 0)
			 FROM usage_aggregates
			 WHERE customer_id = $1 AND metric_key = $2`,
			customerID, metricKey,
		).Scan(&total)
		if total >= wantValue {
			return
		}

		select {
		case <-s.ctx.Done():
			s.T().Fatalf("context cancelled waiting for %d aggregated events (customer=%s metric=%s)",
				wantValue, customerID, metricKey)
		case <-ticker.C:
			if time.Now().After(deadline) {
				s.T().Fatalf("timed out waiting for %d aggregated events (customer=%s metric=%s)",
					wantValue, customerID, metricKey)
			}
		}
	}
}

// readDLQMessages opens a fresh consumer group on the DLQ topic starting from
// the earliest available offset, and collects all messages within timeout.
// A unique GroupID is used on every call so there is no dependency on
// committed offsets from previous test cases — each call independently reads
// the full DLQ history and the caller searches for its own payload.
// Once at least one message is found and a subsequent poll finds nothing, it
// exits early rather than waiting out the full timeout.
func (s *KafkaIngestSuite) readDLQMessages(timeout time.Duration) [][]byte {
	groupID := fmt.Sprintf("abaxus-dlq-verifier-%d", time.Now().UnixNano())
	reader := kafkago.NewReader(kafkago.ReaderConfig{
		Brokers:     strings.Split(s.brokers, ","),
		Topic:       kafkaIngestTopic + "-dlq",
		GroupID:     groupID,
		StartOffset: kafkago.FirstOffset, // always read from the beginning
		MinBytes:    1,
		MaxBytes:    1 << 20,
		MaxWait:     200 * time.Millisecond,
	})
	defer reader.Close()

	var payloads [][]byte
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(s.ctx, 500*time.Millisecond)
		msg, err := reader.FetchMessage(ctx)
		cancel()
		if err != nil {
			// No messages available; if we already collected some, stop early.
			if len(payloads) > 0 {
				break
			}
			continue
		}
		payloads = append(payloads, msg.Value)
		_ = reader.CommitMessages(s.ctx, msg)
	}
	return payloads
}

// uniqueCustomer returns a new unique customer ID for each test case to prevent
// inter-test interference when tests run sequentially in the same database.
func uniqueCustomer(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, time.Now().UnixNano())
}

// eventInput builds a minimal valid EventInput.
func eventInput(customerID, metricKey, idempKey string, value int) domain.EventInput {
	return domain.EventInput{
		CustomerID:     customerID,
		MetricKey:      metricKey,
		Value:          decimal.NewFromInt(int64(value)),
		Timestamp:      time.Now().UTC().Format(time.RFC3339),
		IdempotencyKey: idempKey,
	}
}

// ── Tests ─────────────────────────────────────────────────────────────────────

// TestSingleEventIngested publishes one event to the Kafka topic and verifies
// that it appears in the events table.
func (s *KafkaIngestSuite) TestSingleEventIngested() {
	t := s.T()
	customerID := uniqueCustomer("single")
	idempKey := fmt.Sprintf("single-evt-%d", time.Now().UnixNano())

	s.publish(eventInput(customerID, "api_calls", idempKey, 1))
	s.waitForEvents(customerID, 1)

	var count int
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT COUNT(*) FROM events WHERE customer_id = $1 AND idempotency_key = $2`,
		customerID, idempKey,
	).Scan(&count))
	assert.Equal(t, 1, count, "exactly one event should be stored")
}

// TestBatchEventsIngested publishes 30 events and verifies all arrive in the DB.
func (s *KafkaIngestSuite) TestBatchEventsIngested() {
	t := s.T()
	customerID := uniqueCustomer("batch")
	const total = 30

	events := make([]domain.EventInput, total)
	for i := range events {
		events[i] = eventInput(customerID, "api_calls",
			fmt.Sprintf("batch-evt-%s-%d", customerID, i), 1)
	}
	s.publish(events...)
	s.waitForEvents(customerID, total)

	var count int
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT COUNT(*) FROM events WHERE customer_id = $1`, customerID,
	).Scan(&count))
	assert.Equal(t, total, count, "all %d events should be stored", total)
}

// TestIdempotencyDeduplication publishes the same event twice (same
// idempotency_key) and verifies only one row appears in the events table.
func (s *KafkaIngestSuite) TestIdempotencyDeduplication() {
	t := s.T()
	customerID := uniqueCustomer("dedup")
	idempKey := fmt.Sprintf("dedup-evt-%d", time.Now().UnixNano())
	evt := eventInput(customerID, "api_calls", idempKey, 1)

	// Publish the same event twice.
	s.publish(evt, evt)

	// Wait long enough for both messages to be consumed.
	s.waitForEvents(customerID, 1)
	time.Sleep(2 * time.Second) // extra wait to catch any spurious second write

	var count int
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT COUNT(*) FROM events WHERE customer_id = $1 AND idempotency_key = $2`,
		customerID, idempKey,
	).Scan(&count))
	assert.Equal(t, 1, count,
		"duplicate idempotency_key must result in exactly one event row")
}

// TestInvalidJSONRoutedToDLQ publishes an invalid JSON message followed by a
// valid event. Verifies that:
//  1. The garbage message is forwarded to the DLQ topic.
//  2. The subscriber does not stall — the valid event that follows is ingested.
func (s *KafkaIngestSuite) TestInvalidJSONRoutedToDLQ() {
	t := s.T()
	customerID := uniqueCustomer("dlq")
	idempKey := fmt.Sprintf("dlq-valid-%d", time.Now().UnixNano())

	// Publish garbage first, then a valid event.
	s.publishRaw("bad-msg", []byte(`{not valid json!!!`))
	s.publish(eventInput(customerID, "api_calls", idempKey, 1))

	// The valid event must be ingested despite the preceding bad message.
	// Because messages on a single partition are consumed in order, the bad
	// message must have been DLQ'd before the valid event was processed.
	s.waitForEvents(customerID, 1)

	// Read the DLQ — the bad message should appear there.
	dlqMsgs := s.readDLQMessages(10 * time.Second)
	require.NotEmpty(t, dlqMsgs, "DLQ should contain the invalid message")

	found := false
	for _, msg := range dlqMsgs {
		if string(msg) == `{not valid json!!!` {
			found = true
			break
		}
	}
	assert.True(t, found, "DLQ should contain the exact invalid payload")
}

// TestValidationErrorRoutedToDLQ publishes a structurally valid JSON object
// that fails EventInput validation (missing required fields). Verifies that the
// message is routed to the DLQ and the worker continues processing.
func (s *KafkaIngestSuite) TestValidationErrorRoutedToDLQ() {
	t := s.T()
	customerID := uniqueCustomer("valderr")
	validKey := fmt.Sprintf("valderr-valid-%d", time.Now().UnixNano())

	// Valid JSON but missing customer_id — Ingest() returns VALIDATION_ERROR.
	// The idempotency_key is unique to prevent conflicts with other test runs.
	badPayload, _ := json.Marshal(map[string]any{
		"metric_key":      "api_calls",
		"value":           "1",
		"timestamp":       time.Now().UTC().Format(time.RFC3339),
		"idempotency_key": fmt.Sprintf("missing-customer-id-%d", time.Now().UnixNano()),
	})
	s.publishRaw("bad-validation", badPayload)

	// Valid event immediately after.
	s.publish(eventInput(customerID, "api_calls", validKey, 1))
	s.waitForEvents(customerID, 1)

	dlqMsgs := s.readDLQMessages(10 * time.Second)
	require.NotEmpty(t, dlqMsgs, "DLQ should contain the validation-error message")

	found := false
	for _, msg := range dlqMsgs {
		if string(msg) == string(badPayload) {
			found = true
			break
		}
	}
	assert.True(t, found, "DLQ should contain the validation-error payload")
}

// TestAggregatesUpdatedAfterIngest publishes events and verifies that the
// usage_aggregates materialised view reflects the correct total after the pgq
// worker processes the internal event queue.
func (s *KafkaIngestSuite) TestAggregatesUpdatedAfterIngest() {
	t := s.T()
	customerID := uniqueCustomer("agg")
	const eventCount = 10

	events := make([]domain.EventInput, eventCount)
	for i := range events {
		events[i] = eventInput(customerID, "api_calls",
			fmt.Sprintf("agg-evt-%s-%d", customerID, i), 1)
	}
	s.publish(events...)

	// Wait for events to land in the events table, then for aggregates.
	s.waitForEvents(customerID, eventCount)
	s.waitForAggregates(customerID, "api_calls", eventCount)

	var total int64
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT COALESCE(SUM(event_count), 0)
		 FROM usage_aggregates
		 WHERE customer_id = $1 AND metric_key = $2`,
		customerID, "api_calls",
	).Scan(&total))
	assert.Equal(t, int64(eventCount), total,
		"usage_aggregates should reflect all %d ingested events", eventCount)
}

// TestHighVolumeKafkaIngest publishes a large batch to validate that throughput
// through the full Kafka → subscriber → internal queue → aggregation pipeline
// handles concurrent message delivery without data loss or double-counting.
func (s *KafkaIngestSuite) TestHighVolumeKafkaIngest() {
	t := s.T()
	customerID := uniqueCustomer("highvol")
	const eventCount = 200

	events := make([]domain.EventInput, eventCount)
	for i := range events {
		events[i] = eventInput(customerID, "api_calls",
			fmt.Sprintf("hv-evt-%s-%d", customerID, i), 1)
	}

	// Publish in two halves to exercise multiple ConsumeBatch cycles.
	s.publish(events[:100]...)
	s.publish(events[100:]...)

	s.waitForEvents(customerID, eventCount)
	s.waitForAggregates(customerID, "api_calls", eventCount)

	var count int
	require.NoError(t, s.db.QueryRow(s.ctx,
		`SELECT COUNT(*) FROM events WHERE customer_id = $1`, customerID,
	).Scan(&count))
	assert.Equal(t, eventCount, count,
		"all %d high-volume events should be stored exactly once", eventCount)
}
