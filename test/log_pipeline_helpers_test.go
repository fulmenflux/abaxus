package test

import (
	"context"
	"fmt"
	"net"
	"testing"
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/pipeline"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const redpandaImage = "docker.redpanda.com/redpandadata/redpanda:v25.1.7"

// startRedpanda starts one broker on a fixed host port, so the address it
// advertises is the address the test dials. It returns host:port.
func startRedpanda(t *testing.T, ctx context.Context) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	port := l.Addr().(*net.TCPAddr).Port
	require.NoError(t, l.Close())
	ctr, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		Started: true,
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        redpandaImage,
			ExposedPorts: []string{fmt.Sprintf("%d:%d/tcp", port, port)},
			Cmd: []string{"redpanda", "start", "--mode", "dev-container", "--smp", "1", "--memory", "1G",
				"--node-id", "0", "--check=false",
				"--kafka-addr", fmt.Sprintf("PLAINTEXT://0.0.0.0:%d", port),
				"--advertise-kafka-addr", fmt.Sprintf("PLAINTEXT://127.0.0.1:%d", port)},
			WaitingFor: wait.ForLog("Successfully started Redpanda").WithStartupTimeout(120 * time.Second),
		},
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	return fmt.Sprintf("127.0.0.1:%d", port)
}

// startLogPipeline wires the gateway into app and runs the dedup stage and the
// sink in the background until ctx ends. The gateway writes binary records, so
// the guarantee suite covers that format end to end; the JSON format and a log
// holding both are covered by internal/pipeline's integration test.
func startLogPipeline(t *testing.T, ctx context.Context, app *container.App, pool *pgxpool.Pool, store *eventstore.PostgresStore, brokers string) {
	t.Helper()
	pc := config.PipelineConfig{
		Brokers: brokers, TopicPrefix: "guarantees", Partitions: 4, Replication: 1,
		DataDir: t.TempDir(), SinkWorkers: 2, KeyStoreNoSync: true,
		Roles:        []string{config.RoleGateway, config.RoleDedup, config.RoleSink},
		RecordFormat: pipeline.RecordFormatBinary,
	}
	app.Cfg.Events.Pipeline = pc
	topics, err := pipeline.EnsureTopics(ctx, pc)
	require.NoError(t, err)

	gw := pipeline.NewGateway(pc, topics)
	t.Cleanup(func() { _ = gw.Close() })
	app.Gateway = gw

	stage, err := pipeline.NewStage(ctx, pc, topics, zerolog.Nop())
	require.NoError(t, err)
	go func() { _ = stage.Run(ctx) }()
	go pipeline.NewSink(pool, store, pc, topics, zerolog.Nop()).Run(ctx)
}
