package eventstore

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// startClickhouseContainer starts a ClickHouse server and returns a pool
// opened with OpenClickhouse (so the schema is in place).
func startClickhouseContainer(t *testing.T, opts ...testcontainers.CustomizeRequestOption) *sql.DB {
	t.Helper()
	ctx := context.Background()
	req := testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "clickhouse/clickhouse-server:25.8",
			ExposedPorts: []string{"9000/tcp", "8123/tcp"},
			Env: map[string]string{
				"CLICKHOUSE_DB": "abaxus", "CLICKHOUSE_USER": "abaxus", "CLICKHOUSE_PASSWORD": "abaxus",
				"CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT": "1",
			},
			WaitingFor: wait.ForHTTP("/ping").WithPort("8123/tcp").WithStartupTimeout(120 * time.Second),
		},
		Started: true,
	}
	for _, o := range opts {
		require.NoError(t, o.Customize(&req))
	}
	ctr, err := testcontainers.GenericContainer(ctx, req)
	require.NoError(t, err)
	t.Cleanup(func() { _ = ctr.Terminate(context.Background()) })
	host, err := ctr.Host(ctx)
	require.NoError(t, err)
	port, err := ctr.MappedPort(ctx, "9000/tcp")
	require.NoError(t, err)
	db, err := OpenClickhouse(ctx, fmt.Sprintf("clickhouse://abaxus:abaxus@%s:%s/abaxus", host, port.Port()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return db
}
