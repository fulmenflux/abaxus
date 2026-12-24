// Package container defines the application dependency container (App).
// All handler constructors accept *App and extract only what they need.
package container

import (
	"github.com/abaxus/abaxus-api/internal/audit"
	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/eventstore"
	"github.com/abaxus/abaxus-api/internal/observability"
	"github.com/abaxus/abaxus-api/internal/payments"
	"github.com/abaxus/abaxus-api/internal/pipeline"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/abaxus/abaxus-api/internal/webhooks"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rs/zerolog"
)

// App holds every shared dependency. Handlers receive *App and unpack what
// they need in their own New() constructors.
type App struct {
	Cfg     *config.Config
	DB      *pgxpool.Pool
	Log     zerolog.Logger
	Metrics *observability.Metrics
	Audit   *audit.Writer
	// Webhooks fans outbound events out to registered subscriptions (Phase 5).
	// Its background DeliveryWorker is constructed separately in main.go (not
	// stored here) since webhooks.DeliveryWorker takes explicit dependencies
	// rather than *App, avoiding an import cycle back into this package.
	Webhooks    *webhooks.Writer
	PaymentsSvc *payments.Service
	Queue       queue.Queue
	// Gateway writes to the raw-events log when INGEST_MODE=log; nil otherwise.
	Gateway          *pipeline.Gateway
	IngestSubscriber queue.Subscriber
	// EventStore is the single storage abstraction for all event-domain
	// operations. Use eventstore.NewPostgres, eventstore.NewTimescale, or
	// eventstore.NewClickhouse to select the backend at startup.
	EventStore eventstore.EventStore
}
