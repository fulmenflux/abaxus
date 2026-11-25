// Package server wires all domain handlers into a fiber application.
package server

import (
	"time"

	"github.com/abaxus/abaxus-api/internal/config"
	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domains/apikeys"
	"github.com/abaxus/abaxus-api/internal/domains/auditlogs"
	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	connectorsd "github.com/abaxus/abaxus-api/internal/domains/connectors"
	"github.com/abaxus/abaxus-api/internal/domains/creditnotes"
	"github.com/abaxus/abaxus-api/internal/domains/customers"
	"github.com/abaxus/abaxus-api/internal/domains/decisions"
	"github.com/abaxus/abaxus-api/internal/domains/einvoicing"
	"github.com/abaxus/abaxus-api/internal/domains/entitlements"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/domains/health"
	"github.com/abaxus/abaxus-api/internal/domains/ingest"
	"github.com/abaxus/abaxus-api/internal/domains/invoices"
	"github.com/abaxus/abaxus-api/internal/domains/manifest"
	"github.com/abaxus/abaxus-api/internal/domains/mcp"
	domainmetrics "github.com/abaxus/abaxus-api/internal/domains/metrics"
	"github.com/abaxus/abaxus-api/internal/domains/portabilityapi"
	"github.com/abaxus/abaxus-api/internal/domains/priceplans"
	"github.com/abaxus/abaxus-api/internal/domains/pricing"
	"github.com/abaxus/abaxus-api/internal/domains/projects"
	"github.com/abaxus/abaxus-api/internal/domains/settings"
	"github.com/abaxus/abaxus-api/internal/domains/subscriptions"
	"github.com/abaxus/abaxus-api/internal/domains/usage"
	"github.com/abaxus/abaxus-api/internal/domains/wallets"
	"github.com/abaxus/abaxus-api/internal/domains/webhooks"
	"github.com/abaxus/abaxus-api/internal/middleware"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Build constructs and returns a fully wired fiber application.
func Build(app *container.App) *fiber.App {
	fiberApp := fiber.New(fiber.Config{
		// Bodies stream and the limit is the import limit; BodyGuard below holds
		// every other route to DefaultMaxBatchBytes.
		BodyLimit:             importLimit(app),
		StreamRequestBody:     true,
		ReadTimeout:           15 * time.Second,
		WriteTimeout:          30 * time.Second,
		IdleTimeout:           60 * time.Second,
		DisableStartupMessage: true,
		ProxyHeader:           fiber.HeaderXForwardedFor,
	})

	mw := middleware.New(app)
	fiberApp.Use(middleware.BodyGuard(config.DefaultMaxBatchBytes, "/v1/import"))

	fiberApp.Use(cors.New(cors.Config{
		AllowOrigins: app.Cfg.Server.CORSOrigins,
		AllowHeaders: "Origin, Content-Type, Authorization, X-Request-ID, X-Project-ID",
		AllowMethods: "GET, POST, PUT, PATCH, DELETE, OPTIONS",
	}))
	fiberApp.Use(mw.Recovery)
	fiberApp.Use(mw.RequestID)
	fiberApp.Use(mw.Logging)

	healthH := health.New(app)
	eventsH := events.New(app)
	metricsH := domainmetrics.New(app)
	usageH := usage.New(app)
	pricePlansH := priceplans.New(app)
	subsH := subscriptions.New(app)
	pricingH := pricing.New(app)
	apiKeysH := apikeys.New(app)
	customersH := customers.New(app)
	invoicesH := invoices.New(app)
	settingsH := settings.New(app)
	auditLogsH := auditlogs.New(app)
	entitlementsH := entitlements.New(app)
	projectsH := projects.New(app)
	webhooksH := webhooks.New(app)
	ingestH := ingest.New(app)
	manifestH := manifest.New(app)
	creditNotesH := creditnotes.New(app)
	exportH := portabilityapi.New(app)
	mcpServer := mcp.NewServer("abaxus", "1", mcp.Tools(app))
	einvoicingH := einvoicing.New(app)
	connectorsH := connectorsd.New(app)
	budgetsH, budgetsSvc := budgets.New(app)
	walletsH := wallets.New(app)
	decisionsH := decisions.New(app, budgetsSvc, wallets.NewService(app.DB))

	fiberApp.Get("/health", healthH.Live)
	fiberApp.Get("/health/ready", healthH.Ready)
	fiberApp.Get("/metrics", adaptor.HTTPHandler(promhttp.Handler()))
	fiberApp.Get("/customers/:id/logo", customersH.ServeLogo)

	v1 := fiberApp.Group("/v1", mw.Auth, middleware.ReadOnlyGuard)

	v1.Post("/events", eventsH.Ingest)
	v1.Post("/events/batch", eventsH.IngestBatch)
	v1.Post("/events/lines", connectorsH.Lines)
	v1.Post("/otlp/v1/metrics", connectorsH.OTLPMetrics)

	sec := v1.Group("", middleware.RequireSecret)

	sec.Get("/events", eventsH.List)
	sec.Get("/events/histogram", eventsH.Histogram)
	sec.Post("/events/backfill", eventsH.Backfill)

	sec.Post("/metrics", metricsH.Create)
	sec.Get("/metrics", metricsH.List)
	sec.Patch("/metrics/:key", metricsH.Update)
	sec.Delete("/metrics/:key", metricsH.Delete)

	sec.Get("/usage/summary", usageH.Summary)
	sec.Post("/usage/compute", usageH.Compute)
	sec.Post("/usage/verify", usageH.Verify)
	sec.Post("/usage/export", usageH.Export)

	sec.Post("/price-plans", pricePlansH.Create)
	sec.Get("/price-plans", pricePlansH.List)
	sec.Get("/price-plans/:id/versions", pricePlansH.GetVersions)

	sec.Post("/subscriptions", subsH.Create)
	sec.Get("/subscriptions", subsH.List)
	sec.Patch("/subscriptions/:id", subsH.Update)
	sec.Post("/subscriptions/:id/amendments", subsH.CreateAmendment)
	sec.Get("/subscriptions/:id/amendments", subsH.ListAmendments)
	sec.Delete("/subscriptions/:id/amendments/:amendment_id", subsH.CancelAmendment)

	sec.Get("/forecast/spend", pricingH.SpendForecast)
	sec.Post("/pricing/calculate", pricingH.Calculate)
	sec.Post("/pricing/preview", pricingH.Preview)

	sec.Post("/api-keys", apiKeysH.Create)
	sec.Get("/api-keys", apiKeysH.List)

	sec.Post("/customers", customersH.Create)
	sec.Get("/customers", customersH.List)
	sec.Get("/customers/:id", customersH.Get)
	sec.Patch("/customers/:id", customersH.Update)
	sec.Delete("/customers/:id", customersH.Delete)
	sec.Post("/customers/:id/payment-methods", customersH.UpsertPaymentMethod)
	sec.Post("/customers/:id/adyen-session", customersH.AdyenSession)
	sec.Post("/customers/:id/adyen-session/complete", customersH.AdyenSessionComplete)
	sec.Put("/customers/:id/logo", customersH.UploadLogo)
	sec.Delete("/customers/:id/logo", customersH.DeleteLogo)

	sec.Post("/invoices", invoicesH.Create)
	sec.Post("/invoices/bulk", invoicesH.BulkCreate)
	sec.Get("/invoices", invoicesH.List)
	sec.Get("/invoices/:id", invoicesH.Get)
	sec.Get("/invoice-templates", einvoicingH.Templates)
	sec.Get("/invoices/:id/render", einvoicingH.Render)
	sec.Post("/invoices/:id/credit-notes", creditNotesH.Create)
	sec.Get("/invoices/:id/credit-notes", creditNotesH.List)
	sec.Get("/credit-notes/:id/render", einvoicingH.RenderCreditNote)
	sec.Get("/invoices/:id/events", invoicesH.ListEvents)
	sec.Post("/invoices/:id/send-email", invoicesH.SendEmail)
	sec.Post("/invoices/:id/email-viewed", invoicesH.MarkEmailViewed)
	sec.Post("/invoices/:id/charge", invoicesH.Charge)
	sec.Post("/invoices/:id/archive", invoicesH.Archive)

	sec.Get("/settings", settingsH.List)
	sec.Get("/settings/:section/:page", settingsH.Get)
	sec.Put("/settings/:section/:page", settingsH.Upsert)

	sec.Post("/connectors/files", connectorsH.CreateFile)
	sec.Get("/connectors/files", connectorsH.ListFile)
	sec.Delete("/connectors/files/:id", connectorsH.DeleteFile)
	sec.Post("/connectors/files/:id/run", connectorsH.RunFile)
	sec.Post("/connectors/sql", connectorsH.CreateSQL)
	sec.Get("/connectors/sql", connectorsH.ListSQL)
	sec.Delete("/connectors/sql/:id", connectorsH.DeleteSQL)
	sec.Post("/connectors/sql/:id/run", connectorsH.RunSQL)

	sec.Get("/export", exportH.Export)
	sec.Post("/import", exportH.Import)
	sec.Post("/mcp", mcpServer.Handle)
	sec.Get("/mcp", func(c *fiber.Ctx) error { return c.SendStatus(fiber.StatusMethodNotAllowed) })

	sec.Post("/budgets", budgetsH.Upsert)
	sec.Get("/budgets", budgetsH.List)
	sec.Get("/budgets/forecast", budgetsH.Forecast)
	sec.Delete("/budgets/:id", budgetsH.Delete)
	sec.Get("/wallets/:customer_id", walletsH.Get)
	sec.Post("/wallets/:customer_id/grant", walletsH.Grant)
	sec.Post("/wallets/:customer_id/debit", walletsH.Debit)
	sec.Post("/decisions/check", decisionsH.Check)

	sec.Post("/manifest/apply", manifestH.Apply)
	sec.Get("/manifest", manifestH.Export)

	sec.Get("/ingest/status", ingestH.Status)
	sec.Get("/ingest/anomalies", ingestH.Anomalies)
	sec.Get("/ingest/quarantine", ingestH.Quarantine)

	sec.Get("/audit-logs", auditLogsH.List)
	sec.Get("/audit-logs/export", auditLogsH.Export)
	sec.Get("/audit-logs/verify", auditLogsH.Verify)
	sec.Get("/audit-logs/entities/:entity_type/:entity_id", auditLogsH.Trail)

	sec.Get("/entitlements", entitlementsH.Resolve)
	sec.Get("/entitlements/check", entitlementsH.Check)
	sec.Get("/price-plans/:id/versions/:version/entitlements", pricePlansH.GetEntitlements)
	sec.Post("/price-plans/:id/deprecate", pricePlansH.Deprecate)

	sec.Post("/projects", projectsH.Create)
	sec.Get("/projects", projectsH.List)
	sec.Get("/projects/:id", projectsH.Get)
	sec.Patch("/projects/:id", projectsH.Patch)
	sec.Delete("/projects/:id", projectsH.Archive)

	sec.Post("/webhooks/subscriptions", webhooksH.Create)
	sec.Get("/webhooks/subscriptions", webhooksH.List)
	sec.Delete("/webhooks/subscriptions/:id", webhooksH.Delete)
	sec.Get("/webhooks/subscriptions/:id/deliveries", webhooksH.ListDeliveries)

	return fiberApp
}

// importLimit is the largest request body the server accepts anywhere (only
// POST /v1/import may use more than DefaultMaxBatchBytes).
func importLimit(app *container.App) int {
	mb := app.Cfg.Server.MaxImportMB
	if mb <= 0 {
		mb = config.DefaultMaxImportMB
	}
	if n := mb * 1024 * 1024; n > config.DefaultMaxBatchBytes {
		return n
	}
	return config.DefaultMaxBatchBytes
}
