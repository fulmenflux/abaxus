package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/abaxus/abaxus-api/internal/container"
	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/budgets"
	"github.com/abaxus/abaxus-api/internal/domains/decisions"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/domains/ingest"
	"github.com/abaxus/abaxus-api/internal/domains/manifest"
	"github.com/abaxus/abaxus-api/internal/domains/pricing"
	"github.com/abaxus/abaxus-api/internal/domains/wallets"
	"github.com/abaxus/abaxus-api/internal/einvoice"
	"github.com/shopspring/decimal"
)

func obj(required []string, props map[string]any) map[string]any {
	return map[string]any{"type": "object", "properties": props, "required": required, "additionalProperties": false}
}

func str(desc string) map[string]any { return map[string]any{"type": "string", "description": desc} }

func decode(args json.RawMessage, into any) error {
	dec := json.NewDecoder(strings.NewReader(string(args)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return fmt.Errorf("bad arguments: %w", err)
	}
	return nil
}

// Tools builds the tool set from the application's services.
func Tools(app *container.App) []Tool {
	mstore := manifest.NewStore(app.DB)
	evSvc := events.NewService(app)
	ingestH := ingest.New(app)
	bud := budgets.NewService(app.DB, app.Webhooks, app.Log)
	wal := wallets.NewService(app.DB)

	return []Tool{
		{
			Name: "export_manifest", ReadOnly: true,
			Description: "Show the project's metrics and price plans as a YAML manifest. Start here before changing anything.",
			Schema:      obj(nil, map[string]any{}),
			Run: func(ctx context.Context, _ json.RawMessage) (any, error) {
				m, err := manifest.Export(ctx, mstore)
				if err != nil {
					return nil, err
				}
				y, err := manifest.YAML(m)
				return string(y), err
			},
		},
		{
			Name: "apply_manifest",
			Description: "Create or update metrics and price plans from a YAML manifest. Call with dry_run=true first and show the user the plan. " +
				"Nothing is changed on a dry run or if any resource is invalid or in conflict. Plans are versioned, never edited.",
			Schema: obj([]string{"manifest"}, map[string]any{
				"manifest": str("The manifest, YAML or JSON, with apiVersion: abaxus/v1"),
				"dry_run":  map[string]any{"type": "boolean", "description": "Only report what would change. Default false."},
			}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var in struct {
					Manifest string `json:"manifest"`
					DryRun   bool   `json:"dry_run"`
				}
				if err := decode(args, &in); err != nil {
					return nil, err
				}
				m, err := manifest.Parse([]byte(in.Manifest))
				if err != nil {
					return nil, err
				}
				rep, steps, err := manifest.Plan(ctx, mstore, m)
				if err != nil {
					return nil, err
				}
				rep.DryRun = in.DryRun
				if in.DryRun || !rep.OK() {
					return rep, nil
				}
				return manifest.Apply(ctx, rep, steps)
			},
		},
		{
			Name:        "ingest_event",
			Description: "Send one usage event. The same source and id twice counts once. A reused id with different content is a conflict and is not counted.",
			Schema: obj([]string{"id", "metric", "customer_id"}, map[string]any{
				"id":              str("Stable id for this event. Reuse it when retrying."),
				"metric":          str("Metric key, as in export_manifest."),
				"customer_id":     str("The customer the usage belongs to."),
				"value":           str("Decimal quantity, default 1."),
				"time":            str("RFC 3339 time, default now."),
				"source":          str("Which system sent it. Default 'default'."),
				"subscription_id": str("The subscription to bill this usage to. Needed for the usage to appear on that subscription's invoice."),
			}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				// Models often send numbers where text is documented, so accept both.
				raw := map[string]any{}
				if err := decode(args, &raw); err != nil {
					return nil, err
				}
				for k := range raw {
					switch k {
					case "id", "metric", "customer_id", "value", "time", "source", "subscription_id":
					default:
						return nil, fmt.Errorf("bad arguments: unknown field %q", k)
					}
				}
				text := func(k string) string {
					if v, ok := raw[k]; ok && v != nil {
						return fmt.Sprint(v)
					}
					return ""
				}
				in := struct{ ID, Metric, CustomerID, Value, Time, Source string }{
					text("id"), text("metric"), text("customer_id"), text("value"), text("time"), text("source"),
				}
				value := decimal.NewFromInt(1)
				if in.Value != "" {
					v, err := decimal.NewFromString(in.Value)
					if err != nil {
						return nil, errors.New("value must be a number")
					}
					value = v
				}
				ev := domain.EventInput{ID: in.ID, Source: in.Source, Type: in.Metric, Subject: in.CustomerID, Time: in.Time}
				ev.Data.Value = value
				ev.Data.SubscriptionID = text("subscription_id")
				id, status, err := evSvc.Ingest(ctx, ev)
				if err != nil {
					return nil, err
				}
				return map[string]any{"event_id": id, "status": status}, nil
			},
		},
		{
			Name: "ingestion_status", ReadOnly: true,
			Description: "Is usage arriving and being counted? Shows stored, quarantined and conflicting events and the queue, for the last N hours.",
			Schema:      obj(nil, map[string]any{"hours": map[string]any{"type": "integer", "description": "Window in hours, default 24."}}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var in struct {
					Hours int `json:"hours"`
				}
				if err := decode(args, &in); err != nil {
					return nil, err
				}
				return ingestH.Snapshot(ctx, in.Hours)
			},
		},
		{
			Name:        "set_budget",
			Description: "Set a monthly usage budget for a customer and metric. Alerts fire at the thresholds (default 50, 80, 100 percent). A hard cap makes check_decision deny past the limit.",
			Schema: obj([]string{"customer_id", "metric", "limit"}, map[string]any{
				"customer_id": str("Customer id."), "metric": str("Metric key."), "limit": str("Monthly limit in the metric's unit, decimal string."),
				"hard_cap":   map[string]any{"type": "boolean"},
				"thresholds": map[string]any{"type": "array", "items": map[string]any{"type": "integer"}, "description": "Alert percentages."},
			}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var in struct {
					CustomerID string `json:"customer_id"`
					Metric     string `json:"metric"`
					Limit      string `json:"limit"`
					HardCap    bool   `json:"hard_cap"`
					Thresholds []int  `json:"thresholds"`
				}
				if err := decode(args, &in); err != nil {
					return nil, err
				}
				limit, err := decimal.NewFromString(in.Limit)
				if err != nil || !limit.IsPositive() {
					return nil, errors.New("limit must be a number greater than zero")
				}
				return bud.Upsert(ctx, budgets.Input{CustomerID: in.CustomerID, MetricKey: in.Metric, Limit: limit, Thresholds: in.Thresholds, HardCap: in.HardCap})
			},
		},
		{
			Name: "get_forecast", ReadOnly: true,
			Description: "Project this month's usage for a customer and metric to month end: sum and count are extended at the pace so far, other metrics hold their value.",
			Schema:      obj([]string{"customer_id", "metric"}, map[string]any{"customer_id": str("Customer id."), "metric": str("Metric key.")}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var in struct {
					CustomerID string `json:"customer_id"`
					Metric     string `json:"metric"`
				}
				if err := decode(args, &in); err != nil {
					return nil, err
				}
				return bud.Forecast(ctx, in.CustomerID, in.Metric)
			},
		},
		{
			Name: "get_spend_forecast", ReadOnly: true,
			Description: "What a subscription is on course to cost this month, priced with its own plan. Without VAT, discounts or credit.",
			Schema:      obj([]string{"subscription_id"}, map[string]any{"subscription_id": str("Subscription id.")}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var in struct {
					SubscriptionID string `json:"subscription_id"`
				}
				if err := decode(args, &in); err != nil {
					return nil, err
				}
				return pricing.ForecastSpend(ctx, app.DB, in.SubscriptionID, time.Now().UTC())
			},
		},
		{
			Name: "check_decision", ReadOnly: true,
			Description: "May this customer use this much more of a metric now? Looks at hard budget caps and prepaid wallet balance.",
			Schema: obj([]string{"customer_id", "metric"}, map[string]any{
				"customer_id": str("Customer id."), "metric": str("Metric key."), "quantity": str("Decimal quantity, default 1."),
			}),
			Run: func(ctx context.Context, args json.RawMessage) (any, error) {
				var in struct {
					CustomerID string `json:"customer_id"`
					Metric     string `json:"metric"`
					Quantity   string `json:"quantity"`
				}
				if err := decode(args, &in); err != nil {
					return nil, err
				}
				q := decimal.NewFromInt(1)
				if in.Quantity != "" {
					v, err := decimal.NewFromString(in.Quantity)
					if err != nil || v.IsNegative() {
						return nil, errors.New("quantity must be a number, zero or more")
					}
					q = v
				}
				return decisions.Decide(ctx, bud, wal, in.CustomerID, in.Metric, q)
			},
		},
		{
			Name: "list_invoice_formats", ReadOnly: true,
			Description: "List the invoice formats that can be rendered (Peppol BIS 3.0, XRechnung, printable copy) and the ones planned.",
			Schema:      obj(nil, map[string]any{}),
			Run:         func(context.Context, json.RawMessage) (any, error) { return einvoice.List(), nil },
		},
	}
}
