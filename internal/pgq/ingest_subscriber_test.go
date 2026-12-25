package pgq

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/domains/events"
	"github.com/abaxus/abaxus-api/internal/queue"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// batchSvc answers IngestBatch from a script keyed by event id: the code of
// the error to return on each successive attempt ("" means accepted).
type batchSvc struct {
	events.EventService // unused methods panic

	script map[string][]string
	calls  [][]string // event ids per IngestBatch call
}

func (s *batchSvc) IngestBatch(_ context.Context, in []domain.EventInput) ([]domain.BatchItemResult, error) {
	ids := make([]string, len(in))
	out := make([]domain.BatchItemResult, len(in))
	for k, e := range in {
		ids[k] = e.ID
		code := ""
		if steps := s.script[e.ID]; len(steps) > 0 {
			code, s.script[e.ID] = steps[0], steps[1:]
		}
		out[k] = domain.BatchItemResult{Index: k, Status: 202, EventID: e.ID}
		if code != "" {
			out[k] = domain.BatchItemResult{Index: k, Status: 400, Error: &domain.APIError{Code: code}}
		}
	}
	s.calls = append(s.calls, ids)
	return out, nil
}

func msg(id string) queue.IngestMessage {
	b, _ := json.Marshal(domain.EventInput{ID: id, Type: "t", Subject: "c"})
	return queue.IngestMessage{ID: "0:" + id, Payload: b}
}

func TestIngestSubscriberHandlesBatches(t *testing.T) {
	svc := &batchSvc{script: map[string][]string{
		"valid-later": {"INTERNAL_ERROR", ""},                                                   // transient once
		"bad":         {"VALIDATION_ERROR"},                                                     // permanent
		"stuck":       {"INTERNAL_ERROR", "INTERNAL_ERROR", "INTERNAL_ERROR", "INTERNAL_ERROR"}, // fails all 4 attempts
	}}
	w := &IngestSubscriberWorker{svc: svc, log: zerolog.Nop()}

	msgs := []queue.IngestMessage{msg("a"), {ID: "0:junk", Payload: []byte("{not json")}, msg("valid-later"), msg("bad"), msg("stuck"), msg("b")}
	errs := w.handle(context.Background(), msgs)

	require.Len(t, errs, len(msgs))
	require.NoError(t, errs[0])
	require.Error(t, errs[1], "invalid JSON goes to the DLQ")
	require.NoError(t, errs[2], "accepted on retry")
	require.Error(t, errs[3], "validation error goes to the DLQ")
	require.Error(t, errs[4], "retries exhausted: DLQ")
	require.NoError(t, errs[5])

	require.Equal(t, [][]string{
		{"a", "valid-later", "bad", "stuck", "b"}, // one call for the batch, in topic order
		{"valid-later", "stuck"},                  // only the transient failures again
		{"stuck"},
		{"stuck"}, // ingestMaxRetries+1 = 4 attempts in all
	}, svc.calls)
}
