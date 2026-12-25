package events

import (
	"strings"

	"github.com/abaxus/abaxus-api/internal/domain"
)

// detachInputs gives the strings of decoded events their own memory.
//
// The ingest endpoints decode with goccy/go-json (apperr.ReadJSONFast), whose
// strings point into its copy of the request body. Some of them outlive the
// request: the metric type is a key of the policy and cap caches and a
// Prometheus label value. Each would keep the whole body, up to the request
// size limit, alive for as long as it is held. After detaching, an event's
// strings share one small buffer of their own: one allocation per event,
// where encoding/json made one per string.
func detachInputs(ins []domain.EventInput) {
	for i := range ins {
		detachInput(&ins[i])
	}
}

func detachInput(in *domain.EventInput) {
	fields := [...]*string{&in.ID, &in.Source, &in.SpecVersion, &in.Type, &in.Subject, &in.Time, &in.Data.SubscriptionID}
	n := 0
	for _, f := range fields {
		n += len(*f)
	}
	if n == 0 {
		return
	}
	var b strings.Builder
	b.Grow(n)
	for _, f := range fields {
		b.WriteString(*f)
	}
	all := b.String()
	off := 0
	for _, f := range fields {
		l := len(*f)
		*f = all[off : off+l]
		off += l
	}
}
