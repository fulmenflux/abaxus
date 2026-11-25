package connectors

import (
	"strings"

	"github.com/gofiber/fiber/v2"
	colmetrics "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

// protoToJSON decodes an OTLP protobuf metrics export and re-encodes it with
// the OTLP JSON mapping (enums as numbers), so protobuf and JSON exports go
// through one parser.
func protoToJSON(b []byte) ([]byte, error) {
	var req colmetrics.ExportMetricsServiceRequest
	if err := proto.Unmarshal(b, &req); err != nil {
		return nil, err
	}
	return protojson.MarshalOptions{UseEnumNumbers: true}.Marshal(&req)
}

// otlpProtoResponse answers a protobuf export with an ExportMetricsServiceResponse.
// Rejected points are reported in partial_success; they are not retried.
func otlpProtoResponse(c *fiber.Ctx, s Summary) error {
	resp := &colmetrics.ExportMetricsServiceResponse{}
	if bad := int64(s.Rejected + s.Conflicts); bad > 0 {
		resp.PartialSuccess = &colmetrics.ExportMetricsPartialSuccess{
			RejectedDataPoints: bad,
			ErrorMessage:       strings.Join(s.Errors, "; "),
		}
	}
	out, err := proto.Marshal(resp)
	if err != nil {
		return err
	}
	c.Set(fiber.HeaderContentType, "application/x-protobuf")
	return c.Status(fiber.StatusOK).Send(out)
}
