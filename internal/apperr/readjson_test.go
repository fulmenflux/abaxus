package apperr

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/gofiber/fiber/v2"
)

// Bodies around the ingest types: accepted shapes, the corners where JSON
// decoders tend to differ, and invalid input.
var readJSONCorpus = []string{
	`{"events":[{"id":"e1","source":"svc","type":"api_calls","subject":"c1","time":"2026-12-20T10:00:00Z","data":{"subscription_id":"s","value":3,"properties":{"region":"eu"}}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":"3.50"}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":1e3}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":-0.000000000000000000001}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":123456789012345678901234567890}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":null}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":true}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":1,"properties":null}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":{"value":1,"properties":[1,{"a":[true,null]}]}}]}`,
	`{"events":[{"ID":"upper","TYPE":"t","Subject":"c","data":{"Value":1}}]}`,
	`{"events":[{"id":"first","id":"second","type":"t","subject":"c","data":{"value":1}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","unknown":{"x":[1,2]},"data":{"value":1}}]}`,
	`{"events":[{"id":"\u00e9\ud83d\ude00\n\"\\","type":"t","subject":"c","data":{"value":1}}]}`,
	"{\"events\":[{\"id\":\"bad\xff\xfeutf8\",\"type\":\"t\",\"subject\":\"c\",\"data\":{\"value\":1}}]}",
	`{"events":[{"id":"\ud800","type":"t","subject":"c","data":{"value":1}}]}`,
	`{"events":[{"id":1,"type":"t","subject":"c","data":{"value":1}}]}`,
	`{"events":[{"id":"e1","type":"t","subject":"c","data":"x"}]}`,
	`{"events":{}}`,
	`{"events":null}`,
	`{"events":[]}`,
	`{}`,
	`[]`,
	`null`,
	``,
	` `,
	`{"events":[]} trailing`,
	`{"events":[]}{}`,
	`{"events":[{"id":"e1",}]}`,
	`{"events":[{"id":"e1"`,
	`{"events":[{"id":'e1'}]}`,
	`{"id":"single","type":"t","subject":"c","data":{"value":2}}`,
	"\t\n{\"events\" : [ ] }\r\n",
}

// sameJSON compares two decoded values by their encoding/json form, which is
// what the rest of the service sees (decimal values compare by value).
func sameJSON(t *testing.T, a, b any) bool {
	t.Helper()
	ja, err1 := json.Marshal(a)
	jb, err2 := json.Marshal(b)
	if err1 != nil || err2 != nil {
		t.Fatalf("marshal: %v %v", err1, err2)
	}
	return bytes.Equal(ja, jb)
}

func checkDecoders[T any](t *testing.T, body []byte) {
	t.Helper()
	var std, fast T
	stdErr := json.Unmarshal(body, &std)
	fastErr := decodeFast(body, &fast)
	switch {
	case stdErr != nil && fastErr == nil:
		t.Fatalf("fast path accepts what encoding/json rejects (%v): %q", stdErr, body)
	case stdErr == nil && fastErr == nil && !sameJSON(t, std, fast):
		a, _ := json.Marshal(std)
		b, _ := json.Marshal(fast)
		t.Fatalf("decoders differ on %q:\nencoding/json %s\nfast path     %s", body, a, b)
	}
	// stdErr == nil && fastErr != nil is allowed: ReadJSONFast falls back.
}

func FuzzReadJSONFast(f *testing.F) {
	for _, s := range readJSONCorpus {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		checkDecoders[domain.BatchEventInput](t, body)
		checkDecoders[domain.EventInput](t, body)
	})
}

// ReadJSONFast answers exactly as ReadJSON does: same status, same body, same
// decoded value, for every corpus entry.
func TestReadJSONFastAnswersLikeReadJSON(t *testing.T) {
	app := fiber.New()
	app.Post("/std", func(c *fiber.Ctx) error {
		var b domain.BatchEventInput
		if !ReadJSON(c, &b) {
			return nil
		}
		return c.JSON(b)
	})
	app.Post("/fast", func(c *fiber.Ctx) error {
		var b domain.BatchEventInput
		if !ReadJSONFast(c, &b) {
			return nil
		}
		return c.JSON(b)
	})
	call := func(path, body string) (int, string) {
		resp, err := app.Test(httptest.NewRequest("POST", path, strings.NewReader(body)), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(b)
	}
	for _, body := range readJSONCorpus {
		sc1, b1 := call("/std", body)
		sc2, b2 := call("/fast", body)
		if sc1 != sc2 || b1 != b2 {
			t.Errorf("body %q:\nReadJSON     %d %s\nReadJSONFast %d %s", body, sc1, b1, sc2, b2)
		}
	}
}
