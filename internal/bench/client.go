package bench

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"time"
)

// Client posts pre-encoded payloads to an ABAXUS API with a tuned keep-alive
// transport. Payload encoding happens before the clock starts so the
// generator does not measure its own JSON cost.
type Client struct {
	BaseURL string
	Key     string
	HTTP    *http.Client
	// Retry makes Post behave like a real producer: a request that failed to
	// connect or got a 5xx is sent again, unchanged, until it is acknowledged.
	// Failure drills use it; throughput runs leave it off so errors show.
	Retry bool
}

// NewClient returns a Client sized for the given concurrency.
func NewClient(baseURL, key string, concurrency int) *Client {
	tr := &http.Transport{
		MaxIdleConns:        concurrency * 2,
		MaxIdleConnsPerHost: concurrency * 2,
		MaxConnsPerHost:     concurrency * 2,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	}
	return &Client{BaseURL: baseURL, Key: key, HTTP: &http.Client{Transport: tr, Timeout: 60 * time.Second}}
}

// Post sends body and returns the status code and latency. The response body
// is drained so the connection is reused.
func (c *Client) Post(ctx context.Context, path string, body []byte) (int, time.Duration, error) {
	if !c.Retry {
		return c.post(ctx, path, body)
	}
	start := time.Now()
	for attempt := 0; ; attempt++ {
		code, _, err := c.post(ctx, path, body)
		if err == nil && code < 500 {
			return code, time.Since(start), nil
		}
		if ctx.Err() != nil {
			return code, time.Since(start), ctx.Err()
		}
		time.Sleep(min(100*time.Millisecond<<min(attempt, 5), 2*time.Second))
	}
}

func (c *Client) post(ctx context.Context, path string, body []byte) (int, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Key)
	start := time.Now()
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return 0, time.Since(start), err
	}
	defer func() { _ = resp.Body.Close() }()
	_, _ = io.Copy(io.Discard, resp.Body)
	return resp.StatusCode, time.Since(start), nil
}

// WaitReady polls /health/ready until the API answers or ctx ends.
func (c *Client) WaitReady(ctx context.Context) error {
	for {
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, c.BaseURL+"/health/ready", nil)
		resp, err := c.HTTP.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				return nil
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("api not ready: %w", ctx.Err())
		case <-time.After(500 * time.Millisecond):
		}
	}
}
