package test

import (
	"net/http"
	"net/http/httptest"
	"time"

	"github.com/abaxus/abaxus-api/internal/domain"
	"github.com/abaxus/abaxus-api/internal/server"
)

// API keys are resolved from an in-process cache (security.api_key_cache_seconds,
// audit R-01). A key deactivated in the database is refused at once when the
// cache is off, and within the time to live when it is on.
func (s *E2ESuite) TestAPIKeyDeactivationReachesEveryCacheSetting() {
	newKey := func() string {
		req := s.jsonReq(http.MethodPost, "/v1/api-keys", map[string]string{"name": "cache-test", "key_type": "secret"})
		req.Header.Set("X-Project-ID", "proj_default")
		var created domain.APIKeyCreateResponse
		s.Require().Equal(http.StatusCreated, s.do(req, &created))
		return created.RawKey
	}
	status := func(app interface {
		Test(*http.Request, ...int) (*http.Response, error)
	}, key string) int {
		req := httptest.NewRequest(http.MethodGet, "/v1/customers", nil)
		req.Header.Set("Authorization", "Bearer "+key)
		resp, err := app.Test(req, 10000)
		s.Require().NoError(err)
		_ = resp.Body.Close()
		return resp.StatusCode
	}
	deactivate := func(key string) {
		_, err := s.db.Exec(s.ctx, `UPDATE api_keys SET active = false WHERE key_hash = encode(sha256(convert_to($1, 'UTF8')), 'hex')`, key)
		s.Require().NoError(err)
	}

	s.Run("cache off: refused on the next request", func() {
		key := newKey()
		s.Require().Equal(http.StatusOK, status(s.app, key))
		deactivate(key)
		s.Require().Equal(http.StatusUnauthorized, status(s.app, key), "refused on the next request")
	})

	s.Run("cache on: refused within the time to live", func() {
		const ttl = 2 * time.Second
		cfg := *s.appContainer.Cfg
		cfg.Security.APIKeyCacheSeconds = int(ttl / time.Second)
		ac := *s.appContainer
		ac.Cfg = &cfg
		cached := server.Build(&ac)

		key := newKey()
		s.Require().Equal(http.StatusOK, status(cached, key))
		deactivate(key)
		deadline := time.Now().Add(ttl + time.Second)
		for status(cached, key) != http.StatusUnauthorized {
			s.Require().True(time.Now().Before(deadline), "deactivated key still accepted after the time to live")
			time.Sleep(100 * time.Millisecond)
		}
	})

	s.Run("cache on: an unknown key stays refused", func() {
		cfg := *s.appContainer.Cfg
		cfg.Security.APIKeyCacheSeconds = 5
		ac := *s.appContainer
		ac.Cfg = &cfg
		cached := server.Build(&ac)
		for range 3 {
			s.Require().Equal(http.StatusUnauthorized, status(cached, "mbp_sec_"+"f0"+"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcd"))
		}
	})
}
