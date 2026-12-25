package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestValidateRecordFormat(t *testing.T) {
	for _, tc := range []struct {
		format string
		ok     bool
	}{
		{"", true},
		{"json", true},
		{"binary", true},
		{"JSON", false},
		{"protobuf", false},
	} {
		t.Run(tc.format, func(t *testing.T) {
			cfg := &Config{}
			cfg.Database.URL = "postgres://x"
			cfg.Security.MasterKey = "m"
			cfg.Security.EncryptionKey = "e"
			cfg.Events.Pipeline.RecordFormat = tc.format
			err := validate(cfg)
			if tc.ok {
				require.NoError(t, err)
				return
			}
			require.ErrorContains(t, err, "PIPELINE_RECORD_FORMAT")
		})
	}
}
