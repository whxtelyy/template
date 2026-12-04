package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPositionScanBatchSize(t *testing.T) {
	for _, tc := range []struct {
		value string
		valid bool
	}{
		{"17", true},
		{"100", true},
		{"", false},
		{"0", false},
		{"-1", false},
		{"abc", false},
		{"2147483648", false},
	} {
		t.Run(tc.value, func(t *testing.T) {
			for name, value := range map[string]string{
				"POSITION_CHECK_INTERVAL": "30s", "POSITION_STALE_AFTER": "60s",
				"PUSH_REQUEST_TIMEOUT": "1s", "POSITION_WORKERS": "4",
				"POSITION_QUEUE_SIZE": "100", "PUSH_HTTP_URL": "http://push.test",
				"POSITION_SCAN_BATCH_SIZE": tc.value,
				"POSITION_BATCH_SIZE":      "999", // unofficial name must have no effect.
			} {
				t.Setenv(name, value)
			}
			cfg, err := loadPositions()
			if tc.valid {
				require.NoError(t, err)
				require.NotEqual(t, 999, cfg.BatchSize)
				if tc.value == "17" {
					require.Equal(t, 17, cfg.BatchSize)
				} else {
					require.Equal(t, 100, cfg.BatchSize)
				}
			} else {
				require.ErrorContains(t, err, "POSITION_SCAN_BATCH_SIZE")
			}
		})
	}
}
