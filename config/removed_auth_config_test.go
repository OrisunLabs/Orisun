package config

import (
	"strings"
	"testing"

	"github.com/spf13/viper"
)

func TestLoadConfigRejectsRemovedAuthSettings(t *testing.T) {
	for _, name := range []string{"ORISUN_ADMIN_USERNAME", "ORISUN_ADMIN_PASSWORD", "ORISUN_AUTH_SESSION_TTL"} {
		t.Run(name, func(t *testing.T) {
			viper.Reset()
			t.Cleanup(viper.Reset)
			t.Setenv(name, "1h")

			if _, err := LoadConfig(); err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("LoadConfig() error = %v, want an error naming %s", err, name)
			}
		})
	}
}
