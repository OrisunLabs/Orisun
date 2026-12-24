package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTopologyRequirementsAreMutuallyExclusive(t *testing.T) {
	for name, test := range map[string]struct {
		configure func(*AppConfig)
		clustered bool
	}{
		"defaults":      {func(*AppConfig) {}, false},
		"node settings": {func(c *AppConfig) { c.Nats.StoreDir, c.Nats.Port = "/data", 4224 }, false},
		"clustering":    {func(c *AppConfig) { c.Nats.Cluster.Enabled = true }, true},
		"external NATS": {func(c *AppConfig) { c.Nats.URL = "nats://nats:4222" }, true},
	} {
		t.Run(name, func(t *testing.T) {
			var cfg AppConfig
			test.configure(&cfg)
			single := cfg.RequireSingleNode("orisun-pg", "run orisun-pg-cluster")
			cluster := cfg.RequireCluster("orisun-pg-cluster", "run orisun-pg")
			if test.clustered {
				require.ErrorContains(t, single, "run orisun-pg-cluster")
				require.NoError(t, cluster)
			} else {
				require.NoError(t, single)
				require.ErrorContains(t, cluster, "run orisun-pg")
			}
		})
	}
}
