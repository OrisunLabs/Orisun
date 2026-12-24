package main

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

// Each binary must refuse the other topology's settings before it touches
// storage, and name the binary to run instead.
func TestBinariesRefuseTheWrongTopology(t *testing.T) {
	dir := t.TempDir()
	for _, test := range []struct{ binary, backend, setting, instead string }{
		{"orisun-pg", "postgres", "ORISUN_NATS_CLUSTER_ENABLED=true", "orisun-pg-cluster"},
		{"orisun-pg", "postgres", "ORISUN_NATS_URL=nats://localhost:1", "orisun-pg-cluster"},
		{"orisun-sqlite", "sqlite", "ORISUN_NATS_URL=nats://localhost:1", "orisun-pg-cluster"},
		{"orisun-pg-cluster", "postgres", "ORISUN_NATS_CLUSTER_ENABLED=false", "run orisun-pg for a single node"},
	} {
		t.Run(test.binary+" "+test.setting, func(t *testing.T) {
			binary := filepath.Join(dir, test.binary)
			if _, err := os.Stat(binary); err != nil {
				output, err := exec.Command("go", "build", "-o", binary, "./"+test.binary).CombinedOutput()
				require.NoError(t, err, string(output))
			}
			command := exec.CommandContext(t.Context(), binary)
			command.Dir = dir
			command.Env = append(os.Environ(), "ORISUN_BACKEND="+test.backend, test.setting)
			output, err := command.CombinedOutput()
			require.Error(t, err)
			require.Contains(t, string(output), test.instead)
		})
	}
}
