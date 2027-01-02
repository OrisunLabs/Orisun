package logging

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEachLoggerKeepsItsOwnLevel(t *testing.T) {
	var wait sync.WaitGroup
	for range 8 {
		for level, debug := range map[string]bool{"debug": true, "error": false} {
			wait.Go(func() {
				logger, err := ZapLogger(level)
				if err != nil || logger.IsDebugEnabled() != debug {
					t.Errorf("level %s: debug enabled is not %v (error: %v)", level, debug, err)
				}
			})
		}
	}
	wait.Wait()

	_, err := ZapLogger("loud")
	require.Error(t, err)
}
