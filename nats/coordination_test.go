package nats

import (
	"testing"
	"time"

	"github.com/OrisunLabs/Orisun/internal/coordinationtest"
	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
)

func TestCoordinatorContract(t *testing.T) {
	coordinationtest.Run(t, func(t *testing.T) orisun.Coordinator {
		coordinator, err := StartCoordinator(t.Context(), testNatsConfig(t), time.Hour, testLogger{})
		require.NoError(t, err)
		t.Cleanup(coordinator.Close)
		return coordinator
	})
}
