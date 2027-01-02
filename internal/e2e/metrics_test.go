package e2e

import (
	"testing"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

func TestHostApplicationCollectsWriteMetrics(t *testing.T) {
	reader := sdkmetric.NewManualReader()
	previous := otel.GetMeterProvider()
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))
	t.Cleanup(func() { otel.SetMeterProvider(previous) })

	store := sqliteDeployment(t).startWith(t, "orders")
	require.NoError(t, store.EnableOpenTelemetryMetrics())
	_, err := store.SaveEventsV2(t.Context(), []orisun.EventWithMapTags{
		event("OrderPlaced", map[string]any{"orderId": "o-1"}),
	}, "orders", nil)
	require.NoError(t, err)

	var collected metricdata.ResourceMetrics
	require.NoError(t, reader.Collect(t.Context(), &collected))
	var names []string
	for _, scope := range collected.ScopeMetrics {
		for _, metric := range scope.Metrics {
			names = append(names, metric.Name)
		}
	}
	require.Contains(t, names, "orisun.eventstore.commits")
}
