package sqlite

import (
	"bytes"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
)

// preparedEventRow holds one event's column values. Everything here is computed
// before writer ownership; the writer only assigns positions and binds.
type preparedEventRow struct {
	eventType string
	metadata  string
	data      string
	err       error
	needsRule bool
	// ruleChange is set only for a readable rule event.
	ruleChange *rules.Change
}

func prepareEventRow(event eventstore.PreparedEvent) preparedEventRow {
	row := preparedEventRow{eventType: event.EventType, data: event.DataJSON, needsRule: event.NeedsRule}
	row.metadata, row.err = compactMetadata(event.MetadataJSON)
	if row.err == nil {
		row.err = rules.ValidateMetadata(row.metadata)
	}
	if row.err == nil {
		row.err = eventdata.ValidateObject(event.DataJSON)
	}
	if row.err == nil {
		row.ruleChange, row.err = ruleChangeOf(event.EventType, event.DataJSON)
	}
	return row
}

func prepareEventRows(events eventstore.PreparedEventBatch) []preparedEventRow {
	prepared := make([]preparedEventRow, len(events))
	for i, event := range events {
		prepared[i] = prepareEventRow(event)
	}
	return prepared
}

// compactMetadata stores the same minified JSON that reads always returned.
func compactMetadata(metadata string) (string, error) {
	switch metadata {
	case "":
		return "null", nil
	case "{}":
		return metadata, nil
	}
	var compact bytes.Buffer
	compact.Grow(len(metadata))
	if err := json.Compact(&compact, []byte(metadata)); err != nil {
		return "", err
	}
	return compact.String(), nil
}
