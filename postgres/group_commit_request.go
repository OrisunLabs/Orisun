package postgres

import (
	"errors"
	"slices"

	"github.com/OrisunLabs/Orisun/internal/eventdata"
	"github.com/OrisunLabs/Orisun/internal/statuscode"
	eventstore "github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
)

// preparedPostgresSave owns its serialized input and compiled CCC checks. No
// caller-owned slices or criteria survive preparation, and the writer never
// validates, encodes, or compiles an individual request. Positions and CCC
// decisions remain database-owned.
type preparedPostgresSave struct {
	payload    postgresBatchPayload
	checks     []compiledCheck
	eventCount int
	// events is kept for rules, which are bound per flush because any node may
	// change them while a request is queued.
	events       eventstore.PreparedEventBatch
	changesRules bool
}

func (s *PostgresSaveEvents) prepareSave(events eventstore.PreparedEventBatch, consistency []eventstore.ConsistencyCheck) (preparedPostgresSave, error) {
	if err := validatePostgresSaveInput(events, consistency); err != nil {
		return preparedPostgresSave{}, s.mapSaveError(err)
	}
	checks, err := eventstore.MarshalConsistency(consistency)
	if err != nil {
		return preparedPostgresSave{}, statuscode.Errorf(statuscode.Internal, "failed to marshal consistency condition: %v", err)
	}
	encoded, err := events.MarshalJSON()
	if err != nil {
		return preparedPostgresSave{}, statuscode.Errorf(statuscode.Internal, "failed to marshal events: %v", err)
	}
	compiled, err := compileConsistencyChecks(consistency)
	if err != nil {
		return preparedPostgresSave{}, statuscode.Errorf(statuscode.InvalidArgument, "invalid consistency query: %v", err)
	}
	return preparedPostgresSave{
		payload:      postgresBatchPayload{Consistency: checks, Events: encoded},
		checks:       compiled,
		eventCount:   len(events),
		events:       slices.Clone(events),
		changesRules: slices.ContainsFunc(events, func(event eventstore.PreparedEvent) bool { return rules.IsDefinition(event.EventType) }),
	}, nil
}

// Validate backend-facing requests before sharing a transaction. A malformed
// request must never abort valid neighbors or advance their criterion state.
func validatePostgresSaveInput(events eventstore.PreparedEventBatch, consistency []eventstore.ConsistencyCheck) error {
	if len(events) == 0 {
		return errors.New("events cannot be empty")
	}
	for _, event := range events {
		if event.EventType == "" {
			return errors.New("event_type cannot be empty")
		}
		// Storage owns top-level __* keys; data persists application fields only.
		if err := eventdata.ValidateObject(event.DataJSON); err != nil {
			return err
		}
		if json.Valid([]byte(event.MetadataJSON)) { // invalid metadata fails when encoded
			if err := rules.ValidateMetadata(event.MetadataJSON); err != nil {
				return err
			}
		}
		if rules.IsDefinition(event.EventType) {
			if _, err := rules.ParseChange(event.EventType, event.DataJSON); err != nil {
				return statuscode.New(statuscode.InvalidArgument, err.Error())
			}
		}
	}
	for _, check := range consistency {
		if err := eventstore.ValidateReadCriteria(check.Criteria); err != nil {
			return err
		}
		if len(check.Criteria) == 0 {
			return errors.New("consistency query has no criteria")
		}
		for _, criterion := range check.Criteria {
			if len(criterion.Tags) == 0 {
				return errors.New("consistency criterion has no tags")
			}
		}
	}
	return nil
}
