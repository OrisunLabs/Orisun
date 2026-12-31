package orisun

import "context"

type BoundaryIndexField struct {
	JsonKey   string
	ValueType string
}

type BoundaryIndexCondition struct {
	Key      string
	Operator string
	Value    string
}

const (
	IndexCombinatorAND = "AND"
	IndexCombinatorOR  = "OR"

	BoundaryIndexStateBuilding = "building"
	BoundaryIndexStateReady    = "ready"
	BoundaryIndexStateFailed   = "failed"
	BoundaryIndexStateDropping = "dropping"
)

type BoundaryIndex struct {
	Name       string
	Fields     []BoundaryIndexField
	Conditions []BoundaryIndexCondition
	Combinator string
	State      string
}

// ReadsRemovedEventID reports whether an index definition reads __eventId,
// which v0.16.0 removed from the envelope. Storage upgrades refuse such
// indexes instead of rebuilding them over a key no event carries.
func (index BoundaryIndex) ReadsRemovedEventID() bool {
	for _, field := range index.Fields {
		if field.JsonKey == "__eventId" {
			return true
		}
	}
	for _, condition := range index.Conditions {
		if condition.Key == "__eventId" {
			return true
		}
	}
	return false
}

type BoundaryIndexManager interface {
	CreateBoundaryIndex(ctx context.Context, boundary, name string, fields []BoundaryIndexField, conditions []BoundaryIndexCondition, combinator string) error
	DropBoundaryIndex(ctx context.Context, boundary, name string) error
	ListBoundaryIndexes(ctx context.Context, boundary string) ([]BoundaryIndex, error)
	GetBoundaryIndex(ctx context.Context, boundary, name string) (*BoundaryIndex, error)
}
