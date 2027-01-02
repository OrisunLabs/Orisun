package admin_common

import (
	"context"
	"github.com/OrisunLabs/Orisun/orisun"
)

type IndexField = orisun.BoundaryIndexField
type IndexCondition = orisun.BoundaryIndexCondition

const CombinatorAND = orisun.IndexCombinatorAND
const CombinatorOR = orisun.IndexCombinatorOR

type DB interface {
	GetProjectorLastPosition(ctx context.Context, projectorName string) (*orisun.Position, error)
	GetEventsCount(ctx context.Context, boundary string) (int, error)
	// AdvanceEventCount counts the event at position and moves the projector's
	// checkpoint to it as one atomic change. An event at or before the checkpoint
	// has already been counted: it changes nothing and reports false.
	AdvanceEventCount(ctx context.Context, boundary, projectorName string, position *orisun.Position) (count int, advanced bool, err error)
	orisun.BoundaryIndexManager
}
