// Package views builds the views that a boundary's events define, and reads
// them.
//
// Callers save $ViewDefined and $ViewRetired. The view then follows the log
// through its definition in package rules. A new definition is built beside the
// one that is being read, and replaces it once it has caught up. $ViewReady and
// $ViewFailed tell of it. They are for readers of the log: Orisun itself trusts
// only what is stored with the rows.
//
// The package also runs reactions, which save a request for each row of a view
// that is due. See Reaction in package rules.
package views

import (
	"context"
	"time"

	"github.com/OrisunLabs/Orisun/orisun"
	"github.com/OrisunLabs/Orisun/rules"
	"github.com/goccy/go-json"
)

// Build is the stored rows of one definition of a view.
type Build struct {
	ID   int64
	View string
	// Definition is the data of the $ViewDefined event, and Defined its position.
	Definition string
	Defined    orisun.Position
	// Through is the last event that the rows include.
	Through Mark
	// Serving is set for the build that readers see.
	Serving bool
	// Failure is why the build stopped for good.
	Failure string
}

// Mark is an event that a build includes. Its date tells whether the log still
// has that same event there: an older copy of the log may have been restored.
type Mark struct {
	orisun.Position
	Date string
}

// MarkOf is where a build stands after an event.
func MarkOf(event rules.FoundEvent) Mark {
	return Mark{Position: event.Position, Date: event.DateCreated}
}

// Storage keeps rows apart from events, so that views never hold up saves. All
// of it can be lost: builds start again from the log.
type Storage interface {
	Builds(ctx context.Context, boundary string) ([]Build, error)
	// Create starts an empty build.
	Create(ctx context.Context, boundary string, build Build, indexes [][]string) (Build, error)
	// Apply changes the rows as the events say, in one transaction with Through,
	// which becomes the last of them. Lookups see the log as it was before each
	// event. It returns a *rules.ViewError if an event can never be applied.
	Apply(ctx context.Context, boundary string, id int64, view *rules.View, events []rules.FoundEvent) error
	// Serve lets readers see a build, and removes the others of its view.
	Serve(ctx context.Context, boundary string, id int64) error
	Fail(ctx context.Context, boundary string, id int64, reason string) error
	Remove(ctx context.Context, boundary string, id int64) error
	// Read answers a plan from one snapshot. It returns a nil build if no build of
	// the view is being served.
	Read(ctx context.Context, boundary string, plan Plan) (*Result, error)
	// Now is the time that dates events. An event that is saved after the call
	// has no earlier date.
	Now(ctx context.Context) (time.Time, error)
	// MissingIndexes lists the indexes on events that lookups need.
	MissingIndexes(ctx context.Context, boundary string, needs []rules.IndexNeed) ([][]orisun.BoundaryIndexField, error)
}

// outcome is the data of $ViewReady and $ViewFailed.
type outcome struct {
	View       string          `json:"view"`
	Definition orisun.Position `json:"definition"`
	Reason     string          `json:"reason,omitempty"`
}

func (o outcome) event() (orisun.PreparedEvent, error) {
	eventType := orisun.ViewReadyEventType
	if o.Reason != "" {
		eventType = orisun.ViewFailedEventType
	}
	data, err := json.Marshal(o)
	return orisun.PreparedEvent{EventType: eventType, DataJSON: string(data), MetadataJSON: "{}"}, err
}

// definition is a stored $ViewDefined event.
type definition struct {
	view     string
	position orisun.Position
	data     string
}
