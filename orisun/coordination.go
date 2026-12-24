package orisun

import "context"

// Coordinator connects the server processes that share a store. It carries no
// events and no delivery progress: storage remains the only source of both.
// Implementations decide how far coordination reaches, such as one process or a
// NATS cluster; nothing else in the server depends on that choice.
type Coordinator interface {
	LockProvider
	CommitHints
	AdminMessages
}

// CommitHints wakes subscriptions when a boundary may have new events.
type CommitHints interface {
	// PublishCommitHint wakes every watcher of boundary. Callers retry errors.
	PublishCommitHint(boundary string) error

	// WatchCommitHints calls wake until ctx ends, and returns only after wake
	// can no longer be called. It must call wake at least once after it starts
	// receiving hints, so that a commit made before then is not missed. It must
	// also call wake after a configured time without a hint. Hints can be lost
	// before they reach any transport: a backend that loses its connection
	// during a commit signals without knowing when that commit becomes visible.
	// Calls to wake may be coalesced or spurious; wake does not block.
	WatchCommitHints(ctx context.Context, boundary string, wake func())
}

// AdminMessages publishes transient notices, such as updated dashboard counts.
type AdminMessages interface {
	PublishAdminMessage(ctx context.Context, subject string, payload []byte) error
}
