package orisun

import (
	"context"
	"sync"
	"time"
)

// CommitNotifier tells this process's notification relays that a boundary may
// have new events. Backends call Notify after a commit, or after one whose
// outcome is unknown. Notifications coalesce, carry no progress, and are not
// durable; subscription idle watchdogs recover any that are lost.
type CommitNotifier struct {
	wakeDelay time.Duration
	mu        sync.Mutex
	signals   map[string]map[*commitSignal]struct{}
	timers    map[string]*time.Timer
}

// NewCommitNotifier returns a notifier that waits up to wakeDelay to coalesce
// notifications. Zero wakes relays immediately.
func NewCommitNotifier(wakeDelay time.Duration) *CommitNotifier {
	if wakeDelay < 0 {
		wakeDelay = 0
	}
	return &CommitNotifier{
		wakeDelay: wakeDelay,
		signals:   make(map[string]map[*commitSignal]struct{}),
		timers:    make(map[string]*time.Timer),
	}
}

func (n *CommitNotifier) Signal(boundary string) EventSignal {
	signal := &commitSignal{
		notifier: n,
		boundary: boundary,
		ch:       make(chan struct{}, 1),
	}
	n.mu.Lock()
	if n.signals[boundary] == nil {
		n.signals[boundary] = make(map[*commitSignal]struct{})
	}
	n.signals[boundary][signal] = struct{}{}
	n.mu.Unlock()
	return signal
}

func (n *CommitNotifier) Notify(boundary string) {
	if n == nil {
		return
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if len(n.signals[boundary]) == 0 {
		return
	}
	if n.wakeDelay > 0 {
		if n.timers[boundary] != nil {
			return
		}
		n.timers[boundary] = time.AfterFunc(n.wakeDelay, func() {
			n.mu.Lock()
			defer n.mu.Unlock()
			delete(n.timers, boundary)
			n.notifyLocked(boundary)
		})
		return
	}
	n.notifyLocked(boundary)
}

func (n *CommitNotifier) notifyLocked(boundary string) {
	for signal := range n.signals[boundary] {
		select {
		case signal.ch <- struct{}{}:
		default:
		}
	}
}

func (n *CommitNotifier) unregister(signal *commitSignal) {
	n.mu.Lock()
	defer n.mu.Unlock()
	signals := n.signals[signal.boundary]
	delete(signals, signal)
	if len(signals) == 0 {
		delete(n.signals, signal.boundary)
		if timer := n.timers[signal.boundary]; timer != nil {
			timer.Stop()
			delete(n.timers, signal.boundary)
		}
	}
}

type commitSignal struct {
	notifier *CommitNotifier
	boundary string
	ch       chan struct{}
	stopOnce sync.Once
}

func (s *commitSignal) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-s.ch:
		return nil
	}
}

func (s *commitSignal) Stop() {
	s.stopOnce.Do(func() {
		s.notifier.unregister(s)
	})
}
