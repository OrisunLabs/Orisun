package orisun

import "context"

// StorageClaim is a storage backend's right to be used by this process. A
// backend that other processes can reach holds one for as long as it runs;
// a backend that no other process can reach has none.
type StorageClaim interface {
	// Held returns a context that ends when the claim is lost, or an error
	// while it is not held.
	Held() (context.Context, error)
	// Close gives up the claim and returns once it is released.
	Close()
}

// RequireClaim returns a coordinator whose leases last only while claim is held.
// Coordinators cannot see processes outside their own reach, so a lease means
// nothing once another process may be using the same storage. A nil claim
// returns the coordinator unchanged.
func RequireClaim(coordinator Coordinator, claim StorageClaim) Coordinator {
	if claim == nil {
		return coordinator
	}
	return &claimedCoordinator{Coordinator: coordinator, claim: claim}
}

type claimedCoordinator struct {
	Coordinator
	claim StorageClaim
}

func (c *claimedCoordinator) AcquireLock(ctx context.Context, lockName string) (LockLease, error) {
	held, err := c.claim.Held()
	if err != nil {
		return nil, err
	}
	leaseCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(held, cancel)
	lease, err := c.Coordinator.AcquireLock(leaseCtx, lockName)
	if err != nil {
		stop()
		cancel()
		return nil, err
	}
	return &claimedLease{LockLease: lease, end: func() { stop(); cancel() }}, nil
}

type claimedLease struct {
	LockLease
	end func()
}

func (l *claimedLease) Release() {
	l.LockLease.Release()
	l.end()
}
