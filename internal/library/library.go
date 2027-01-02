// Package library serves Orisun to other languages as JSON calls. The C library
// in bindings/c only moves bytes in and out of it.
package library

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"runtime/debug"
	"sync"

	"github.com/OrisunLabs/Orisun/internal/statuscode"
	"github.com/goccy/go-json"
)

// Library owns every store that the host process has open.
type Library struct {
	mu     sync.Mutex
	nextID uint64
	stores map[uint64]*store
	owners map[uint64]*owner
}

// owner is a part of the host that can end without closing its stores, such as a
// worker thread. Ended owners are remembered, because a request to open a store may
// still be on its way.
type owner struct {
	running context.Context // Ends with the owner, and with it any attempt to open a store.
	end     context.CancelFunc
	opening sync.WaitGroup
	stores  []uint64
}

func New() *Library {
	return &Library{stores: make(map[uint64]*store), owners: make(map[uint64]*owner)}
}

var errClosed = statuscode.New(statuscode.Unavailable, "the store is closed")

type request struct {
	Store  uint64          `json:"store"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type response struct {
	Result any            `json:"result,omitempty"`
	Error  *responseError `json:"error,omitempty"`
}

type responseError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Call runs one request and returns its response. It blocks until the operation
// ends, which for "next" means until an event arrives.
func (l *Library) Call(payload []byte) []byte {
	result, err := l.dispatch(payload)
	reply := response{Result: result}
	if err != nil {
		reply = response{Error: &responseError{Code: codeName(err), Message: err.Error()}}
	}
	encoded, err := json.Marshal(reply)
	if err != nil {
		return []byte(`{"error":{"code":"INTERNAL","message":"encode response"}}`)
	}
	return encoded
}

func (l *Library) dispatch(payload []byte) (result any, err error) {
	// A panic here would end the host process.
	defer func() {
		if recovered := recover(); recovered != nil {
			err = statuscode.Errorf(statuscode.Internal, "panic: %v\n%s", recovered, debug.Stack())
		}
	}()
	var req request
	if err := decode(payload, &req); err != nil {
		return nil, err
	}
	switch req.Method {
	case "open":
		return call(req.Params, l.open)
	case "close":
		return nil, l.close(req.Store)
	case "close_owner":
		return call(req.Params, l.closeOwner)
	}
	s, err := l.store(req.Store)
	if err == nil {
		result, err = s.dispatch(req.Method, req.Params)
	}
	if err == errClosed {
		// Closing ended the store's subscriptions. A host that was busy with an
		// event meanwhile must see the same end as one that was waiting.
		switch req.Method {
		case "next":
			return nextResult{}, nil
		case "unsubscribe":
			return nil, nil
		}
	}
	return result, err
}

func (l *Library) open(options openOptions) (any, error) {
	o, err := l.beginOpen(options.Owner)
	if err != nil {
		return nil, err
	}
	defer o.opening.Done()
	s, err := openStore(o.running, options)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.nextID++
	l.stores[l.nextID] = s
	o.stores = append(o.stores, l.nextID)
	return map[string]uint64{"store": l.nextID}, nil
}

func (l *Library) beginOpen(id uint64) (*owner, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	o := l.owner(id)
	if o.running.Err() != nil {
		return nil, statuscode.Errorf(statuscode.Canceled, "owner %d has ended", id)
	}
	o.opening.Add(1)
	return o, nil
}

// owner must be called with the lock held.
func (l *Library) owner(id uint64) *owner {
	if l.owners[id] == nil {
		running, end := context.WithCancel(context.Background())
		l.owners[id] = &owner{running: running, end: end}
	}
	return l.owners[id]
}

type ownerRequest struct {
	Owner uint64 `json:"owner"`
}

// closeOwner closes every store that the owner opened or is still opening, and
// returns once their files are released.
func (l *Library) closeOwner(request ownerRequest) (any, error) {
	if request.Owner == 0 {
		return nil, statuscode.New(statuscode.InvalidArgument, "owner is required")
	}
	l.mu.Lock()
	o := l.owner(request.Owner)
	o.end()
	l.mu.Unlock()
	o.opening.Wait()

	l.mu.Lock()
	var open []*store
	for _, id := range o.stores {
		if s, ok := l.stores[id]; ok {
			open = append(open, s)
			delete(l.stores, id)
		}
	}
	o.stores = nil
	l.mu.Unlock()
	for _, s := range open {
		s.abandon()
	}
	return nil, nil
}

func (l *Library) store(id uint64) (*store, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if id == 0 || id > l.nextID {
		return nil, statuscode.Errorf(statuscode.NotFound, "store %d was never opened", id)
	}
	s, ok := l.stores[id]
	if !ok {
		return nil, errClosed
	}
	return s, nil
}

func (l *Library) close(id uint64) error {
	s, err := l.store(id)
	if err != nil {
		return err
	}
	s.close()
	l.mu.Lock()
	defer l.mu.Unlock()
	delete(l.stores, id)
	return nil
}

// call decodes params into the operation's own request type.
func call[P any](params json.RawMessage, operation func(P) (any, error)) (any, error) {
	var decoded P
	if len(params) > 0 {
		if err := decode(params, &decoded); err != nil {
			return nil, err
		}
	}
	return operation(decoded)
}

// decode rejects unknown fields so that a binding's typo cannot drop a
// consistency check silently.
func decode(payload []byte, target any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		return statuscode.Errorf(statuscode.InvalidArgument, "invalid request: %v", err)
	}
	return nil
}

var codeNames = map[statuscode.Code]string{
	statuscode.Canceled:           "CANCELED",
	statuscode.InvalidArgument:    "INVALID_ARGUMENT",
	statuscode.DeadlineExceeded:   "DEADLINE_EXCEEDED",
	statuscode.NotFound:           "NOT_FOUND",
	statuscode.AlreadyExists:      "ALREADY_EXISTS",
	statuscode.Unavailable:        "UNAVAILABLE",
	statuscode.Unimplemented:      "UNIMPLEMENTED",
	statuscode.FailedPrecondition: "FAILED_PRECONDITION",
	statuscode.Internal:           "INTERNAL",
}

func codeName(err error) string {
	if name, ok := codeNames[statuscode.CodeOf(err)]; ok {
		return name
	}
	if errors.Is(err, context.Canceled) {
		return "CANCELED"
	}
	return "UNKNOWN"
}

func unknownMethod(method string) error {
	return statuscode.New(statuscode.Unimplemented, fmt.Sprintf("unknown method %q", method))
}
