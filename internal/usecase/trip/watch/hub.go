// Package watch implements bounded, process-local subscriptions.
package watch

import (
	"context"
	"errors"
	"sync"

	"github.com/google/uuid"

	domain "github.com/whxtelyy/template/internal/domain/trip"
)

var (
	ErrSlow    = errors.New("subscriber buffer overflow")
	ErrStopped = errors.New("subscriptions stopped")
)

type Subscription struct {
	Positions      chan domain.Position
	Done           chan struct{} // terminal state announced; normal EOF still drains Positions
	Abort          chan struct{} // immediate cancellation, including during normal completion
	mu             sync.Mutex
	err            error
	done, finished bool // guarded by Hub.mu
}

func (s *Subscription) Err() error { s.mu.Lock(); defer s.mu.Unlock(); return s.err }

type Hub struct {
	mu        sync.Mutex
	subs      map[uuid.UUID]map[*Subscription]struct{}
	size      int
	stopped   bool
	pending   map[uuid.UUID]int
	completed map[uuid.UUID]bool
}

func New(size int) *Hub {
	return &Hub{subs: make(map[uuid.UUID]map[*Subscription]struct{}), size: size, pending: make(map[uuid.UUID]int), completed: make(map[uuid.UUID]bool)}
}

// BeginSave holds only a counter, never a point or an additional queue. The
// returned release is called after notification, rollback or failed COMMIT.
func (h *Hub) BeginSave(id uuid.UUID) func() {
	h.mu.Lock()
	if h.stopped || h.completed[id] {
		h.mu.Unlock()
		return func() {}
	}
	h.pending[id]++
	h.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			h.mu.Lock()
			defer h.mu.Unlock()
			h.pending[id]--
			if h.pending[id] == 0 {
				delete(h.pending, id)
				if h.completed[id] {
					h.finish(id)
				}
			}
		})
	}
}

func (h *Hub) Subscribe(id uuid.UUID) (*Subscription, func(), error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stopped {
		return nil, nil, ErrStopped
	}
	s := &Subscription{Positions: make(chan domain.Position, h.size), Done: make(chan struct{}), Abort: make(chan struct{})}
	if h.subs[id] == nil {
		h.subs[id] = make(map[*Subscription]struct{})
	}
	h.subs[id][s] = struct{}{}
	return s, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		if _, ok := h.subs[id][s]; ok {
			h.remove(id, s, nil)
		}
	}, nil
}

func (h *Hub) remove(id uuid.UUID, s *Subscription, err error) {
	delete(h.subs[id], s)
	if len(h.subs[id]) == 0 {
		delete(h.subs, id)
	}
	s.mu.Lock()
	s.err = err
	s.mu.Unlock()
	if !s.done {
		s.done = true
		close(s.Done)
	}
	close(s.Abort)
}

func (h *Hub) Saved(_ context.Context, p domain.Position) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs[p.TripID] {
		if s.finished {
			continue
		}
		select {
		case s.Positions <- p:
		default:
			h.remove(p.TripID, s, ErrSlow)
		}
	}
}

func (h *Hub) Completed(_ context.Context, t domain.Trip) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for s := range h.subs[t.ID] {
		if !s.done {
			s.done = true
			close(s.Done)
		}
	}
	if h.pending[t.ID] > 0 {
		h.completed[t.ID] = true
	} else {
		h.finish(t.ID)
	}
}

// EOF closes only the data channel. Abort remains available until Unsubscribe,
// so shutdown can still interrupt a client blocked while draining after Finish.
func (h *Hub) finish(id uuid.UUID) {
	for s := range h.subs[id] {
		if !s.finished {
			s.finished = true
			close(s.Positions)
		}
	}
	delete(h.completed, id)
}

func (h *Hub) Close() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.stopped = true
	for id, subs := range h.subs {
		for s := range subs {
			h.remove(id, s, ErrStopped)
		}
	}
}
